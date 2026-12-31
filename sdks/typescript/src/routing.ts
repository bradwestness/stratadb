/** Multi-endpoint routing state, full-jitter backoff, 10 s index cache, and local query advisor (`specs/client-behavior.md`). */

import { StrataError } from "./errors.ts";

export const MAX_IMMEDIATE_REDIRECTS = 3;
export const SCHEMA_CACHE_TTL_MS = 10_000;

export interface QueryRecommendation {
  readonly code: string;
  readonly severity: "info" | "warn";
  readonly message: string;
}

export interface QueryMetricsSummary {
  readonly keysExamined: number;
  readonly docsReturned: number;
  readonly seeks: number;
}

interface CachedSchema {
  readonly spec: Record<string, unknown>;
  readonly fetchedAtMs: number;
}

/** Validates TTL is whole seconds >= 1 (`TT-05`). */
export function validateTtlSeconds(ttlSeconds: number | undefined): void {
  if (ttlSeconds === undefined) {
    return;
  }
  if (!Number.isInteger(ttlSeconds) || ttlSeconds < 1) {
    throw new StrataError(
      "InvalidArgument",
      `ttl_seconds must be a whole integer >= 1 (got ${ttlSeconds})`,
      { reason: "INVALID_TTL" },
    );
  }
}

/** Normalizes an endpoint URL by trimming trailing slashes. */
export function normalizeEndpointUrl(url: string): string {
  return url.trim().replace(/\/+$/, "");
}

/** Returns true if `url` is a valid HTTP or HTTPS URL. */
export function isHttpEndpoint(url: string): boolean {
  const lower = url.trim().toLowerCase();
  return lower.startsWith("http://") || lower.startsWith("https://");
}

/** Computes full-jitter retry backoff (`50..2000 ms`, or `retryAfterMs * [1.0, 1.2]`). */
export function computeBackoffMs(
  attempt: number,
  retryAfterMs?: number,
): number {
  if (retryAfterMs !== undefined && retryAfterMs > 0) {
    const jitter = 1.0 + Math.random() * 0.2;
    return Math.max(1, Math.round(retryAfterMs * jitter));
  }
  const shift = Math.min(Math.max(0, attempt - 1), 6);
  const ceiling = Math.min(50 * (1 << shift), 2000);
  return Math.max(1, Math.floor(Math.random() * ceiling) + 1);
}

/** Local query-metrics advisor (`QM-03`..`QM-04`). */
export function analyzeQuery(
  metrics: QueryMetricsSummary | null | undefined,
  hasFilter: boolean,
): readonly QueryRecommendation[] {
  if (!metrics) {
    return [];
  }
  const recs: QueryRecommendation[] = [];
  if (
    hasFilter &&
    metrics.keysExamined >= 100 &&
    metrics.keysExamined >= Math.max(1, metrics.docsReturned) * 10
  ) {
    recs.push({
      code: "LOW_SELECTIVITY_FILTER",
      severity: "warn",
      message:
        `Filter examined ${metrics.keysExamined} keys for ${metrics.docsReturned} returned docs; consider a secondary index or tighter key prefix.`,
    });
  }
  if (metrics.seeks > 16) {
    recs.push({
      code: "HIGH_SEEK_COUNT",
      severity: "info",
      message:
        `Scan performed ${metrics.seeks} seeks; consider narrowing wildcard positions.`,
    });
  }
  return recs;
}

/** Tracks seed endpoints, per-node failure counts (2-failure failover), and 10 s index schema cache. */
export class RoutingState {
  private readonly seeds: readonly string[];
  private readonly failures = new Map<string, number>();
  private readonly owners = new Map<string, string>();
  private readonly partitionOwners = new Map<string, string>();
  private readonly schemaCache = new Map<string, CachedSchema>();
  private seedCursor = 0;

  constructor(primaryUrl: string, additionalEndpoints?: readonly string[]) {
    const all: string[] = [normalizeEndpointUrl(primaryUrl)];
    for (const ep of additionalEndpoints ?? []) {
      const norm = normalizeEndpointUrl(ep);
      if (norm.length > 0 && !all.includes(norm)) {
        all.push(norm);
      }
    }
    this.seeds = all;
  }

  selectEndpoint(ksKey: string, partitionId?: string): string {
    if (partitionId) {
      const pOwner = this.partitionOwners.get(`${ksKey}#${partitionId}`);
      if (pOwner) {
        return pOwner;
      }
    }
    return this.owners.get(ksKey) ??
      this.seeds[this.seedCursor % this.seeds.length];
  }

  updateRoutes(ksKey: string, routingResponse: Record<string, unknown>): void {
    const partitions = Array.isArray(routingResponse.partitions)
      ? routingResponse.partitions
      : [];
    let setKsOwner = false;
    for (const part of partitions) {
      if (part && typeof part === "object") {
        const rec = part as Record<string, unknown>;
        const owner = rec.owner_addr;
        const pid = rec.partition_id;
        if (typeof owner === "string" && isHttpEndpoint(owner)) {
          const norm = normalizeEndpointUrl(owner);
          if (!setKsOwner) {
            this.owners.set(ksKey, norm);
            setKsOwner = true;
          }
          if (typeof pid === "string" && pid.length > 0) {
            this.partitionOwners.set(`${ksKey}#${pid}`, norm);
          }
        }
      }
    }
  }

  recordSuccess(endpoint: string): void {
    this.failures.delete(endpoint);
  }

  /** Records a failure; returns `true` when threshold (2 consecutive failures) triggers rotation. */
  recordFailure(endpoint: string): boolean {
    const count = (this.failures.get(endpoint) ?? 0) + 1;
    this.failures.set(endpoint, count);
    if (count >= 2 && this.seeds.length > 1) {
      this.failures.set(endpoint, 0);
      return true;
    }
    return false;
  }

  nextAlternateSeed(current: string): string {
    if (this.seeds.length <= 1) {
      return current;
    }
    for (let i = 0; i < this.seeds.length; i++) {
      this.seedCursor = (this.seedCursor + 1) % this.seeds.length;
      const cand = this.seeds[this.seedCursor];
      if (cand !== current) {
        return cand;
      }
    }
    return current;
  }

  getCachedSchema(ksKey: string): Record<string, unknown> | null {
    const entry = this.schemaCache.get(ksKey);
    if (!entry) {
      return null;
    }
    if (Date.now() - entry.fetchedAtMs > SCHEMA_CACHE_TTL_MS) {
      this.schemaCache.delete(ksKey);
      return null;
    }
    return entry.spec;
  }

  putCachedSchema(ksKey: string, spec: Record<string, unknown>): void {
    this.schemaCache.set(ksKey, { spec, fetchedAtMs: Date.now() });
  }
}
