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

interface ParsedEndpoint {
  readonly normalized: string;
  readonly protocol: "http:" | "https:";
  readonly host: string;
}

function hasControlOrSpace(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    const code = value.charCodeAt(i);
    if (code <= 0x20 || code === 0x7f) {
      return true;
    }
  }
  return false;
}

function parseValidatedEndpoint(raw: string): ParsedEndpoint | null {
  const trimmed = raw.trim();
  if (!trimmed || hasControlOrSpace(trimmed)) {
    return null;
  }
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    return null;
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    return null;
  }
  if (
    !parsed.hostname || parsed.username || parsed.password ||
    parsed.search || parsed.hash ||
    (parsed.pathname !== "" && parsed.pathname !== "/")
  ) {
    return null;
  }
  return {
    normalized: parsed.origin,
    protocol: parsed.protocol,
    host: parsed.hostname.toLowerCase(),
  };
}

/** Normalizes and validates an HTTP/HTTPS endpoint URL by trimming trailing slashes. */
export function normalizeEndpointUrl(url: string): string {
  const parsed = parseValidatedEndpoint(url);
  if (!parsed) {
    throw new StrataError(
      "InvalidArgument",
      `invalid StrataDB endpoint URL: ${url}`,
      { reason: "INVALID_ENDPOINT" },
    );
  }
  return parsed.normalized;
}

/** Returns true if `url` is a valid HTTP or HTTPS origin URL without userinfo/path/query/fragment. */
export function isHttpEndpoint(url: string): boolean {
  return parseValidatedEndpoint(url) !== null;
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

interface ReplicaEndpoint {
  readonly addr: string;
  readonly zone: string;
}

interface PartitionRouteCacheEntry {
  readonly partitionId: string;
  readonly ownerAddr: string;
  readonly ownerZone: string;
  readonly replicas: readonly ReplicaEndpoint[];
}

/** Tracks seed endpoints, per-node failure counts (2-failure failover), zone-aware routes, and 10 s index schema cache. */
export class RoutingState {
  private readonly seeds: readonly string[];
  private readonly trustedHosts: ReadonlySet<string>;
  private readonly requireTls: boolean;
  private readonly clientZone?: string;
  private readonly failures = new Map<string, number>();
  private readonly routes = new Map<
    string,
    readonly PartitionRouteCacheEntry[]
  >();
  private readonly schemaCache = new Map<string, CachedSchema>();
  private seedCursor = 0;

  constructor(
    primaryUrl: string,
    additionalEndpoints?: readonly string[],
    zone?: string,
  ) {
    const all: string[] = [normalizeEndpointUrl(primaryUrl)];
    for (const ep of additionalEndpoints ?? []) {
      const trimmed = ep.trim();
      if (trimmed.length === 0) continue;
      const norm = normalizeEndpointUrl(trimmed);
      if (!all.includes(norm)) {
        all.push(norm);
      }
    }
    this.seeds = all;
    this.requireTls = all.some((s) => s.startsWith("https://"));
    const hosts = new Set<string>();
    for (const seed of all) {
      const parsed = parseValidatedEndpoint(seed);
      if (parsed) {
        hosts.add(parsed.host);
        if (
          parsed.host === "localhost" || parsed.host === "127.0.0.1" ||
          parsed.host === "[::1]"
        ) {
          hosts.add("localhost");
          hosts.add("127.0.0.1");
          hosts.add("[::1]");
        }
      }
    }
    this.trustedHosts = hosts;
    this.clientZone = zone && zone.trim().length > 0 ? zone.trim() : undefined;
  }

  /** Validates a server-supplied route/redirect endpoint against scheme, TLS non-downgrade, and trusted seed hosts. */
  validateRouteEndpoint(raw: string | undefined): string | undefined {
    if (!raw) return undefined;
    const parsed = parseValidatedEndpoint(raw);
    if (!parsed) return undefined;
    if (this.requireTls && parsed.protocol !== "https:") return undefined;
    if (!this.trustedHosts.has(parsed.host)) return undefined;
    return parsed.normalized;
  }

  selectEndpoint(
    ksKey: string,
    partitionId?: string,
    eventual = false,
  ): string {
    const parts = this.routes.get(ksKey);
    if (parts && parts.length > 0) {
      const chosen = partitionId
        ? (parts.find((p) => p.partitionId === partitionId) ?? parts[0])
        : parts[0];
      if (eventual) {
        if (this.clientZone) {
          const sameZoneReplica = chosen.replicas.find(
            (r) => r.zone === this.clientZone && r.addr.length > 0,
          );
          if (sameZoneReplica) return sameZoneReplica.addr;
          if (
            chosen.ownerZone === this.clientZone && chosen.ownerAddr.length > 0
          ) {
            return chosen.ownerAddr;
          }
        }
        const anyReplica = chosen.replicas.find((r) => r.addr.length > 0);
        if (anyReplica) return anyReplica.addr;
      }
      if (chosen.ownerAddr.length > 0) {
        return chosen.ownerAddr;
      }
    }
    return this.seeds[this.seedCursor % this.seeds.length];
  }

  selectFallbackEndpoint(
    ksKey: string,
    partitionId: string | undefined,
    prevEndpoint: string,
  ): string {
    const owner = this.selectEndpoint(ksKey, partitionId, false);
    if (owner !== prevEndpoint) {
      return owner;
    }
    const parts = this.routes.get(ksKey);
    if (parts) {
      for (const p of parts) {
        if (p.ownerAddr.length > 0 && p.ownerAddr !== prevEndpoint) {
          return p.ownerAddr;
        }
      }
    }
    return this.nextAlternateSeed(prevEndpoint);
  }

  updateRoutes(ksKey: string, routingResponse: Record<string, unknown>): void {
    const partitions = Array.isArray(routingResponse.partitions)
      ? routingResponse.partitions
      : [];
    const parsed: PartitionRouteCacheEntry[] = [];
    for (const part of partitions) {
      if (!part || typeof part !== "object") continue;
      const rec = part as Record<string, unknown>;
      if (rec.sealed === true) continue;
      const pid = typeof rec.partition_id === "string" ? rec.partition_id : "";
      const ownerRaw = typeof rec.owner_addr === "string" ? rec.owner_addr : "";
      const ownerAddr = this.validateRouteEndpoint(ownerRaw) ?? "";
      const ownerZone = typeof rec.owner_zone === "string"
        ? rec.owner_zone
        : "";
      const repAddrs = Array.isArray(rec.replica_addrs)
        ? rec.replica_addrs
        : [];
      const repZones = Array.isArray(rec.replica_zones)
        ? rec.replica_zones
        : [];
      const replicas: ReplicaEndpoint[] = [];
      for (let i = 0; i < repAddrs.length; i++) {
        const a = repAddrs[i];
        const validAddr = typeof a === "string"
          ? this.validateRouteEndpoint(a)
          : undefined;
        if (validAddr) {
          const z = typeof repZones[i] === "string"
            ? (repZones[i] as string)
            : "";
          replicas.push({ addr: validAddr, zone: z });
        }
      }
      if (ownerAddr.length > 0 || replicas.length > 0) {
        parsed.push({ partitionId: pid, ownerAddr, ownerZone, replicas });
      }
    }
    if (parsed.length > 0) {
      this.routes.set(ksKey, parsed);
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

/** Validates index state in a cached `KeyspaceSpec` and returns its scope (`local` or `global`). */
export function validateIndexSpec(
  spec: Record<string, unknown>,
  indexName: string,
  allowPartial: boolean,
): "local" | "global" {
  const indexes = Array.isArray(spec.indexes) ? spec.indexes : [];
  for (const idx of indexes) {
    if (idx && typeof idx === "object") {
      const obj = idx as Record<string, unknown>;
      if (obj.name === indexName) {
        const st = typeof obj.state === "number" ? obj.state : 0;
        if (st === 2 || (st === 1 && allowPartial)) {
          const sc = obj.scope;
          return sc === 1 ||
              (typeof sc === "string" && sc.toLowerCase() === "local")
            ? "local"
            : "global";
        }
        const label = st === 1 ? "BUILDING" : st === 3 ? "DROPPING" : "UNKNOWN";
        throw new StrataError(
          "IndexNotQueryable",
          `index ${indexName} is ${label}`,
          { reason: label },
        );
      }
    }
  }
  throw new StrataError("IndexNotQueryable", `index ${indexName} not found`, {
    reason: "MISSING",
  });
}

export function isInternalIndexEntry(obj: Record<string, unknown>): boolean {
  if (typeof obj.encoded_key === "string") {
    const enc = obj.encoded_key.toLowerCase();
    if (
      enc.startsWith("fe") || (enc.length >= 10 && enc.slice(8, 10) === "fe")
    ) {
      return true;
    }
  }
  if (Array.isArray(obj.key) && obj.key.length > 0) {
    const first = obj.key[0];
    if (typeof first === "string" && first.startsWith("\u0001idx:")) {
      return true;
    }
  }
  return false;
}

export function extractExpectedSourceVersion(
  body: Record<string, unknown>,
): { epoch?: number; position: number } | undefined {
  if (typeof body.sourcePosition === "number") {
    return {
      epoch: typeof body.sourceEpoch === "number"
        ? body.sourceEpoch
        : undefined,
      position: body.sourcePosition,
    };
  }
  if (typeof body.sourceVersion === "number") {
    return { position: body.sourceVersion };
  }
  if (body.source_version && typeof body.source_version === "object") {
    const sv = body.source_version as Record<string, unknown>;
    if (typeof sv.position === "number") {
      return {
        epoch: typeof sv.epoch === "number" ? sv.epoch : undefined,
        position: sv.position,
      };
    }
  }
  return undefined;
}
