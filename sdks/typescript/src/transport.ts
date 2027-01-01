/** HTTP-JSON RPC transport with 401 refresh coalescing, redirects, retries, and jittered backoff. */

import type { TokenCache } from "./auth.ts";
import { mapHttpStatusToError, StrataError } from "./errors.ts";
import {
  computeBackoffMs,
  MAX_IMMEDIATE_REDIRECTS,
  type RoutingState,
} from "./routing.ts";

export interface KeyspaceRef {
  readonly namespace: string;
  readonly keyspace: string;
}

export interface CallResult<T> {
  readonly value: T;
  readonly attempts: number;
}

export interface TransportConfig {
  readonly defaultKeyspace: KeyspaceRef;
  readonly maxRetries: number;
  readonly operationTimeoutMs: number;
  readonly attemptTimeoutMs: number;
  readonly writeRetryWindowMs: number;
  readonly tokens: TokenCache;
  readonly routing: RoutingState;
}

const MAX_HTTP_RESPONSE_BYTES = 16 * 1024 * 1024;

async function readBoundedText(
  resp: Response,
  attempts: number,
): Promise<string> {
  const clHeader = resp.headers.get("content-length");
  if (clHeader) {
    const declared = Number(clHeader);
    if (Number.isFinite(declared) && declared > MAX_HTTP_RESPONSE_BYTES) {
      await resp.body?.cancel();
      throw new StrataError(
        "LimitExceeded",
        `HTTP response exceeds ${MAX_HTTP_RESPONSE_BYTES} bytes`,
        { reason: "RESPONSE_TOO_LARGE", attempts },
      );
    }
  }
  if (!resp.body) {
    return "";
  }
  const reader = resp.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value) {
        total += value.byteLength;
        if (total > MAX_HTTP_RESPONSE_BYTES) {
          await reader.cancel();
          throw new StrataError(
            "LimitExceeded",
            `HTTP response exceeds ${MAX_HTTP_RESPONSE_BYTES} bytes`,
            { reason: "RESPONSE_TOO_LARGE", attempts },
          );
        }
        chunks.push(value);
      }
    }
  } finally {
    reader.releaseLock();
  }
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const c of chunks) {
    merged.set(c, offset);
    offset += c.byteLength;
  }
  return new TextDecoder().decode(merged);
}

/** Executes Connect / HTTP-JSON RPCs with spec-compliant auth refresh, redirect, and retry semantics. */
export class RpcTransport {
  private readonly cfg: TransportConfig;
  private closed = false;

  constructor(cfg: TransportConfig) {
    this.cfg = cfg;
  }

  close(): void {
    this.closed = true;
  }

  async postRpc(
    path: string,
    payload: Record<string, unknown>,
    isWrite: boolean,
    signal?: AbortSignal,
    idempotent = true,
  ): Promise<CallResult<Record<string, unknown>>> {
    if (this.closed) {
      throw new StrataError("InvalidArgument", "StrataClient has been closed", {
        reason: "CLIENT_CLOSED",
      });
    }
    const bodyText = JSON.stringify(payload);
    const ksRef = (payload.keyspace as KeyspaceRef | undefined) ??
      this.cfg.defaultKeyspace;
    const ksKey = `${ksRef.namespace}/${ksRef.keyspace}`;
    const partitionId = typeof payload.partition_id === "string" &&
        payload.partition_id.length > 0
      ? payload.partition_id
      : undefined;
    const isEventual = !isWrite &&
      typeof payload.consistency === "string" &&
      payload.consistency.toLowerCase() === "eventual";
    let endpoint = this.cfg.routing.selectEndpoint(
      ksKey,
      partitionId,
      isEventual,
    );
    const maxAttempts = this.cfg.maxRetries + 1;
    const deadlineMs = isWrite
      ? Math.min(this.cfg.operationTimeoutMs, this.cfg.writeRetryWindowMs)
      : this.cfg.operationTimeoutMs;
    const startedAt = Date.now();
    let attempts = 0;
    let immediateRedirects = 0;
    let authRefreshed = false;
    let ambiguousWrite = false;
    let pendingFreshToken: string | undefined;
    let hasPendingFresh = false;
    let lastError = "operation timed out";

    while (
      (attempts < maxAttempts || hasPendingFresh) &&
      Date.now() - startedAt < deadlineMs
    ) {
      attempts++;
      const usedToken = hasPendingFresh
        ? pendingFreshToken
        : await this.cfg.tokens.getToken(false, signal);
      hasPendingFresh = false;
      pendingFreshToken = undefined;

      const attemptController = new AbortController();
      const timer = setTimeout(
        () => attemptController.abort(),
        this.cfg.attemptTimeoutMs,
      );
      const onOuterAbort = (): void => attemptController.abort();
      signal?.addEventListener("abort", onOuterAbort, { once: true });

      try {
        const headers: Record<string, string> = {
          "Content-Type": "application/json",
        };
        if (usedToken) {
          headers["Authorization"] = `Bearer ${usedToken}`;
        }
        const resp = await fetch(`${endpoint}${path}`, {
          method: "POST",
          headers,
          body: bodyText,
          redirect: "error",
          signal: attemptController.signal,
        });
        const text = await readBoundedText(resp, attempts);
        const parsed = tryParseJson(text);

        if (resp.status === 200) {
          this.cfg.routing.recordSuccess(endpoint);
          if (parsed === null) {
            throw new StrataError(
              "Deserialization",
              "HTTP 200 response was not valid JSON",
              { reason: "BAD_JSON", attempts },
            );
          }
          if (parsed.mode === "UNSPECIFIED") {
            throw new StrataError(
              "Internal",
              "server returned UNSPECIFIED enum value",
              { reason: "UNSPECIFIED_ENUM", attempts },
            );
          }
          if (isWrite) {
            verifyAchievedDurability(payload.durability, parsed, attempts);
          }
          return { value: parsed, attempts };
        }

        if (
          resp.status === 401 && this.cfg.tokens.canRefresh && !authRefreshed
        ) {
          authRefreshed = true;
          pendingFreshToken = await this.cfg.tokens.refreshIfMatches(
            usedToken,
            signal,
          );
          hasPendingFresh = true;
          continue;
        }

        const err = mapHttpStatusToError(resp.status, parsed, attempts);
        if (err.kind === "Moved" || err.kind === "NotOwner") {
          lastError = err.message;
          const prevEndpoint = endpoint;
          if (
            parsed && typeof parsed.moved === "object" && parsed.moved !== null
          ) {
            this.cfg.routing.updateRoutes(
              ksKey,
              parsed.moved as Record<string, unknown>,
            );
          }
          const redirected = extractRedirectEndpoint(
            this.cfg.routing,
            parsed,
            err.redirectEndpoint,
          );
          if (redirected && redirected !== prevEndpoint) {
            endpoint = redirected;
          } else {
            const fromCache = this.cfg.routing.selectEndpoint(
              ksKey,
              partitionId,
              isEventual,
            );
            if (fromCache !== prevEndpoint) {
              endpoint = fromCache;
            } else {
              if (path !== "/strata.v1.StrataAdmin/GetRouting") {
                await this.refreshRoutingBestEffort(
                  ksRef,
                  ksKey,
                  usedToken,
                  signal,
                );
              }
              const refreshed = this.cfg.routing.selectEndpoint(
                ksKey,
                partitionId,
                isEventual,
              );
              endpoint = refreshed !== prevEndpoint
                ? refreshed
                : this.cfg.routing.selectFallbackEndpoint(
                  ksKey,
                  partitionId,
                  prevEndpoint,
                );
            }
          }
          if (immediateRedirects < MAX_IMMEDIATE_REDIRECTS) {
            immediateRedirects++;
          } else {
            await sleep(computeBackoffMs(attempts, err.retryAfterMs));
          }
          continue;
        }
        if (resp.status === 503 && isWrite && !idempotent) {
          throw new StrataError("Unavailable", err.message, {
            reason: err.reason,
            outcomeUnknown: true,
            attempts,
          });
        }
        if (
          (resp.status === 429 || resp.status === 503) && attempts < maxAttempts
        ) {
          ambiguousWrite = ambiguousWrite || isWrite;
          lastError = err.message;
          if (this.cfg.routing.recordFailure(endpoint)) {
            endpoint = this.cfg.routing.nextAlternateSeed(endpoint);
          }
          await sleep(computeBackoffMs(attempts, err.retryAfterMs));
          continue;
        }
        throw err;
      } catch (err) {
        if (err instanceof StrataError || signal?.aborted) {
          throw err;
        }
        ambiguousWrite = ambiguousWrite || isWrite;
        lastError = err instanceof Error ? err.message : String(err);
        if (this.cfg.routing.recordFailure(endpoint)) {
          endpoint = this.cfg.routing.nextAlternateSeed(endpoint);
        }
        if (
          (!isWrite || idempotent) &&
          attempts < maxAttempts &&
          Date.now() - startedAt < deadlineMs
        ) {
          await sleep(computeBackoffMs(attempts));
          continue;
        }
        throw new StrataError("Timeout", lastError, {
          reason: "TIMEOUT",
          outcomeUnknown: ambiguousWrite,
          attempts,
        });
      } finally {
        clearTimeout(timer);
        signal?.removeEventListener("abort", onOuterAbort);
      }
    }
    throw new StrataError("Timeout", lastError, {
      reason: "TIMEOUT",
      outcomeUnknown: ambiguousWrite,
      attempts,
    });
  }

  private async refreshRoutingBestEffort(
    ksRef: KeyspaceRef,
    ksKey: string,
    token: string | undefined,
    signal?: AbortSignal,
  ): Promise<void> {
    try {
      const seed = this.cfg.routing.selectEndpoint(ksKey);
      const headers: Record<string, string> = {
        "Content-Type": "application/json",
      };
      if (token) headers["Authorization"] = `Bearer ${token}`;
      const r = await fetch(`${seed}/strata.v1.StrataAdmin/GetRouting`, {
        method: "POST",
        headers,
        body: JSON.stringify({ keyspace: ksRef }),
        redirect: "error",
        signal,
      });
      if (r.status === 200) {
        const body = tryParseJson(await r.text());
        if (body) this.cfg.routing.updateRoutes(ksKey, body);
      }
    } catch {
      // Best-effort refresh; retry loop handles backoff.
    }
  }
}

function extractRedirectEndpoint(
  routing: RoutingState,
  parsed: Record<string, unknown> | null,
  fallback?: string,
): string | undefined {
  const validFallback = routing.validateRouteEndpoint(fallback);
  if (validFallback) {
    return validFallback;
  }
  const notOwner = parsed?.not_owner as Record<string, unknown> | undefined;
  if (notOwner) {
    if (typeof notOwner.owner_node === "string") {
      const validOwner = routing.validateRouteEndpoint(notOwner.owner_node);
      if (validOwner) return validOwner;
    }
    if (Array.isArray(notOwner.replica_hints)) {
      for (const h of notOwner.replica_hints) {
        if (typeof h === "string") {
          const validHint = routing.validateRouteEndpoint(h);
          if (validHint) return validHint;
        }
      }
    }
  }
  return undefined;
}

function tryParseJson(raw: string): Record<string, unknown> | null {
  if (raw.trim().length === 0) {
    return {};
  }
  try {
    const val: unknown = JSON.parse(raw);
    return val && typeof val === "object"
      ? (val as Record<string, unknown>)
      : null;
  } catch {
    return null;
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function isArchivedDurability(val: unknown): boolean {
  if (val === 2) return true;
  if (typeof val === "string") {
    const lower = val.trim().toLowerCase();
    return lower === "archived" || lower === "durability_archived";
  }
  return false;
}

function verifyAchievedDurability(
  requested: unknown,
  parsed: Record<string, unknown>,
  attempts: number,
): void {
  if (!isArchivedDurability(requested)) return;
  if (!isArchivedDurability(parsed.achieved_durability)) {
    throw new StrataError(
      "Unavailable",
      "server did not confirm requested ARCHIVED durability",
      {
        reason: "ARCHIVE_DURABILITY_UNCONFIRMED",
        outcomeUnknown: true,
        attempts,
      },
    );
  }
}
