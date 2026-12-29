/** HTTP-JSON RPC transport with 401 refresh coalescing, redirects, retries, and jittered backoff. */

import type { TokenCache } from "./auth.ts";
import { mapHttpStatusToError, StrataError } from "./errors.ts";
import {
  computeBackoffMs,
  isHttpEndpoint,
  MAX_IMMEDIATE_REDIRECTS,
  normalizeEndpointUrl,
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
  ): Promise<CallResult<Record<string, unknown>>> {
    if (this.closed) {
      throw new StrataError("InvalidArgument", "StrataClient has been closed", {
        reason: "CLIENT_CLOSED",
      });
    }
    const bodyText = JSON.stringify(payload);
    const ksRef = (payload.keyspace as KeyspaceRef | undefined) ??
      this.cfg.defaultKeyspace;
    let endpoint = this.cfg.routing.selectEndpoint(
      `${ksRef.namespace}/${ksRef.keyspace}`,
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
          signal: attemptController.signal,
        });
        const text = await resp.text();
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
          if (err.redirectEndpoint && isHttpEndpoint(err.redirectEndpoint)) {
            endpoint = normalizeEndpointUrl(err.redirectEndpoint);
          }
          if (immediateRedirects < MAX_IMMEDIATE_REDIRECTS) {
            immediateRedirects++;
          } else {
            await sleep(computeBackoffMs(attempts, err.retryAfterMs));
          }
          continue;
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
        if (attempts < maxAttempts && Date.now() - startedAt < deadlineMs) {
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
