/** Connect / HTTP-JSON + SSE StrataDB client (`specs/client-behavior.md`). */

import { TokenCache, type TokenProvider } from "./auth.ts";
import { mapHttpStatusToError, StrataError } from "./errors.ts";
import { generateUuidV7 } from "./keys.ts";
import { type DocumentCodec, Keyspace } from "./typed.ts";

export const MAX_CLIENT_DOC_BYTES = 2 * 1024 * 1024;
const UTF8_ENC = new TextEncoder();

export interface KeyspaceRef {
  readonly namespace: string;
  readonly keyspace: string;
}

export interface DocVersion {
  readonly epoch: number;
  readonly position: number;
}

export interface ClientConfig {
  readonly baseUrl: string;
  readonly namespace?: string;
  readonly keyspace?: string;
  readonly maxRetries?: number;
  readonly bearerToken?: string;
  readonly tokenProvider?: TokenProvider;
  readonly tokenRefreshAheadMs?: number;
}

export interface CallResult<T> {
  readonly value: T;
  readonly attempts: number;
}

export class StrataClient {
  readonly baseUrl: string;
  readonly defaultKeyspace: KeyspaceRef;
  readonly maxRetries: number;
  private readonly tokens: TokenCache;

  constructor(config: ClientConfig) {
    this.baseUrl = config.baseUrl.replace(/\/+$/, "");
    this.defaultKeyspace = {
      namespace: config.namespace ?? "default",
      keyspace: config.keyspace ?? "default",
    };
    this.maxRetries = config.maxRetries ?? 3;
    this.tokens = new TokenCache({
      bearerToken: config.bearerToken,
      tokenProvider: config.tokenProvider,
      refreshAheadMs: config.tokenRefreshAheadMs,
    });
  }

  /** Returns a strongly-typed `Keyspace<T>` handle with optional custom codec. */
  keyspace<T>(
    keyspace?: string,
    opts?: {
      readonly namespace?: string;
      readonly codec?: DocumentCodec<T>;
    },
  ): Keyspace<T> {
    return new Keyspace<T>(
      this,
      {
        namespace: opts?.namespace ?? this.defaultKeyspace.namespace,
        keyspace: keyspace ?? this.defaultKeyspace.keyspace,
      },
      opts?.codec,
    );
  }

  health(signal?: AbortSignal): Promise<CallResult<Record<string, unknown>>> {
    return this.postRpc("/strata.v1.StrataAdmin/Health", {}, signal);
  }

  getRouting(
    keyspace: KeyspaceRef = this.defaultKeyspace,
    signal?: AbortSignal,
  ): Promise<CallResult<Record<string, unknown>>> {
    return this.postRpc(
      "/strata.v1.StrataAdmin/GetRouting",
      { keyspace },
      signal,
    );
  }

  put(
    params: {
      key: readonly unknown[];
      json: unknown;
      keyspace?: KeyspaceRef;
      if_version?: DocVersion;
      if_not_exists?: boolean;
      idempotency_key?: string;
      ttl_seconds?: number;
      never_expire?: boolean;
      return_previous?: boolean;
      signal?: AbortSignal;
    },
  ): Promise<CallResult<Record<string, unknown>>> {
    const encodedLen = UTF8_ENC.encode(JSON.stringify(params.json)).length;
    if (encodedLen > MAX_CLIENT_DOC_BYTES) {
      return Promise.reject(
        new StrataError(
          "LimitExceeded",
          `document size ${encodedLen} exceeds 2 MiB limit`,
          { reason: "DOCUMENT_TOO_LARGE" },
        ),
      );
    }
    const { signal, ...rest } = params;
    return this.postRpc(
      "/strata.v1.StrataData/Put",
      {
        ...rest,
        keyspace: rest.keyspace ?? this.defaultKeyspace,
        idempotency_key: rest.idempotency_key ?? generateUuidV7(),
      },
      signal,
    );
  }

  get(
    params: {
      key: readonly unknown[];
      keyspace?: KeyspaceRef;
      consistency?: string;
      signal?: AbortSignal;
    },
  ): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.postRpc(
      "/strata.v1.StrataData/Get",
      { ...rest, keyspace: rest.keyspace ?? this.defaultKeyspace },
      signal,
    );
  }

  getMany(
    params: {
      keys: readonly (readonly unknown[])[];
      keyspace?: KeyspaceRef;
      filter_cel?: string;
      consistency?: string;
      signal?: AbortSignal;
    },
  ): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.postRpc(
      "/strata.v1.StrataData/GetMany",
      { ...rest, keyspace: rest.keyspace ?? this.defaultKeyspace },
      signal,
    );
  }

  patch(
    params: {
      key: readonly unknown[];
      ops: readonly Record<string, unknown>[];
      keyspace?: KeyspaceRef;
      precondition_cel?: string;
      if_version?: DocVersion;
      idempotency_key?: string;
      ttl_seconds?: number;
      never_expire?: boolean;
      return_document?: boolean;
      signal?: AbortSignal;
    },
  ): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.postRpc(
      "/strata.v1.StrataData/Patch",
      {
        ...rest,
        keyspace: rest.keyspace ?? this.defaultKeyspace,
        idempotency_key: rest.idempotency_key ?? generateUuidV7(),
      },
      signal,
    );
  }

  delete(
    params: {
      key: readonly unknown[];
      keyspace?: KeyspaceRef;
      if_version?: DocVersion;
      idempotency_key?: string;
      signal?: AbortSignal;
    },
  ): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.postRpc(
      "/strata.v1.StrataData/Delete",
      {
        ...rest,
        keyspace: rest.keyspace ?? this.defaultKeyspace,
        idempotency_key: rest.idempotency_key ?? generateUuidV7(),
      },
      signal,
    );
  }

  scan(
    params: {
      pattern?: readonly unknown[];
      keyspace?: KeyspaceRef;
      filter_cel?: string;
      limit?: number;
      consistency?: string;
      include_metrics?: boolean;
      index_hint?: string;
      reverse?: boolean;
      signal?: AbortSignal;
    },
  ): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.postRpc(
      "/strata.v1.StrataData/Scan",
      { ...rest, keyspace: rest.keyspace ?? this.defaultKeyspace },
      signal,
    );
  }

  explain(
    params: {
      pattern?: readonly unknown[];
      keyspace?: KeyspaceRef;
      filter_cel?: string;
      reverse?: boolean;
      signal?: AbortSignal;
    },
  ): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.postRpc(
      "/strata.v1.StrataData/Explain",
      { ...rest, keyspace: rest.keyspace ?? this.defaultKeyspace },
      signal,
    );
  }

  private async postRpc(
    path: string,
    payload: Record<string, unknown>,
    signal?: AbortSignal,
  ): Promise<CallResult<Record<string, unknown>>> {
    let attempts = 0;
    let authRefreshed = false;
    const bodyText = JSON.stringify(payload);

    while (true) {
      attempts++;
      try {
        const token = await this.tokens.getToken(false, signal);
        const headers: Record<string, string> = {
          "Content-Type": "application/json",
        };
        if (token) {
          headers["Authorization"] = `Bearer ${token}`;
        }
        const resp = await fetch(`${this.baseUrl}${path}`, {
          method: "POST",
          headers,
          body: bodyText,
          signal,
        });
        const text = await resp.text();
        const parsed = text.length > 0
          ? (JSON.parse(text) as Record<string, unknown>)
          : {};
        if (resp.status === 200) {
          if (parsed.mode === "UNSPECIFIED") {
            throw new StrataError(
              "Internal",
              "server returned UNSPECIFIED enum value",
              { reason: "UNSPECIFIED_ENUM", attempts },
            );
          }
          return { value: parsed, attempts };
        }
        if (resp.status === 401 && this.tokens.canRefresh && !authRefreshed) {
          authRefreshed = true;
          await this.tokens.getToken(true, signal);
          continue;
        }
        const err = mapHttpStatusToError(resp.status, parsed, attempts);
        if (
          (resp.status === 429 || resp.status === 503) &&
          attempts <= this.maxRetries
        ) {
          const waitMs = Math.min(err.retryAfterMs ?? 10, 200);
          await sleep(waitMs);
          continue;
        }
        throw err;
      } catch (err) {
        if (err instanceof StrataError) {
          throw err;
        }
        if (attempts <= this.maxRetries && !signal?.aborted) {
          await sleep(10);
          continue;
        }
        throw new StrataError(
          "Unavailable",
          err instanceof Error ? err.message : String(err),
          { reason: "CONNECTION_ERROR", outcomeUnknown: true, attempts },
        );
      }
    }
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
