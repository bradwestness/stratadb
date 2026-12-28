/** Connect / HTTP-JSON + SSE StrataDB client (`specs/client-behavior.md`). */

import { mapHttpStatusToError, StrataError } from "./errors.ts";
import { generateUuidV7 } from "./keys.ts";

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
}

export interface CallResult<T> {
  readonly value: T;
  readonly attempts: number;
}

export class StrataClient {
  readonly baseUrl: string;
  readonly defaultKeyspace: KeyspaceRef;
  readonly maxRetries: number;
  private readonly bearerToken?: string;

  constructor(config: ClientConfig) {
    this.baseUrl = config.baseUrl.replace(/\/+$/, "");
    this.defaultKeyspace = {
      namespace: config.namespace ?? "default",
      keyspace: config.keyspace ?? "default",
    };
    this.maxRetries = config.maxRetries ?? 3;
    this.bearerToken = config.bearerToken;
  }

  health(): Promise<CallResult<Record<string, unknown>>> {
    return this.postRpc("/strata.v1.StrataAdmin/Health", {});
  }

  getRouting(
    keyspace: KeyspaceRef = this.defaultKeyspace,
  ): Promise<CallResult<Record<string, unknown>>> {
    return this.postRpc("/strata.v1.StrataAdmin/GetRouting", { keyspace });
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
    return this.postRpc("/strata.v1.StrataData/Put", {
      ...params,
      keyspace: params.keyspace ?? this.defaultKeyspace,
      idempotency_key: params.idempotency_key ?? generateUuidV7(),
    });
  }

  get(
    params: {
      key: readonly unknown[];
      keyspace?: KeyspaceRef;
      consistency?: string;
    },
  ): Promise<CallResult<Record<string, unknown>>> {
    return this.postRpc("/strata.v1.StrataData/Get", {
      ...params,
      keyspace: params.keyspace ?? this.defaultKeyspace,
    });
  }

  getMany(
    params: {
      keys: readonly (readonly unknown[])[];
      keyspace?: KeyspaceRef;
      filter_cel?: string;
      consistency?: string;
    },
  ): Promise<CallResult<Record<string, unknown>>> {
    return this.postRpc("/strata.v1.StrataData/GetMany", {
      ...params,
      keyspace: params.keyspace ?? this.defaultKeyspace,
    });
  }

  patch(
    params: {
      key: readonly unknown[];
      ops: readonly Record<string, unknown>[];
      keyspace?: KeyspaceRef;
      precondition_cel?: string;
      if_version?: DocVersion;
      idempotency_key?: string;
      return_document?: boolean;
    },
  ): Promise<CallResult<Record<string, unknown>>> {
    return this.postRpc("/strata.v1.StrataData/Patch", {
      ...params,
      keyspace: params.keyspace ?? this.defaultKeyspace,
      idempotency_key: params.idempotency_key ?? generateUuidV7(),
    });
  }

  delete(
    params: {
      key: readonly unknown[];
      keyspace?: KeyspaceRef;
      if_version?: DocVersion;
      idempotency_key?: string;
    },
  ): Promise<CallResult<Record<string, unknown>>> {
    return this.postRpc("/strata.v1.StrataData/Delete", {
      ...params,
      keyspace: params.keyspace ?? this.defaultKeyspace,
      idempotency_key: params.idempotency_key ?? generateUuidV7(),
    });
  }

  scan(
    params: {
      pattern?: readonly unknown[];
      keyspace?: KeyspaceRef;
      filter_cel?: string;
      limit?: number;
      include_metrics?: boolean;
      reverse?: boolean;
    },
  ): Promise<CallResult<Record<string, unknown>>> {
    return this.postRpc("/strata.v1.StrataData/Scan", {
      ...params,
      keyspace: params.keyspace ?? this.defaultKeyspace,
    });
  }

  explain(
    params: {
      pattern?: readonly unknown[];
      keyspace?: KeyspaceRef;
      filter_cel?: string;
      reverse?: boolean;
    },
  ): Promise<CallResult<Record<string, unknown>>> {
    return this.postRpc("/strata.v1.StrataData/Explain", {
      ...params,
      keyspace: params.keyspace ?? this.defaultKeyspace,
    });
  }

  private async postRpc(
    path: string,
    payload: Record<string, unknown>,
  ): Promise<CallResult<Record<string, unknown>>> {
    let attempts = 0;
    const headers: Record<string, string> = {
      "Content-Type": "application/json",
    };
    if (this.bearerToken) {
      headers["Authorization"] = `Bearer ${this.bearerToken}`;
    }
    const bodyText = JSON.stringify(payload);

    while (true) {
      attempts++;
      try {
        const resp = await fetch(`${this.baseUrl}${path}`, {
          method: "POST",
          headers,
          body: bodyText,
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
        if (attempts <= this.maxRetries) {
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
