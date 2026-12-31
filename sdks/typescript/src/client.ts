/** Connect / HTTP-JSON + SSE StrataDB client (`specs/client-behavior.md`). */

import { StrataAdminClient } from "./admin.ts";
import { StrataQueryClient } from "./query.ts";
import { TokenCache, type TokenProvider } from "./auth.ts";
import { StrataError } from "./errors.ts";
import { generateUuidV7 } from "./keys.ts";
import {
  normalizeEndpointUrl,
  RoutingState,
  validateTtlSeconds,
} from "./routing.ts";
import {
  type CallResult,
  type KeyspaceRef,
  RpcTransport,
} from "./transport.ts";
import type { DocumentCodec } from "./models.ts";
import { Keyspace } from "./typed.ts";

export type { CallResult, KeyspaceRef } from "./transport.ts";

export const MAX_CLIENT_DOC_BYTES = 2 * 1024 * 1024;
const UTF8_ENC = new TextEncoder();

export interface DocVersion {
  readonly epoch: number;
  readonly position: number;
}

export type WriteDurability = "replicated" | "archived";

export interface ClientConfig {
  readonly baseUrl: string;
  readonly additionalEndpoints?: readonly string[];
  readonly zone?: string;
  readonly namespace?: string;
  readonly keyspace?: string;
  readonly maxRetries?: number;
  readonly operationTimeoutMs?: number;
  readonly attemptTimeoutMs?: number;
  readonly writeRetryWindowMs?: number;
  readonly validateOnStart?: boolean;
  readonly preRegisteredKeyspaces?: readonly string[];
  readonly bearerToken?: string;
  readonly tokenProvider?: TokenProvider;
  readonly tokenRefreshAheadMs?: number;
}

export class StrataClient {
  readonly baseUrl: string;
  readonly zone?: string;
  readonly defaultKeyspace: KeyspaceRef;
  readonly maxRetries: number;
  readonly operationTimeoutMs: number;
  readonly attemptTimeoutMs: number;
  readonly writeRetryWindowMs: number;
  readonly admin: StrataAdminClient;
  readonly query: StrataQueryClient;
  private readonly validateOnStart: boolean;
  private readonly preRegisteredKeyspaces: readonly string[];
  private readonly routing: RoutingState;
  private readonly transport: RpcTransport;

  constructor(config: ClientConfig) {
    this.baseUrl = normalizeEndpointUrl(config.baseUrl);
    this.zone = config.zone;
    this.defaultKeyspace = {
      namespace: config.namespace ?? "default",
      keyspace: config.keyspace ?? "default",
    };
    this.maxRetries = Math.max(0, config.maxRetries ?? 49);
    this.operationTimeoutMs = Math.max(1, config.operationTimeoutMs ?? 30_000);
    this.attemptTimeoutMs = Math.max(1, config.attemptTimeoutMs ?? 5_000);
    this.writeRetryWindowMs = Math.max(1, config.writeRetryWindowMs ?? 240_000);
    this.validateOnStart = config.validateOnStart ?? false;
    this.preRegisteredKeyspaces = config.preRegisteredKeyspaces ?? [];
    const tokens = new TokenCache({
      bearerToken: config.bearerToken,
      tokenProvider: config.tokenProvider,
      refreshAheadMs: config.tokenRefreshAheadMs ?? 300_000,
    });
    this.routing = new RoutingState(
      this.baseUrl,
      config.additionalEndpoints,
      config.zone,
    );
    this.transport = new RpcTransport({
      defaultKeyspace: this.defaultKeyspace,
      maxRetries: this.maxRetries,
      operationTimeoutMs: this.operationTimeoutMs,
      attemptTimeoutMs: this.attemptTimeoutMs,
      writeRetryWindowMs: this.writeRetryWindowMs,
      tokens,
      routing: this.routing,
    });
    this.admin = new StrataAdminClient(this.transport, this.defaultKeyspace);
    this.query = new StrataQueryClient(this.transport, this.defaultKeyspace);
  }

  /** Marks this client closed; subsequent calls fail fast with `CLIENT_CLOSED`. */
  close(): void {
    this.transport.close();
  }

  /** Validates pre-registered keyspaces at startup when `validateOnStart` is enabled (`EX-06`). */
  async start(signal?: AbortSignal): Promise<void> {
    if (!this.validateOnStart) {
      return;
    }
    for (const raw of this.preRegisteredKeyspaces) {
      const slash = raw.indexOf("/");
      const ref: KeyspaceRef = slash > 0
        ? { namespace: raw.slice(0, slash), keyspace: raw.slice(slash + 1) }
        : { namespace: this.defaultKeyspace.namespace, keyspace: raw };
      await this.describeKeyspace(ref, signal);
    }
  }

  /** Returns a strongly-typed `Keyspace<T>` handle with optional custom codec. */
  keyspace<T>(
    keyspace?: string,
    opts?: { readonly namespace?: string; readonly codec?: DocumentCodec<T> },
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
    return this.transport.postRpc(
      "/strata.v1.StrataAdmin/Health",
      {},
      false,
      signal,
    );
  }

  async getRouting(
    keyspace: KeyspaceRef = this.defaultKeyspace,
    signal?: AbortSignal,
  ): Promise<CallResult<Record<string, unknown>>> {
    const res = await this.transport.postRpc(
      "/strata.v1.StrataAdmin/GetRouting",
      { keyspace },
      false,
      signal,
    );
    this.routing.updateRoutes(
      `${keyspace.namespace}/${keyspace.keyspace}`,
      res.value,
    );
    return res;
  }

  describeKeyspace(
    keyspace: KeyspaceRef = this.defaultKeyspace,
    signal?: AbortSignal,
  ): Promise<CallResult<Record<string, unknown>>> {
    return this.transport.postRpc(
      "/strata.v1.StrataAdmin/DescribeKeyspace",
      { keyspace },
      false,
      signal,
    );
  }

  /** Checks index queryability via 10 s cached `DescribeKeyspace` (`IX-01`..`IX-06`). */
  async checkIndexQueryable(
    indexName: string,
    opts?: {
      readonly allowPartial?: boolean;
      readonly keyspace?: KeyspaceRef;
      readonly signal?: AbortSignal;
    },
  ): Promise<void> {
    const ref = opts?.keyspace ?? this.defaultKeyspace;
    const cacheKey = `${ref.namespace}/${ref.keyspace}`;
    let spec = this.routing.getCachedSchema(cacheKey);
    if (!spec) {
      const res = await this.describeKeyspace(ref, opts?.signal);
      const rawSpec = res.value.spec;
      if (!rawSpec || typeof rawSpec !== "object") {
        throw new StrataError(
          "IndexNotQueryable",
          `index ${indexName} missing`,
          {
            reason: "MISSING",
          },
        );
      }
      spec = rawSpec as Record<string, unknown>;
      this.routing.putCachedSchema(cacheKey, spec);
    }
    const indexes = Array.isArray(spec.indexes) ? spec.indexes : [];
    for (const idx of indexes) {
      if (idx && typeof idx === "object") {
        const obj = idx as Record<string, unknown>;
        if (obj.name === indexName) {
          const st = typeof obj.state === "number" ? obj.state : 0;
          if (st === 2 || (st === 1 && opts?.allowPartial)) {
            return;
          }
          const label = st === 1
            ? "BUILDING"
            : st === 3
            ? "DROPPING"
            : "UNKNOWN";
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

  put(params: {
    key: readonly unknown[];
    json: unknown;
    keyspace?: KeyspaceRef;
    if_version?: DocVersion;
    if_not_exists?: boolean;
    idempotency_key?: string;
    ttl_seconds?: number;
    never_expire?: boolean;
    return_previous?: boolean;
    durability?: WriteDurability;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    validateTtlSeconds(params.ttl_seconds);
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
    return this.transport.postRpc(
      "/strata.v1.StrataData/Put",
      {
        ...rest,
        keyspace: rest.keyspace ?? this.defaultKeyspace,
        idempotency_key: rest.idempotency_key ?? generateUuidV7(),
      },
      true,
      signal,
    );
  }

  get(params: {
    key: readonly unknown[];
    keyspace?: KeyspaceRef;
    consistency?: string;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataData/Get",
      { ...rest, keyspace: rest.keyspace ?? this.defaultKeyspace },
      false,
      signal,
    );
  }

  getMany(params: {
    keys: readonly (readonly unknown[])[];
    keyspace?: KeyspaceRef;
    filter_cel?: string;
    consistency?: string;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataData/GetMany",
      { ...rest, keyspace: rest.keyspace ?? this.defaultKeyspace },
      false,
      signal,
    );
  }

  patch(params: {
    key: readonly unknown[];
    ops: readonly Record<string, unknown>[];
    keyspace?: KeyspaceRef;
    precondition_cel?: string;
    if_version?: DocVersion;
    idempotency_key?: string;
    ttl_seconds?: number;
    never_expire?: boolean;
    return_document?: boolean;
    durability?: WriteDurability;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    validateTtlSeconds(params.ttl_seconds);
    const { signal, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataData/Patch",
      {
        ...rest,
        keyspace: rest.keyspace ?? this.defaultKeyspace,
        idempotency_key: rest.idempotency_key ?? generateUuidV7(),
      },
      true,
      signal,
    );
  }

  delete(params: {
    key: readonly unknown[];
    keyspace?: KeyspaceRef;
    if_version?: DocVersion;
    idempotency_key?: string;
    durability?: WriteDurability;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataData/Delete",
      {
        ...rest,
        keyspace: rest.keyspace ?? this.defaultKeyspace,
        idempotency_key: rest.idempotency_key ?? generateUuidV7(),
      },
      true,
      signal,
    );
  }

  batch(params: {
    ops: readonly Record<string, unknown>[];
    keyspace?: KeyspaceRef;
    idempotency_key?: string;
    durability?: WriteDurability;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataData/Batch",
      {
        ...rest,
        keyspace: rest.keyspace ?? this.defaultKeyspace,
        idempotency_key: rest.idempotency_key ?? generateUuidV7(),
      },
      true,
      signal,
    );
  }

  scan(params: {
    pattern?: readonly unknown[];
    keyspace?: KeyspaceRef;
    filter_cel?: string;
    limit?: number;
    page_token?: string;
    consistency?: string;
    include_metrics?: boolean;
    index_hint?: string;
    reverse?: boolean;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataData/Scan",
      { ...rest, keyspace: rest.keyspace ?? this.defaultKeyspace },
      false,
      signal,
    );
  }

  explain(params: {
    pattern?: readonly unknown[];
    keyspace?: KeyspaceRef;
    filter_cel?: string;
    reverse?: boolean;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataData/Explain",
      { ...rest, keyspace: rest.keyspace ?? this.defaultKeyspace },
      false,
      signal,
    );
  }

  snapshot(params: {
    keyspace?: KeyspaceRef;
    partition_id?: string;
    pattern?: readonly unknown[];
    batch_size?: number;
    max_batches?: number;
    resume_after?: string;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataData/Snapshot",
      { ...rest, keyspace: rest.keyspace ?? this.defaultKeyspace },
      false,
      signal,
    );
  }

  ensureConsumer(params: {
    consumer_group: string;
    principal?: string;
    keyspace?: KeyspaceRef;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataAdmin/EnsureConsumer",
      {
        ...rest,
        principal: rest.principal ?? "ts-sdk",
        keyspace: rest.keyspace ?? this.defaultKeyspace,
      },
      false,
      signal,
    );
  }

  subscribeBatch(params: {
    consumer_group?: string;
    keyspace?: KeyspaceRef;
    partition_id?: string;
    from_beginning?: boolean;
    from_checkpoint?: boolean;
    max_items?: number;
    wait_ms?: number;
    cursors?: readonly Record<string, unknown>[];
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataFeed/Subscribe",
      { ...rest, keyspace: rest.keyspace ?? this.defaultKeyspace },
      false,
      signal,
    );
  }

  checkpoint(params: {
    consumer_group: string;
    cursors: readonly Record<string, unknown>[];
    keyspace?: KeyspaceRef;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataFeed/Checkpoint",
      { ...rest, keyspace: rest.keyspace ?? this.defaultKeyspace },
      false,
      signal,
    );
  }

  getCheckpoints(params: {
    consumer_group: string;
    keyspace?: KeyspaceRef;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataFeed/GetCheckpoints",
      { ...rest, keyspace: rest.keyspace ?? this.defaultKeyspace },
      false,
      signal,
    );
  }

  /** Low-level RPC helper used by companion modules such as `CompetingFeedConsumer`. */
  postRpc(
    path: string,
    payload: Record<string, unknown>,
    isWrite = false,
    signal?: AbortSignal,
  ): Promise<CallResult<Record<string, unknown>>> {
    return this.transport.postRpc(path, payload, isWrite, signal);
  }
}
