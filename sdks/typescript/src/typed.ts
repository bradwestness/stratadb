/** Strongly-typed generic Keyspace<T>, PatchOp builders, and custom codec hooks. */

import type { DocVersion, KeyspaceRef, StrataClient } from "./client.ts";
import { StrataError } from "./errors.ts";
import { parseKeyPattern } from "./pattern.ts";

export interface DocumentCodec<T> {
  readonly serialize: (value: T) => unknown;
  readonly deserialize: (raw: unknown) => T;
}

export interface StrataDocument<T> {
  readonly key: readonly unknown[];
  readonly value: T;
  readonly version: DocVersion;
  readonly updatedAtMicros: number;
  readonly expiresAtMicros?: number;
}

export interface PutOptions {
  readonly ifVersion?: DocVersion;
  readonly ifNotExists?: boolean;
  readonly idempotencyKey?: string;
  readonly ttlSeconds?: number;
  readonly neverExpire?: boolean;
  readonly returnPrevious?: boolean;
  readonly signal?: AbortSignal;
}

export interface PutResult<T> {
  readonly version: DocVersion;
  readonly previous: StrataDocument<T> | null;
  readonly deduplicated: boolean;
  readonly attempts: number;
}

export interface PatchOpObject {
  readonly op: "set" | "add" | "replace" | "remove" | "increment" | "move";
  readonly path: string;
  readonly value?: unknown;
  readonly delta?: number;
  readonly from_path?: string;
}

export const PatchOp: {
  set(path: string, value: unknown): PatchOpObject;
  add(path: string, value: unknown): PatchOpObject;
  replace(path: string, value: unknown): PatchOpObject;
  remove(path: string): PatchOpObject;
  increment(path: string, delta: number): PatchOpObject;
  move(fromPath: string, toPath: string): PatchOpObject;
} = {
  set: (path: string, value: unknown): PatchOpObject => ({
    op: "set",
    path,
    value,
  }),
  add: (path: string, value: unknown): PatchOpObject => ({
    op: "add",
    path,
    value,
  }),
  replace: (path: string, value: unknown): PatchOpObject => ({
    op: "replace",
    path,
    value,
  }),
  remove: (path: string): PatchOpObject => ({ op: "remove", path }),
  increment: (path: string, delta: number): PatchOpObject => ({
    op: "increment",
    path,
    delta,
  }),
  move: (fromPath: string, toPath: string): PatchOpObject => ({
    op: "move",
    from_path: fromPath,
    path: toPath,
  }),
};

export interface PatchOptions {
  readonly preconditionCel?: string;
  readonly ifVersion?: DocVersion;
  readonly idempotencyKey?: string;
  readonly ttlSeconds?: number;
  readonly neverExpire?: boolean;
  readonly returnDocument?: boolean;
  readonly signal?: AbortSignal;
}

export interface PatchResult<T> {
  readonly version: DocVersion;
  readonly document: StrataDocument<T> | null;
  readonly deduplicated: boolean;
  readonly attempts: number;
}

export interface DeleteOptions {
  readonly ifVersion?: DocVersion;
  readonly idempotencyKey?: string;
  readonly signal?: AbortSignal;
}

export interface DeleteResult<T> {
  readonly deleted: boolean;
  readonly version: DocVersion | null;
  readonly previous: StrataDocument<T> | null;
  readonly deduplicated: boolean;
  readonly attempts: number;
}

export interface ScanOptions {
  readonly filterCel?: string;
  readonly limit?: number;
  readonly consistency?: "owner" | "linearizable" | "eventual";
  readonly includeMetrics?: boolean;
  readonly indexHint?: string;
  readonly reverse?: boolean;
  readonly signal?: AbortSignal;
}

export interface QueryMetrics {
  readonly keysExamined: number;
  readonly docsReturned: number;
  readonly seeks: number;
}

export interface ScanPage<T> {
  readonly documents: readonly StrataDocument<T>[];
  readonly filterErrors: number;
  readonly metrics: QueryMetrics | null;
  readonly attempts: number;
}

export class Keyspace<T> {
  readonly keyspaceRef: KeyspaceRef;
  private readonly client: StrataClient;
  private readonly codec: DocumentCodec<T>;

  constructor(
    client: StrataClient,
    keyspaceRef: KeyspaceRef,
    codec?: DocumentCodec<T>,
  ) {
    this.client = client;
    this.keyspaceRef = keyspaceRef;
    this.codec = codec ?? {
      serialize: (v: T): unknown => v,
      deserialize: (raw: unknown): T => raw as T,
    };
  }

  async get(
    key: readonly unknown[],
    opts?: {
      readonly consistency?: "owner" | "linearizable" | "eventual";
      readonly signal?: AbortSignal;
    },
  ): Promise<StrataDocument<T> | null> {
    const res = await this.client.get({
      key,
      keyspace: this.keyspaceRef,
      consistency: opts?.consistency,
      signal: opts?.signal,
    });
    return this.parseOptionalDoc(res.value.document);
  }

  async getMany(
    keys: readonly (readonly unknown[])[],
    opts?: {
      readonly filterCel?: string;
      readonly consistency?: "owner" | "linearizable" | "eventual";
      readonly signal?: AbortSignal;
    },
  ): Promise<readonly (StrataDocument<T> | null)[]> {
    const res = await this.client.getMany({
      keys,
      keyspace: this.keyspaceRef,
      filter_cel: opts?.filterCel,
      consistency: opts?.consistency,
      signal: opts?.signal,
    });
    const out: (StrataDocument<T> | null)[] = new Array(keys.length).fill(null);
    const items = Array.isArray(res.value.items) ? res.value.items : [];
    items.forEach((rawItem, idx) => {
      const obj = rawItem as Record<string, unknown>;
      const reqIdx = typeof obj.request_index === "number"
        ? obj.request_index
        : idx;
      if (reqIdx >= 0 && reqIdx < out.length) {
        out[reqIdx] = this.parseOptionalDoc(obj.document);
      }
    });
    return out;
  }

  async put(
    key: readonly unknown[],
    document: T,
    opts?: PutOptions,
  ): Promise<PutResult<T>> {
    const res = await this.client.put({
      key,
      json: this.codec.serialize(document),
      keyspace: this.keyspaceRef,
      if_version: opts?.ifVersion,
      if_not_exists: opts?.ifNotExists,
      idempotency_key: opts?.idempotencyKey,
      ttl_seconds: opts?.ttlSeconds,
      never_expire: opts?.neverExpire,
      return_previous: opts?.returnPrevious,
      signal: opts?.signal,
    });
    return {
      version: parseVersion(res.value.version),
      previous: this.parseOptionalDoc(res.value.previous),
      deduplicated: Boolean(res.value.deduplicated),
      attempts: res.attempts,
    };
  }

  async patch(
    key: readonly unknown[],
    ops: readonly PatchOpObject[],
    opts?: PatchOptions,
  ): Promise<PatchResult<T>> {
    const res = await this.client.patch({
      key,
      ops: ops as unknown as readonly Record<string, unknown>[],
      keyspace: this.keyspaceRef,
      precondition_cel: opts?.preconditionCel,
      if_version: opts?.ifVersion,
      idempotency_key: opts?.idempotencyKey,
      ttl_seconds: opts?.ttlSeconds,
      never_expire: opts?.neverExpire,
      return_document: opts?.returnDocument ?? true,
      signal: opts?.signal,
    });
    return {
      version: parseVersion(res.value.version),
      document: this.parseOptionalDoc(res.value.document),
      deduplicated: Boolean(res.value.deduplicated),
      attempts: res.attempts,
    };
  }

  async delete(
    key: readonly unknown[],
    opts?: DeleteOptions,
  ): Promise<DeleteResult<T>> {
    const res = await this.client.delete({
      key,
      keyspace: this.keyspaceRef,
      if_version: opts?.ifVersion,
      idempotency_key: opts?.idempotencyKey,
      signal: opts?.signal,
    });
    const ver = res.value.version ? parseVersion(res.value.version) : null;
    return {
      deleted: Boolean(res.value.deleted),
      version: ver,
      previous: this.parseOptionalDoc(res.value.previous),
      deduplicated: Boolean(res.value.deduplicated),
      attempts: res.attempts,
    };
  }

  async scan(
    pattern: string | readonly unknown[],
    opts?: ScanOptions,
  ): Promise<ScanPage<T>> {
    const patArr = typeof pattern === "string"
      ? parseKeyPattern(pattern).map((el) =>
        el.kind === "any"
          ? "*"
          : ("value" in el.element ? el.element.value : "*")
      )
      : pattern;
    const res = await this.client.scan({
      pattern: patArr,
      keyspace: this.keyspaceRef,
      filter_cel: opts?.filterCel,
      limit: opts?.limit,
      consistency: opts?.consistency,
      include_metrics: opts?.includeMetrics,
      index_hint: opts?.indexHint,
      reverse: opts?.reverse,
      signal: opts?.signal,
    });
    const rawDocs = Array.isArray(res.value.documents)
      ? res.value.documents
      : [];
    const docs = rawDocs.map((d) => this.parseDoc(d));
    const m = res.value.metrics as Record<string, unknown> | undefined;
    const metrics: QueryMetrics | null = m
      ? {
        keysExamined: Number(m.keys_examined ?? 0),
        docsReturned: Number(m.docs_returned ?? 0),
        seeks: Number(m.seeks ?? 0),
      }
      : null;
    return {
      documents: docs,
      filterErrors: Number(res.value.filter_errors ?? 0),
      metrics,
      attempts: res.attempts,
    };
  }

  async *scanIter(
    pattern: string | readonly unknown[],
    opts?: ScanOptions,
  ): AsyncGenerator<StrataDocument<T>, void, void> {
    const page = await this.scan(pattern, opts);
    for (const doc of page.documents) {
      yield doc;
    }
  }

  private parseOptionalDoc(raw: unknown): StrataDocument<T> | null {
    if (!raw || typeof raw !== "object") {
      return null;
    }
    return this.parseDoc(raw);
  }

  private parseDoc(raw: unknown): StrataDocument<T> {
    if (!raw || typeof raw !== "object") {
      throw new StrataError("Deserialization", "expected document object");
    }
    const obj = raw as Record<string, unknown>;
    try {
      const value = this.codec.deserialize(obj.json);
      return {
        key: Array.isArray(obj.key) ? obj.key : [],
        value,
        version: parseVersion(obj.version),
        updatedAtMicros: Number(obj.updated_at_micros ?? 0),
        expiresAtMicros: typeof obj.expires_at_micros === "number"
          ? obj.expires_at_micros
          : undefined,
      };
    } catch (err) {
      if (err instanceof StrataError) throw err;
      throw new StrataError(
        "Deserialization",
        err instanceof Error ? err.message : String(err),
      );
    }
  }
}

function parseVersion(raw: unknown): DocVersion {
  const obj = (raw && typeof raw === "object")
    ? (raw as Record<string, unknown>)
    : {};
  return {
    epoch: Number(obj.epoch ?? 0),
    position: Number(obj.position ?? 0),
  };
}
