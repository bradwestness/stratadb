/** Strongly-typed generic Keyspace<T> operations (`Get`, `Put`, `Patch`, `Delete`, `Batch`, `Scan`, `IndexScan`). */

import type {
  CallResult,
  DocVersion,
  KeyspaceRef,
  StrataClient,
  WriteDurability,
} from "./client.ts";
import { StrataError } from "./errors.ts";
import {
  type BatchWriteOp,
  type DeleteOptions,
  type DeleteResult,
  type DocumentCodec,
  type IndexScanOptions,
  normalizeKeyComponents,
  type PatchOpObject,
  type PatchOptions,
  type PatchResult,
  type PutOptions,
  type PutResult,
  type QueryMetrics,
  type ScanOptions,
  type ScanPage,
  type StrataDocument,
} from "./models.ts";
import { parseKeyPattern } from "./pattern.ts";
import {
  analyzeQuery,
  extractExpectedSourceVersion,
  isInternalIndexEntry,
} from "./routing.ts";

export {
  type BatchWriteOp,
  type DeleteOptions,
  type DeleteResult,
  type DocumentCodec,
  type IndexScanOptions,
  normalizeKeyComponents,
  PatchOp,
  type PatchOpObject,
  type PatchOptions,
  type PatchResult,
  type PutOptions,
  type PutResult,
  type QueryMetrics,
  type ScanOptions,
  type ScanPage,
  type StrataDocument,
} from "./models.ts";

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
      key: normalizeKeyComponents(key),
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
      keys: keys.map((k) => normalizeKeyComponents(k)),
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
      key: normalizeKeyComponents(key),
      json: this.codec.serialize(document),
      keyspace: this.keyspaceRef,
      if_version: opts?.ifVersion,
      if_not_exists: opts?.ifNotExists,
      idempotency_key: opts?.idempotencyKey,
      ttl_seconds: opts?.ttlSeconds,
      never_expire: opts?.neverExpire,
      return_previous: opts?.returnPrevious,
      durability: opts?.durability,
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
      key: normalizeKeyComponents(key),
      ops: ops as unknown as readonly Record<string, unknown>[],
      keyspace: this.keyspaceRef,
      precondition_cel: opts?.preconditionCel,
      if_version: opts?.ifVersion,
      idempotency_key: opts?.idempotencyKey,
      ttl_seconds: opts?.ttlSeconds,
      never_expire: opts?.neverExpire,
      return_document: opts?.returnDocument ?? true,
      durability: opts?.durability,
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
      key: normalizeKeyComponents(key),
      keyspace: this.keyspaceRef,
      if_version: opts?.ifVersion,
      idempotency_key: opts?.idempotencyKey,
      durability: opts?.durability,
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

  /** Executes a bounded half-open range deletion (`StrataData/DeleteRange`). */
  deleteRange(params: {
    readonly startKey?: readonly unknown[];
    readonly startKeyEncoded?: string;
    readonly endKey?: readonly unknown[];
    readonly maxDeletes?: number;
    readonly durability?: WriteDurability;
    readonly signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    return this.client.deleteRange({
      keyspace: this.keyspaceRef,
      start_key: params.startKey
        ? normalizeKeyComponents(params.startKey)
        : undefined,
      start_key_encoded: params.startKeyEncoded,
      end_key: params.endKey
        ? normalizeKeyComponents(params.endKey)
        : undefined,
      max_deletes: params.maxDeletes,
      durability: params.durability,
      signal: params.signal,
    });
  }

  /** Executes an atomic multi-key batch write (`StrataData/Batch`). */
  batch(
    ops: readonly BatchWriteOp[],
    opts?: {
      readonly idempotencyKey?: string;
      readonly durability?: WriteDurability;
      readonly signal?: AbortSignal;
    },
  ): Promise<CallResult<Record<string, unknown>>> {
    const wireOps = ops.map((item) => {
      const obj: Record<string, unknown> = {
        op: item.op,
        key: normalizeKeyComponents(item.key),
      };
      if (item.op === "put") {
        obj.json = this.codec.serialize(item.json as T);
        if (item.ifNotExists) obj.if_not_exists = true;
      } else if (item.op === "patch" && item.ops) {
        obj.ops = item.ops;
      }
      if (item.ifVersion) obj.if_version = item.ifVersion;
      return obj;
    });
    return this.client.batch({
      ops: wireOps,
      keyspace: this.keyspaceRef,
      idempotency_key: opts?.idempotencyKey,
      durability: opts?.durability,
      signal: opts?.signal,
    });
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
      page_token: opts?.pageToken,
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
    const nextPageToken = typeof res.value.next_page_token === "string" &&
        res.value.next_page_token.length > 0
      ? res.value.next_page_token
      : undefined;
    return {
      documents: docs,
      filterErrors: Number(res.value.filter_errors ?? 0),
      metrics,
      attempts: res.attempts,
      nextPageToken,
      recommendations: analyzeQuery(metrics, Boolean(opts?.filterCel)),
    };
  }

  /** Iterates across all pages of a scan following `nextPageToken`. */
  async *scanIter(
    pattern: string | readonly unknown[],
    opts?: ScanOptions,
  ): AsyncGenerator<StrataDocument<T>, void, void> {
    let pageToken = opts?.pageToken;
    while (true) {
      const page = await this.scan(pattern, { ...opts, pageToken });
      for (const doc of page.documents) {
        yield doc;
      }
      if (!page.nextPageToken) {
        break;
      }
      pageToken = page.nextPageToken;
    }
  }

  /** Executes an indexed scan with 10 s cached schema check and `(sourceEpoch, sourcePosition)` verify (`IX-01`..`IX-06`). */
  async indexScan(
    indexName: string,
    pattern: string | readonly unknown[],
    opts?: IndexScanOptions,
  ): Promise<readonly StrataDocument<T>[]> {
    const scope = await this.client.checkIndexQueryable(indexName, {
      allowPartial: opts?.allowPartial,
      keyspace: this.keyspaceRef,
      signal: opts?.signal,
    });
    if (scope === "local") {
      const page = await this.scan(pattern, {
        limit: opts?.limit,
        filterCel: opts?.filterCel,
        consistency: opts?.consistency,
        indexHint: indexName,
        signal: opts?.signal,
      });
      return page.documents;
    }
    const patArr = typeof pattern === "string"
      ? parseKeyPattern(pattern).map((el) =>
        el.kind === "any"
          ? "*"
          : ("value" in el.element ? el.element.value : "*")
      )
      : pattern;
    const rawRes = await this.client.scan({
      pattern: patArr,
      keyspace: {
        namespace: this.keyspaceRef.namespace,
        keyspace: `${this.keyspaceRef.keyspace}.index.${indexName}`,
      },
      limit: opts?.limit,
      consistency: opts?.consistency,
      signal: opts?.signal,
    });
    const rawDocs = Array.isArray(rawRes.value.documents)
      ? rawRes.value.documents
      : [];
    if (rawDocs.length === 0) {
      return [];
    }
    const keys: unknown[] = [];
    const expected: ({ epoch?: number; position: number } | undefined)[] = [];
    for (const raw of rawDocs) {
      if (!raw || typeof raw !== "object") continue;
      const obj = raw as Record<string, unknown>;
      if (isInternalIndexEntry(obj)) continue;
      const body = (obj.json && typeof obj.json === "object")
        ? (obj.json as Record<string, unknown>)
        : {};
      if (body.dead === true) continue;
      const srcKey = extractIndexSourceKey(body, obj.key);
      if (srcKey === undefined) continue;
      keys.push(srcKey);
      expected.push(extractExpectedSourceVersion(body));
    }
    if (keys.length === 0) {
      return [];
    }
    const gmRes = await this.client.getMany({
      keys,
      keyspace: this.keyspaceRef,
      filter_cel: opts?.filterCel,
      consistency: opts?.consistency,
      signal: opts?.signal,
    });
    const fetched: (StrataDocument<T> | null)[] = new Array(keys.length).fill(
      null,
    );
    const items = Array.isArray(gmRes.value.items) ? gmRes.value.items : [];
    items.forEach((rawItem, idx) => {
      const obj = rawItem as Record<string, unknown>;
      const reqIdx = typeof obj.request_index === "number"
        ? obj.request_index
        : idx;
      if (reqIdx >= 0 && reqIdx < fetched.length) {
        fetched[reqIdx] = this.parseOptionalDoc(obj.document);
      }
    });
    const verify = opts?.verifySourceVersion ?? true;
    const out: StrataDocument<T>[] = [];
    fetched.forEach((doc, i) => {
      if (!doc) return;
      const exp = expected[i];
      if (
        verify && exp !== undefined &&
        (doc.version.position !== exp.position ||
          (exp.epoch !== undefined && doc.version.epoch !== exp.epoch))
      ) {
        return;
      }
      out.push(doc);
    });
    return out;
  }

  private parseOptionalDoc(raw: unknown): StrataDocument<T> | null {
    return raw && typeof raw === "object" ? this.parseDoc(raw) : null;
  }

  private parseDoc(raw: unknown): StrataDocument<T> {
    if (!raw || typeof raw !== "object") {
      throw new StrataError("Deserialization", "expected document object");
    }
    const obj = raw as Record<string, unknown>;
    try {
      return {
        key: Array.isArray(obj.key) ? obj.key : [],
        value: this.codec.deserialize(obj.json),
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

function extractIndexSourceKey(
  body: Record<string, unknown>,
  rawKey: unknown,
): unknown {
  const hex = typeof body.source_key_hex === "string"
    ? body.source_key_hex
    : typeof body.sourceKeyHex === "string"
    ? body.sourceKeyHex
    : undefined;
  if (hex && hex.length > 0) {
    return { $encoded_key: hex };
  }
  if (Array.isArray(body.sourceKey)) {
    return normalizeKeyComponents(body.sourceKey);
  }
  if (Array.isArray(rawKey) && rawKey.length > 0) {
    const last = rawKey[rawKey.length - 1];
    if (
      typeof last === "string" &&
      (last.startsWith("0x") || last.startsWith("0X"))
    ) {
      return { $encoded_key: last.slice(2) };
    }
    return normalizeKeyComponents(rawKey);
  }
  return undefined;
}
