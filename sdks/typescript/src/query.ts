import type { CallResult, KeyspaceRef } from "./client.ts";
import type { RpcTransport } from "./transport.ts";

/** One server-side aggregate metric definition. */
export interface AggregateSpec {
  readonly alias: string;
  readonly op: "COUNT" | "SUM" | "MIN" | "MAX" | "AVG";
  readonly field_path?: string;
}

/** Time-travel (`getAsOf`, `history`), `aggregate` pushdown, and `watchBatch` query client. */
export class StrataQueryClient {
  private readonly transport: RpcTransport;
  private readonly defaultKeyspace: KeyspaceRef;

  constructor(transport: RpcTransport, defaultKeyspace: KeyspaceRef) {
    this.transport = transport;
    this.defaultKeyspace = defaultKeyspace;
  }

  getAsOf(params: {
    key: readonly unknown[];
    as_of_micros: number;
    keyspace?: KeyspaceRef;
    consistency?: string;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, key, as_of_micros, keyspace, consistency } = params;
    const payload: Record<string, unknown> = {
      keyspace: keyspace ?? this.defaultKeyspace,
      key,
      as_of_micros,
    };
    if (consistency !== undefined) {
      payload.consistency = consistency;
    }
    return this.transport.postRpc(
      "/strata.v1.StrataData/Get",
      payload,
      false,
      signal,
    );
  }

  history(params: {
    key: readonly unknown[];
    as_of_micros?: number;
    since_micros?: number;
    limit?: number;
    reverse?: boolean;
    keyspace?: KeyspaceRef;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, keyspace, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataData/History",
      { ...rest, keyspace: keyspace ?? this.defaultKeyspace },
      false,
      signal,
    );
  }

  aggregate(params: {
    pattern: readonly unknown[];
    metrics: readonly AggregateSpec[];
    group_by?: readonly string[];
    filter_cel?: string;
    consistency?: string;
    include_metrics?: boolean;
    keyspace?: KeyspaceRef;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, keyspace, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataData/Aggregate",
      { ...rest, keyspace: keyspace ?? this.defaultKeyspace },
      false,
      signal,
    );
  }

  watchBatch(params: {
    pattern: readonly unknown[];
    filter_cel?: string;
    include_initial?: boolean;
    partition_id?: string;
    max_items?: number;
    wait_ms?: number;
    keyspace?: KeyspaceRef;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, keyspace, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataFeed/Watch",
      { ...rest, keyspace: keyspace ?? this.defaultKeyspace },
      false,
      signal,
    );
  }
}
