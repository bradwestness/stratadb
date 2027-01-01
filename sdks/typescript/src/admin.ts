import type { CallResult, KeyspaceRef } from "./client.ts";
import type { RpcTransport } from "./transport.ts";

/** Application-level keyspace schema, consumer lifecycle, and index-advice admin client. */
export class StrataAdminClient {
  private readonly transport: RpcTransport;
  private readonly defaultKeyspace: KeyspaceRef;

  constructor(transport: RpcTransport, defaultKeyspace: KeyspaceRef) {
    this.transport = transport;
    this.defaultKeyspace = defaultKeyspace;
  }

  createKeyspace(params: {
    spec: Record<string, unknown>;
    if_not_exists?: boolean;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, spec, if_not_exists } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataAdmin/CreateKeyspace",
      { spec, if_not_exists: if_not_exists ?? true },
      false,
      signal,
    );
  }

  applySchema(params: {
    namespace?: string;
    keyspaces?: readonly Record<string, unknown>[];
    drop_keyspaces?: readonly string[];
    expected_schema_versions?: Record<string, number>;
    drop_grace_seconds?: number;
    dry_run?: boolean;
    access?: Record<string, unknown>;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const { signal, ...rest } = params;
    return this.transport.postRpc(
      "/strata.v1.StrataAdmin/ApplySchema",
      { ...rest, namespace: rest.namespace ?? this.defaultKeyspace.namespace },
      false,
      signal,
    );
  }

  listKeyspaces(params?: {
    namespace?: string;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    return this.transport.postRpc(
      "/strata.v1.StrataAdmin/ListKeyspaces",
      { namespace: params?.namespace ?? this.defaultKeyspace.namespace },
      false,
      params?.signal,
    );
  }

  dropKeyspace(params?: {
    keyspace?: KeyspaceRef;
    grace_period_seconds?: number;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    const payload: Record<string, unknown> = {
      keyspace: params?.keyspace ?? this.defaultKeyspace,
    };
    if (params?.grace_period_seconds !== undefined) {
      payload.grace_period_seconds = params.grace_period_seconds;
    }
    return this.transport.postRpc(
      "/strata.v1.StrataAdmin/DropKeyspace",
      payload,
      false,
      params?.signal,
    );
  }

  undropKeyspace(params?: {
    keyspace?: KeyspaceRef;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    return this.transport.postRpc(
      "/strata.v1.StrataAdmin/UndropKeyspace",
      { keyspace: params?.keyspace ?? this.defaultKeyspace },
      false,
      params?.signal,
    );
  }

  listConsumers(params?: {
    keyspace?: KeyspaceRef;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    return this.transport.postRpc(
      "/strata.v1.StrataAdmin/ListConsumers",
      { keyspace: params?.keyspace ?? this.defaultKeyspace },
      false,
      params?.signal,
    );
  }

  dropConsumer(params: {
    consumer_group: string;
    force?: boolean;
    keyspace?: KeyspaceRef;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    return this.transport.postRpc(
      "/strata.v1.StrataAdmin/DropConsumer",
      {
        keyspace: params.keyspace ?? this.defaultKeyspace,
        consumer_group: params.consumer_group,
        force: params.force ?? false,
      },
      false,
      params.signal,
    );
  }

  getIndexAdvice(params?: {
    keyspace?: KeyspaceRef;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    return this.transport.postRpc(
      "/strata.v1.StrataAdmin/GetIndexAdvice",
      { keyspace: params?.keyspace ?? this.defaultKeyspace },
      false,
      params?.signal,
    );
  }

  setUpgradeGate(params: {
    paused: boolean;
    target_version?: string;
    reason: string;
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    return this.transport.postRpc(
      "/strata.v1.StrataAdmin/SetUpgradeGate",
      {
        paused: params.paused,
        target_version: params.target_version ?? "",
        reason: params.reason,
      },
      false,
      params.signal,
    );
  }

  getUpgradeGate(params?: {
    signal?: AbortSignal;
  }): Promise<CallResult<Record<string, unknown>>> {
    return this.transport.postRpc(
      "/strata.v1.StrataAdmin/GetUpgradeGate",
      {},
      false,
      params?.signal,
    );
  }
}
