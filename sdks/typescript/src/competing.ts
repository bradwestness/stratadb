/**
 * Brokerless competing-consumer client (`StrataFeed/Consume*`) supporting KEDA
 * `N >> partitions` worker scaling in `KEY_STICKY` (default) or `UNORDERED` mode,
 * automatic partition discovery, split lineage following, and graceful `drain()`.
 */

import type { KeyspaceRef, StrataClient } from "./client.ts";

export type ConsumeMode = "KEY_STICKY" | "UNORDERED";

const MAX_PULL_RECORDS = 1024;

export interface LeasedFeedRecord {
  readonly partitionId: string;
  readonly deliveryId: number;
  readonly opIndex: number;
  readonly attempt: number;
  readonly leaseExpiresAtMs: number;
  readonly change: Record<string, unknown>;
}

export interface ConsumePullResult {
  readonly records: readonly LeasedFeedRecord[];
  readonly ackedFloor: number;
  readonly lagEntries: number;
  readonly inFlight: number;
  readonly sealedChildren: readonly string[];
}

export interface CompetingBatchOutcome {
  readonly processed: number;
  readonly nacked: number;
}

export interface CompetingConsumerOptions {
  readonly consumerGroup: string;
  readonly workerId: string;
  readonly keyspace?: KeyspaceRef;
  readonly mode?: ConsumeMode;
  readonly maxRecords?: number;
  readonly visibilityTimeoutMs?: number;
  readonly maxDeliveryAttempts?: number;
}

function clampPullLimit(limit: number): number {
  return Math.min(MAX_PULL_RECORDS, Math.max(1, Math.trunc(limit)));
}

/** High-level brokerless competing-consumer client over StrataDB's HTTP-JSON gateway. */
export class CompetingFeedConsumer {
  private readonly client: StrataClient;
  private readonly ks: KeyspaceRef;
  private readonly consumerGroup: string;
  private readonly workerId: string;
  private readonly mode: ConsumeMode;
  private readonly maxRecords: number;
  private readonly visibilityTimeoutMs: number;
  private readonly maxDeliveryAttempts: number;
  private readonly activePartitions = new Set<string>();
  private readonly drainablePartitions = new Set<string>();
  private readonly sealedPartitions = new Set<string>();

  constructor(client: StrataClient, opts: CompetingConsumerOptions) {
    this.client = client;
    this.ks = opts.keyspace ?? client.defaultKeyspace;
    this.consumerGroup = opts.consumerGroup;
    this.workerId = opts.workerId;
    this.mode = opts.mode ?? "KEY_STICKY";
    this.maxRecords = clampPullLimit(opts.maxRecords ?? 32);
    this.visibilityTimeoutMs = opts.visibilityTimeoutMs ?? 30_000;
    this.maxDeliveryAttempts = opts.maxDeliveryAttempts ?? 5;
  }

  /** Refreshes routing and registers all unsealed partitions for polling. */
  async discoverPartitions(signal?: AbortSignal): Promise<string[]> {
    const res = await this.client.getRouting(this.ks, signal);
    const parts = Array.isArray(res.value.partitions)
      ? res.value.partitions as Array<Record<string, unknown>>
      : [];
    for (const p of parts) {
      const pid = typeof p?.partition_id === "string" ? p.partition_id : "";
      if (pid.length > 0 && !this.sealedPartitions.has(pid)) {
        this.activePartitions.add(pid);
      }
    }
    return [...this.activePartitions];
  }

  /** Pulls leased records from a single partition, updating split lineage if sealed. */
  async pullPartition(
    partitionId: string,
    maxRecords = this.maxRecords,
    signal?: AbortSignal,
  ): Promise<ConsumePullResult> {
    const payload: Record<string, unknown> = {
      keyspace: this.ks,
      consumer_group: this.consumerGroup,
      partition_id: partitionId,
      worker_id: this.workerId,
      mode: this.mode,
      max_records: clampPullLimit(maxRecords),
      visibility_timeout_ms: this.visibilityTimeoutMs,
      max_delivery_attempts: this.maxDeliveryAttempts,
    };
    const res = await this.client.postRpc(
      "/strata.v1.StrataFeed/ConsumePull",
      payload,
      false,
      signal,
    );
    const rawRecords = Array.isArray(res.value.records)
      ? res.value.records as Array<Record<string, unknown>>
      : [];
    const records: LeasedFeedRecord[] = rawRecords.map((r) => ({
      partitionId,
      deliveryId: Number(r.delivery_id ?? 0),
      opIndex: Number(r.op_index ?? 0),
      attempt: Math.max(1, Number(r.attempt ?? 1)),
      leaseExpiresAtMs: Number(r.lease_expires_at_ms ?? 0),
      change: r.change && typeof r.change === "object"
        ? (r.change as Record<string, unknown>)
        : {},
    }));
    if (!this.sealedPartitions.has(partitionId)) {
      this.activePartitions.add(partitionId);
    }
    if (records.length > 0) {
      this.drainablePartitions.add(partitionId);
    }
    const sealed = res.value.sealed && typeof res.value.sealed === "object"
      ? (res.value.sealed as { child_partition_ids?: unknown })
      : null;
    const sealedChildren = Array.isArray(sealed?.child_partition_ids)
      ? sealed.child_partition_ids.filter((c): c is string =>
        typeof c === "string" && c.length > 0
      )
      : [];
    if (sealed) {
      this.sealedPartitions.add(partitionId);
      this.activePartitions.delete(partitionId);
      for (const child of sealedChildren) {
        if (!this.sealedPartitions.has(child)) {
          this.activePartitions.add(child);
        }
      }
    }
    return {
      records,
      ackedFloor: Number(res.value.acked_floor ?? 0),
      lagEntries: Number(res.value.lag_entries ?? 0),
      inFlight: Number(res.value.in_flight ?? 0),
      sealedChildren,
    };
  }

  /** Pulls records across all discovered partitions (auto-discovering on first call). */
  async pull(
    maxRecords = this.maxRecords,
    signal?: AbortSignal,
  ): Promise<LeasedFeedRecord[]> {
    if (this.activePartitions.size === 0) {
      await this.discoverPartitions(signal);
    }
    const out: LeasedFeedRecord[] = [];
    let remaining = clampPullLimit(maxRecords);
    for (const pid of [...this.activePartitions]) {
      if (remaining <= 0) break;
      try {
        const res = await this.pullPartition(pid, remaining, signal);
        out.push(...res.records);
        remaining -= res.records.length;
      } catch (err) {
        if (out.length > 0) {
          return out;
        }
        throw err;
      }
    }
    return out;
  }

  /** Acknowledges processed deliveries on `partitionId`. */
  async ack(
    partitionId: string,
    deliveryIds: readonly number[],
    signal?: AbortSignal,
  ): Promise<number> {
    if (deliveryIds.length === 0) return 0;
    const res = await this.client.postRpc(
      "/strata.v1.StrataFeed/ConsumeAck",
      {
        keyspace: this.ks,
        consumer_group: this.consumerGroup,
        partition_id: partitionId,
        worker_id: this.workerId,
        delivery_ids: [...deliveryIds],
      },
      false,
      signal,
    );
    return Number(res.value.acked_count ?? 0);
  }

  /** Negatively acknowledges a delivery on `partitionId`. */
  async nack(
    partitionId: string,
    deliveryId: number,
    reason: string,
    terminal = false,
    signal?: AbortSignal,
  ): Promise<string> {
    const res = await this.client.postRpc(
      "/strata.v1.StrataFeed/ConsumeNack",
      {
        keyspace: this.ks,
        consumer_group: this.consumerGroup,
        partition_id: partitionId,
        worker_id: this.workerId,
        delivery_id: deliveryId,
        reason,
        terminal,
      },
      false,
      signal,
    );
    return String(res.value.outcome ?? "stale");
  }

  /** Extends the visibility timeout for active deliveries on `partitionId`. */
  async extendLease(
    partitionId: string,
    deliveryIds: readonly number[],
    signal?: AbortSignal,
  ): Promise<number> {
    if (deliveryIds.length === 0) return 0;
    const res = await this.client.postRpc(
      "/strata.v1.StrataFeed/ConsumeExtendLease",
      {
        keyspace: this.ks,
        consumer_group: this.consumerGroup,
        partition_id: partitionId,
        worker_id: this.workerId,
        delivery_ids: [...deliveryIds],
      },
      false,
      signal,
    );
    return Number(res.value.extended_count ?? 0);
  }

  /** Releases all in-flight leases held by this worker across all active & drainable partitions. */
  async drain(graceful = true, signal?: AbortSignal): Promise<number> {
    let released = 0;
    const targets = new Set([
      ...this.activePartitions,
      ...this.drainablePartitions,
    ]);
    for (const pid of targets) {
      const res = await this.client.postRpc(
        "/strata.v1.StrataFeed/ConsumeRelease",
        {
          keyspace: this.ks,
          consumer_group: this.consumerGroup,
          partition_id: pid,
          worker_id: this.workerId,
          graceful,
        },
        false,
        signal,
      );
      released += Number(res.value.released_count ?? 0);
      this.drainablePartitions.delete(pid);
    }
    return released;
  }

  /** Pulls records across discovered partitions, invokes `handler` per record, and Acks/Nacks. */
  async pollAndProcess(
    handler: (record: LeasedFeedRecord) => Promise<void> | void,
    maxRecords = this.maxRecords,
    signal?: AbortSignal,
  ): Promise<CompetingBatchOutcome> {
    const records = await this.pull(maxRecords, signal);
    const acksByPartition = new Map<string, number[]>();
    let processed = 0;
    let nacked = 0;
    let firstErr: unknown = null;
    for (const rec of records) {
      if (signal?.aborted) {
        firstErr = signal.reason ?? new DOMException("Aborted", "AbortError");
        break;
      }
      try {
        await handler(rec);
        const list = acksByPartition.get(rec.partitionId) ?? [];
        list.push(rec.deliveryId);
        acksByPartition.set(rec.partitionId, list);
        processed++;
      } catch (err) {
        if (signal?.aborted) {
          firstErr = err;
          break;
        }
        const msg = err instanceof Error ? err.message : String(err);
        try {
          await this.nack(rec.partitionId, rec.deliveryId, msg, false, signal);
        } catch (nackErr) {
          firstErr ??= nackErr;
        }
        nacked++;
      }
    }
    for (const [pid, ids] of acksByPartition.entries()) {
      try {
        await this.ack(pid, ids, signal);
      } catch (ackErr) {
        firstErr ??= ackErr;
      }
    }
    if (firstErr !== null) {
      throw firstErr;
    }
    return { processed, nacked };
  }
}
