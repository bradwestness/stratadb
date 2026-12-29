/** Scale-out ChangeFeedProcessor + live server-backed LiveChangeFeedProcessor (`DL-01`..`DL-05`). */

import type { CallResult, KeyspaceRef, StrataClient } from "./client.ts";
import { StrataError } from "./errors.ts";

export type PoisonPolicy = "DeadLetter" | "Handler" | "Stop";

export interface FeedRecord {
  readonly partitionId: string;
  readonly position: number;
  readonly key: readonly unknown[];
  readonly payload: unknown;
}

export interface PoisonChange {
  readonly record: FeedRecord;
  readonly reason: string;
  readonly attempts: number;
  readonly idempotencyKey: string;
}

export interface BatchOutcome {
  readonly processed: number;
  readonly deadLettered: readonly PoisonChange[];
}

/** Canonical dead-letter idempotency key (`dl:{partitionId}:{position}:{opIndex}`). */
export function deadLetterIdempotencyKey(
  partitionId: string,
  position: number,
  opIndex: number = 0,
): string {
  return `dl:${partitionId}:${position}:${opIndex}`;
}

export class ChangeFeedProcessor {
  private readonly policy: PoisonPolicy;
  private readonly maxAttempts: number;
  private readonly deadLetters: PoisonChange[] = [];
  private readonly onPoison?: (poison: PoisonChange) => Promise<void> | void;

  constructor(opts: {
    consumerGroup: string;
    policy?: PoisonPolicy;
    maxAttempts?: number;
    onPoison?: (poison: PoisonChange) => Promise<void> | void;
  }) {
    void opts.consumerGroup;
    this.policy = opts.policy ?? "DeadLetter";
    this.maxAttempts = Math.max(1, opts.maxAttempts ?? 5);
    this.onPoison = opts.onPoison;
  }

  async processBatch(
    records: readonly FeedRecord[],
    handler: (record: FeedRecord) => Promise<void> | void,
  ): Promise<BatchOutcome> {
    let processed = 0;
    const newlyDead: PoisonChange[] = [];

    for (const rec of records) {
      let lastErr: unknown = null;
      let succeeded = false;
      for (let attempt = 1; attempt <= this.maxAttempts; attempt++) {
        try {
          await handler(rec);
          succeeded = true;
          processed++;
          break;
        } catch (err) {
          lastErr = err;
          if (err instanceof StrataError && err.kind === "Deserialization") {
            break;
          }
        }
      }
      if (!succeeded) {
        const poison: PoisonChange = {
          record: rec,
          reason: lastErr instanceof Error ? lastErr.message : String(lastErr),
          attempts: lastErr instanceof StrataError &&
              lastErr.kind === "Deserialization"
            ? 1
            : this.maxAttempts,
          idempotencyKey: deadLetterIdempotencyKey(
            rec.partitionId,
            rec.position,
            0,
          ),
        };
        if (this.policy === "Stop") {
          throw new StrataError("PoisonStop", poison.reason, {
            attempts: poison.attempts,
          });
        }
        if (this.policy === "Handler" && this.onPoison) {
          await this.onPoison(poison);
        } else {
          this.deadLetters.push(poison);
          newlyDead.push(poison);
        }
      }
    }
    return { processed, deadLettered: newlyDead };
  }

  async replayDeadLetters(
    handler: (record: FeedRecord) => Promise<void> | void,
  ): Promise<number> {
    const remaining: PoisonChange[] = [];
    let replayed = 0;
    for (const item of this.deadLetters) {
      try {
        await handler(item.record);
        replayed++;
      } catch {
        remaining.push(item);
      }
    }
    this.deadLetters.length = 0;
    this.deadLetters.push(...remaining);
    return replayed;
  }

  pendingDeadLetters(): readonly PoisonChange[] {
    return this.deadLetters;
  }
}

/**
 * Live server-backed change-feed processor wiring `EnsureConsumer`,
 * `StrataFeed/Subscribe`, single-record poison isolation, `{ks}.deadletter.{consumer}`
 * persistence (`dl:{pid}:{pos}:{op}`), and `StrataFeed/Checkpoint`.
 */
export class LiveChangeFeedProcessor {
  private readonly client: StrataClient;
  private readonly keyspace: KeyspaceRef;
  private readonly consumerGroup: string;
  private readonly inner: ChangeFeedProcessor;
  private deadLetterKeyspace?: string;

  constructor(opts: {
    client: StrataClient;
    consumerGroup: string;
    keyspace?: KeyspaceRef;
    policy?: PoisonPolicy;
    maxAttempts?: number;
    onPoison?: (poison: PoisonChange) => Promise<void> | void;
  }) {
    this.client = opts.client;
    this.keyspace = opts.keyspace ?? opts.client.defaultKeyspace;
    this.consumerGroup = opts.consumerGroup;
    this.inner = new ChangeFeedProcessor({
      consumerGroup: opts.consumerGroup,
      policy: opts.policy,
      maxAttempts: opts.maxAttempts,
      onPoison: opts.onPoison,
    });
  }

  async start(
    principal: string = "ts-sdk",
    signal?: AbortSignal,
  ): Promise<CallResult<Record<string, unknown>>> {
    const res = await this.client.ensureConsumer({
      consumer_group: this.consumerGroup,
      principal,
      keyspace: this.keyspace,
      signal,
    });
    if (typeof res.value.deadletter_keyspace === "string") {
      this.deadLetterKeyspace = res.value.deadletter_keyspace;
    }
    return res;
  }

  async pollAndProcess(
    handler: (record: FeedRecord) => Promise<void> | void,
    opts?: {
      readonly fromBeginning?: boolean;
      readonly maxItems?: number;
      readonly signal?: AbortSignal;
    },
  ): Promise<BatchOutcome> {
    const maxItems = Math.max(1, opts?.maxItems ?? 100);
    const partitions = await this.discoverActivePartitions(opts?.signal);
    let totalProcessed = 0;
    const totalDeadLettered: PoisonChange[] = [];

    for (const partitionId of partitions) {
      const outcome = await this.pollPartition(
        partitionId,
        handler,
        opts?.fromBeginning ?? false,
        maxItems,
        opts?.signal,
      );
      totalProcessed += outcome.processed;
      if (outcome.deadLettered.length > 0) {
        totalDeadLettered.push(...outcome.deadLettered);
      }
    }
    return { processed: totalProcessed, deadLettered: totalDeadLettered };
  }

  private async discoverActivePartitions(
    signal?: AbortSignal,
  ): Promise<readonly (string | undefined)[]> {
    try {
      const res = await this.client.getRouting(this.keyspace, signal);
      const rawParts = Array.isArray(res.value.partitions)
        ? res.value.partitions
        : [];
      const seen = new Set<string>();
      const ids: string[] = [];
      for (const raw of rawParts) {
        if (!raw || typeof raw !== "object") continue;
        const part = raw as Record<string, unknown>;
        if (part.sealed === true) continue;
        if (
          typeof part.partition_id === "string" &&
          part.partition_id.length > 0 && !seen.has(part.partition_id)
        ) {
          seen.add(part.partition_id);
          ids.push(part.partition_id);
        }
      }
      return ids.length > 0 ? ids : [undefined];
    } catch (err) {
      if (err instanceof StrataError && err.kind === "NotFound") {
        return [undefined];
      }
      throw err;
    }
  }

  private async pollPartition(
    partitionId: string | undefined,
    handler: (record: FeedRecord) => Promise<void> | void,
    fromBeginning: boolean,
    maxItems: number,
    signal?: AbortSignal,
  ): Promise<BatchOutcome> {
    const subRes = await this.client.subscribeBatch({
      keyspace: this.keyspace,
      consumer_group: this.consumerGroup,
      ...(partitionId ? { partition_id: partitionId } : {}),
      from_beginning: fromBeginning,
      from_checkpoint: !fromBeginning,
      max_items: maxItems,
      signal,
    });
    const { records, safeCursors } = parseSubscribeBatch(
      subRes.value,
      partitionId ?? "",
      maxItems,
    );

    const outcome = await this.inner.processBatch(records, handler);
    for (const poison of outcome.deadLettered) {
      await this.persistDeadLetter(poison, signal);
    }
    if (safeCursors.size > 0) {
      const curArr = Array.from(safeCursors.entries()).map(([pid, c]) => ({
        partition_id: pid,
        epoch: c.epoch,
        position: c.position,
      }));
      await this.client.checkpoint({
        keyspace: this.keyspace,
        consumer_group: this.consumerGroup,
        cursors: curArr,
        signal,
      });
    }
    return outcome;
  }

  persistDeadLetter(
    poison: PoisonChange,
    signal?: AbortSignal,
  ): Promise<CallResult<Record<string, unknown>>> {
    const dlKs = this.deadLetterKeyspace ??
      `${this.keyspace.keyspace}.deadletter.${this.consumerGroup}`;
    return this.client.put({
      keyspace: { namespace: this.keyspace.namespace, keyspace: dlKs },
      key: [poison.record.partitionId, poison.record.position, 0],
      json: {
        partitionId: poison.record.partitionId,
        position: poison.record.position,
        reason: poison.reason,
        attempts: poison.attempts,
        idempotencyKey: poison.idempotencyKey,
      },
      idempotency_key: poison.idempotencyKey,
      signal,
    });
  }
}

function normalizeEpoch(epoch: number, position: number): number {
  return position === 0 ? 0 : Math.max(1, epoch);
}

function parseSubscribeBatch(
  body: Record<string, unknown>,
  fallbackPid: string,
  maxItems: number,
): {
  records: FeedRecord[];
  safeCursors: Map<string, { epoch: number; position: number }>;
} {
  const records: FeedRecord[] = [];
  const pending = new Map<string, { epoch: number; position: number }>();
  const inferredSafe = new Map<string, { epoch: number; position: number }>();
  const items = Array.isArray(body.items) ? body.items : [];

  for (const raw of items) {
    if (!raw || typeof raw !== "object") continue;
    const item = raw as Record<string, unknown>;
    const cur = (item.cursor && typeof item.cursor === "object")
      ? (item.cursor as Record<string, unknown>)
      : {};
    if (item.type === "change") {
      const pid =
        typeof cur.partition_id === "string" && cur.partition_id.length > 0
          ? cur.partition_id
          : fallbackPid;
      const epoch = typeof cur.epoch === "number" ? cur.epoch : 1;
      const pos = typeof cur.position === "number" ? cur.position : 0;
      if (pid.length > 0) {
        const prev = pending.get(pid);
        if (prev && pos > prev.position) {
          inferredSafe.set(pid, prev);
        }
        pending.set(pid, { epoch: normalizeEpoch(epoch, pos), position: pos });
      }
      records.push({
        partitionId: pid,
        position: pos,
        key: Array.isArray(item.key) ? item.key : ["<unknown>"],
        payload: item.payload ?? null,
      });
    } else if (item.type === "heartbeat") {
      const pid = typeof cur.partition_id === "string"
        ? cur.partition_id
        : fallbackPid;
      const pos = typeof cur.position === "number" ? cur.position : 0;
      const prev = pending.get(pid);
      if (prev && pos >= prev.position) {
        inferredSafe.set(pid, prev);
        pending.delete(pid);
      }
    } else if (item.type === "sealed") {
      const pid = typeof item.partition_id === "string"
        ? item.partition_id
        : "";
      const prev = pending.get(pid);
      if (prev) {
        inferredSafe.set(pid, prev);
        pending.delete(pid);
      }
    }
  }

  if (Array.isArray(body.safe_cursors)) {
    const serverSafe = new Map<string, { epoch: number; position: number }>();
    for (const raw of body.safe_cursors) {
      if (!raw || typeof raw !== "object") continue;
      const cur = raw as Record<string, unknown>;
      const pid = typeof cur.partition_id === "string" ? cur.partition_id : "";
      if (!pid) continue;
      const epoch = typeof cur.epoch === "number" ? cur.epoch : 1;
      const pos = typeof cur.position === "number" ? cur.position : 0;
      serverSafe.set(pid, { epoch: normalizeEpoch(epoch, pos), position: pos });
    }
    return { records, safeCursors: serverSafe };
  }

  if (records.length < maxItems) {
    for (const [pid, cur] of pending.entries()) {
      inferredSafe.set(pid, cur);
    }
  }
  return { records, safeCursors: inferredSafe };
}
