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
    const subRes = await this.client.subscribeBatch({
      keyspace: this.keyspace,
      consumer_group: this.consumerGroup,
      from_beginning: opts?.fromBeginning ?? false,
      from_checkpoint: !(opts?.fromBeginning ?? false),
      max_items: opts?.maxItems ?? 100,
      signal: opts?.signal,
    });
    const records: FeedRecord[] = [];
    const cursors = new Map<string, { epoch: number; position: number }>();
    const items = Array.isArray(subRes.value.items) ? subRes.value.items : [];
    for (const raw of items) {
      if (!raw || typeof raw !== "object") continue;
      const item = raw as Record<string, unknown>;
      if (item.type !== "change") continue;
      const cur = (item.cursor && typeof item.cursor === "object")
        ? (item.cursor as Record<string, unknown>)
        : {};
      const pid = typeof cur.partition_id === "string" ? cur.partition_id : "";
      const epoch = typeof cur.epoch === "number" ? cur.epoch : 1;
      const pos = typeof cur.position === "number" ? cur.position : 0;
      if (pid.length > 0) {
        cursors.set(pid, { epoch, position: pos });
      }
      records.push({
        partitionId: pid,
        position: pos,
        key: Array.isArray(item.key) ? item.key : ["<unknown>"],
        payload: item.payload ?? null,
      });
    }

    const outcome = await this.inner.processBatch(records, handler);
    for (const poison of outcome.deadLettered) {
      await this.persistDeadLetter(poison, opts?.signal);
    }
    if (cursors.size > 0) {
      const curArr = Array.from(cursors.entries()).map(([pid, c]) => ({
        partition_id: pid,
        epoch: c.epoch,
        position: c.position,
      }));
      await this.client.checkpoint({
        keyspace: this.keyspace,
        consumer_group: this.consumerGroup,
        cursors: curArr,
        signal: opts?.signal,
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
