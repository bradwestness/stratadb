/** Scale-out ChangeFeedProcessor with single-record poison isolation and DLQ replay (`DL-01`..`DL-05`). */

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

export function deadLetterIdempotencyKey(
  consumerGroup: string,
  partitionId: string,
  position: number,
): string {
  return `dlq:${consumerGroup}:${partitionId}:${position}`;
}

export class ChangeFeedProcessor {
  private readonly consumerGroup: string;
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
    this.consumerGroup = opts.consumerGroup;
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
            this.consumerGroup,
            rec.partitionId,
            rec.position,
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
