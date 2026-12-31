/** Typed document models, option interfaces, PatchOp builders, and key normalizers. */

import type { DocVersion, WriteDurability } from "./client.ts";
import { StrataError } from "./errors.ts";
import type { QueryRecommendation } from "./routing.ts";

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
  readonly durability?: WriteDurability;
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
  readonly durability?: WriteDurability;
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
  readonly durability?: WriteDurability;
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
  readonly pageToken?: string;
  readonly consistency?: "owner" | "linearizable" | "eventual";
  readonly includeMetrics?: boolean;
  readonly indexHint?: string;
  readonly reverse?: boolean;
  readonly signal?: AbortSignal;
}

export interface IndexScanOptions {
  readonly limit?: number;
  readonly allowPartial?: boolean;
  readonly verifySourceVersion?: boolean;
  readonly filterCel?: string;
  readonly consistency?: "owner" | "linearizable" | "eventual";
  readonly signal?: AbortSignal;
}

export interface BatchWriteOp {
  readonly op: "put" | "patch" | "delete";
  readonly key: readonly unknown[];
  readonly json?: unknown;
  readonly ops?: readonly PatchOpObject[];
  readonly ifVersion?: DocVersion;
  readonly ifNotExists?: boolean;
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
  readonly nextPageToken?: string;
  readonly recommendations: readonly QueryRecommendation[];
}

/** Normalizes tuple key components (converting `Date` to `$ts` UTC micros and rejecting `NaN`). */
export function normalizeKeyComponents(
  key: readonly unknown[],
): readonly unknown[] {
  return key.map((part) => {
    if (part instanceof Date) {
      const ms = part.getTime();
      if (!Number.isFinite(ms)) {
        throw new StrataError("InvalidArgument", "invalid Date in tuple key");
      }
      return { $ts: ms * 1000 };
    }
    if (typeof part === "number" && Number.isNaN(part)) {
      throw new StrataError("InvalidArgument", "NaN is rejected in tuple keys");
    }
    return part;
  });
}
