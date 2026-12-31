/** Order-preserving binary key tuple encoder (`specs/formats.md` §2.2, `KY-01`..`KY-06`). */

import { StrataError } from "./errors.ts";

export const TAG_NULL = 0x00;
export const TAG_BYTES = 0x01;
export const TAG_STRING = 0x02;
export const TAG_INT_ZERO = 0x14;
export const TAG_UINT64 = 0x1d;
export const TAG_FLOAT64 = 0x21;
export const TAG_FALSE = 0x26;
export const TAG_TRUE = 0x27;
export const TAG_UUID = 0x30;
export const MAX_ENCODED_KEY_BYTES = 1024;

const MAX_I64 = (1n << 63n) - 1n;
const MIN_I64 = -(1n << 63n);
const MAX_U64 = (1n << 64n) - 1n;
const UTF8 = new TextEncoder();

export type KeyElement =
  | { type: "null" }
  | { type: "bytes"; value: Uint8Array }
  | { type: "string"; value: string }
  | { type: "int64"; value: bigint | number }
  | { type: "timestamp"; value: bigint | number }
  | { type: "uint64"; value: bigint | number }
  | { type: "float64"; value: number }
  | { type: "bool"; value: boolean }
  | { type: "uuid"; value: string };

export function encodeKeyTuple(elements: readonly KeyElement[]): Uint8Array {
  const out: number[] = [];
  for (const elem of elements) {
    encodeElement(out, elem);
    if (out.length > MAX_ENCODED_KEY_BYTES) {
      throw new StrataError(
        "LimitExceeded",
        `encoded key length ${out.length} exceeds ${MAX_ENCODED_KEY_BYTES}`,
      );
    }
  }
  return new Uint8Array(out);
}

export function exclusivePrefixEnd(prefix: readonly KeyElement[]): Uint8Array {
  const encoded = encodeKeyTuple(prefix);
  const out = new Uint8Array(encoded.length + 1);
  out.set(encoded);
  out[encoded.length] = 0xff;
  return out;
}

function encodeElement(out: number[], elem: KeyElement): void {
  switch (elem.type) {
    case "null":
      out.push(TAG_NULL);
      return;
    case "bytes":
      encodeEscaped(out, TAG_BYTES, elem.value);
      return;
    case "string":
      encodeEscaped(out, TAG_STRING, UTF8.encode(elem.value));
      return;
    case "int64":
    case "timestamp":
      encodeFdbInt64(out, BigInt(elem.value));
      return;
    case "uint64": {
      const v = BigInt(elem.value);
      if (v < 0n || v > MAX_U64) {
        throw new StrataError("InvalidArgument", `uint64 out of range: ${v}`);
      }
      if (v <= MAX_I64) {
        encodeFdbInt64(out, v);
      } else {
        out.push(TAG_UINT64);
        pushBigEndianU64(out, v);
      }
      return;
    }
    case "float64":
      encodeOrderedFloat64(out, elem.value);
      return;
    case "bool":
      out.push(elem.value ? TAG_TRUE : TAG_FALSE);
      return;
    case "uuid": {
      const bytes = parseUuidBytes(elem.value);
      out.push(TAG_UUID, ...bytes);
      return;
    }
  }
}

function encodeEscaped(out: number[], tag: number, raw: Uint8Array): void {
  out.push(tag);
  for (const b of raw) {
    if (b === 0x00) {
      out.push(0x00, 0xff);
    } else {
      out.push(b);
    }
  }
  out.push(0x00);
}

function encodeFdbInt64(out: number[], v: bigint): void {
  if (v < MIN_I64 || v > MAX_I64) {
    throw new StrataError("InvalidArgument", `int64 out of range: ${v}`);
  }
  if (v === 0n) {
    out.push(TAG_INT_ZERO);
    return;
  }
  const mag = v > 0n ? v : -v;
  const be = u64ToBeBytes(mag);
  let start = 0;
  while (start < 7 && be[start] === 0) {
    start++;
  }
  const byteLen = 8 - start;
  if (v > 0n) {
    out.push(TAG_INT_ZERO + byteLen);
    for (let i = start; i < 8; i++) {
      out.push(be[i]);
    }
  } else {
    out.push(TAG_INT_ZERO - byteLen);
    for (let i = start; i < 8; i++) {
      out.push((~be[i]) & 0xff);
    }
  }
}

function encodeOrderedFloat64(out: number[], v: number): void {
  if (Number.isNaN(v)) {
    throw new StrataError(
      "InvalidArgument",
      "NaN is not allowed in key tuples",
    );
  }
  const normalized = v === 0 ? 0.0 : v;
  const buf = new ArrayBuffer(8);
  const view = new DataView(buf);
  view.setFloat64(0, normalized, false);
  const bits = view.getBigUint64(0, false);
  const signBit = 1n << 63n;
  const ordered = (bits & signBit) !== 0n ? (~bits) & MAX_U64 : bits ^ signBit;
  out.push(TAG_FLOAT64);
  pushBigEndianU64(out, ordered);
}

function u64ToBeBytes(v: bigint): Uint8Array {
  const bytes = new Uint8Array(8);
  let cur = v;
  for (let i = 7; i >= 0; i--) {
    bytes[i] = Number(cur & 0xffn);
    cur >>= 8n;
  }
  return bytes;
}

function pushBigEndianU64(out: number[], v: bigint): void {
  const bytes = u64ToBeBytes(v);
  for (const b of bytes) {
    out.push(b);
  }
}

export function parseUuidBytes(uuid: string): Uint8Array {
  const clean = uuid.replaceAll("-", "");
  if (clean.length !== 32 || !/^[0-9a-fA-F]{32}$/.test(clean)) {
    throw new StrataError("InvalidArgument", `invalid UUID: ${uuid}`);
  }
  return hexToBytes(clean);
}

export function bytesToHex(bytes: Uint8Array): string {
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

export function hexToBytes(hex: string): Uint8Array {
  if (typeof hex !== "string" || hex.length % 2 !== 0) {
    throw new StrataError("InvalidArgument", "odd hex string length");
  }
  if (!/^[0-9a-fA-F]*$/.test(hex)) {
    throw new StrataError("InvalidArgument", "invalid hex digit");
  }
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

/** Generates a chronological RFC 9562 UUIDv7 string for automatic write idempotency (`I6`). */
export function generateUuidV7(nowMs: number = Date.now()): string {
  const bytes = new Uint8Array(16);
  crypto.getRandomValues(bytes);
  const ts = BigInt(Math.max(0, Math.floor(nowMs)));
  for (let i = 0; i < 6; i++) {
    bytes[5 - i] = Number((ts >> BigInt(i * 8)) & 0xffn);
  }
  bytes[6] = 0x70 | (bytes[6] & 0x0f);
  bytes[8] = 0x80 | (bytes[8] & 0x3f);
  const h = bytesToHex(bytes);
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${
    h.slice(16, 20)
  }-${h.slice(20)}`;
}
