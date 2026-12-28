export {
  type CallResult,
  type ClientConfig,
  type DocVersion,
  type KeyspaceRef,
  MAX_CLIENT_DOC_BYTES,
  StrataClient,
} from "./client.ts";
export { type EncryptedFieldEnvelope, FieldEncryptor } from "./crypto.ts";
export {
  mapHttpStatusToError,
  StrataError,
  type StrataErrorKind,
} from "./errors.ts";
export {
  bytesToHex,
  encodeKeyTuple,
  exclusivePrefixEnd,
  generateUuidV7,
  hexToBytes,
  type KeyElement,
  MAX_ENCODED_KEY_BYTES,
  parseUuidBytes,
} from "./keys.ts";
export {
  type FieldNamingPolicy,
  parseKeyPattern,
  type PatternElement,
  translateFieldName,
} from "./pattern.ts";
export {
  type BatchOutcome,
  ChangeFeedProcessor,
  deadLetterIdempotencyKey,
  type FeedRecord,
  type PoisonChange,
  type PoisonPolicy,
} from "./processor.ts";
