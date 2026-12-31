export { StrataAdminClient } from "./admin.ts";
export {
  type CompetingBatchOutcome,
  type CompetingConsumerOptions,
  CompetingFeedConsumer,
  type ConsumeMode,
  type ConsumePullResult,
  type LeasedFeedRecord,
} from "./competing.ts";
export { type AggregateSpec, StrataQueryClient } from "./query.ts";
export {
  type AccessToken,
  TokenCache,
  type TokenProvider,
  type TokenResult,
  validateBearerToken,
} from "./auth.ts";
export {
  type CallResult,
  type ClientConfig,
  type DocVersion,
  type KeyspaceRef,
  MAX_CLIENT_DOC_BYTES,
  StrataClient,
  type WriteDurability,
} from "./client.ts";
export { type EncryptedFieldEnvelope, FieldEncryptor } from "./crypto.ts";
export {
  mapHttpStatusToError,
  StrataError,
  type StrataErrorKind,
  type StrataErrorOptions,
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
  LiveChangeFeedProcessor,
  type PoisonChange,
  type PoisonPolicy,
} from "./processor.ts";
export {
  analyzeQuery,
  computeBackoffMs,
  isHttpEndpoint,
  MAX_IMMEDIATE_REDIRECTS,
  normalizeEndpointUrl,
  type QueryMetricsSummary,
  type QueryRecommendation,
  RoutingState,
  SCHEMA_CACHE_TTL_MS,
  validateTtlSeconds,
} from "./routing.ts";
export { RpcTransport, type TransportConfig } from "./transport.ts";
export {
  type BatchWriteOp,
  type DeleteOptions,
  type DeleteResult,
  type DocumentCodec,
  type IndexScanOptions,
  Keyspace,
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
} from "./typed.ts";
