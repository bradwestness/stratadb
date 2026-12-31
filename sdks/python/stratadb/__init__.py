"""StrataDB Python SDK."""

from .auth import AccessToken, TokenCache, TokenProvider, validate_bearer_token
from .client import MAX_CLIENT_DOC_BYTES, CallResult, StrataClient
from .competing import (
    CompetingBatchOutcome,
    CompetingFeedConsumer,
    ConsumePullResult,
    LeasedFeedRecord,
)
from .crypto import FieldEncryptor
from .errors import StrataError, map_http_status_to_error
from .keys import (
    MAX_ENCODED_KEY_BYTES,
    encode_key_tuple,
    exclusive_prefix_end,
    generate_uuidv7,
)
from .pattern import parse_key_pattern, translate_field_name
from .query import StrataQueryClient
from .processor import (
    BatchOutcome,
    ChangeFeedProcessor,
    FeedRecord,
    LiveChangeFeedProcessor,
    PoisonChange,
    deadletter_idempotency_key,
)
from .routing import (
    MAX_IMMEDIATE_REDIRECTS,
    SCHEMA_CACHE_TTL_SECONDS,
    QueryRecommendation,
    RoutingState,
    analyze_query,
    compute_backoff_seconds,
    normalize_key_components,
    validate_ttl_seconds,
)
from .typed import (
    DeleteResult,
    DocVersion,
    Keyspace,
    PatchOp,
    PatchResult,
    PutResult,
    QueryMetrics,
    ScanPage,
    StrataDocument,
)

__all__ = [
    "AccessToken",
    "BatchOutcome",
    "CallResult",
    "ChangeFeedProcessor",
    "CompetingBatchOutcome",
    "CompetingFeedConsumer",
    "ConsumePullResult",
    "DeleteResult",
    "DocVersion",
    "FeedRecord",
    "FieldEncryptor",
    "Keyspace",
    "LeasedFeedRecord",
    "LiveChangeFeedProcessor",
    "MAX_CLIENT_DOC_BYTES",
    "MAX_ENCODED_KEY_BYTES",
    "MAX_IMMEDIATE_REDIRECTS",
    "PatchOp",
    "PatchResult",
    "PoisonChange",
    "PutResult",
    "QueryMetrics",
    "QueryRecommendation",
    "RoutingState",
    "SCHEMA_CACHE_TTL_SECONDS",
    "ScanPage",
    "StrataClient",
    "StrataDocument",
    "StrataError",
    "StrataQueryClient",
    "TokenCache",
    "TokenProvider",
    "analyze_query",
    "compute_backoff_seconds",
    "deadletter_idempotency_key",
    "encode_key_tuple",
    "exclusive_prefix_end",
    "generate_uuidv7",
    "map_http_status_to_error",
    "normalize_key_components",
    "parse_key_pattern",
    "translate_field_name",
    "validate_bearer_token",
    "validate_ttl_seconds",
]
