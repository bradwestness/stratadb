"""StrataDB Python SDK."""

from .auth import AccessToken, TokenCache, TokenProvider
from .client import MAX_CLIENT_DOC_BYTES, CallResult, StrataClient
from .crypto import FieldEncryptor
from .errors import StrataError, map_http_status_to_error
from .keys import (
    MAX_ENCODED_KEY_BYTES,
    encode_key_tuple,
    exclusive_prefix_end,
    generate_uuidv7,
)
from .pattern import parse_key_pattern, translate_field_name
from .processor import (
    BatchOutcome,
    ChangeFeedProcessor,
    FeedRecord,
    PoisonChange,
    deadletter_idempotency_key,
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
    "DeleteResult",
    "DocVersion",
    "FeedRecord",
    "FieldEncryptor",
    "Keyspace",
    "MAX_CLIENT_DOC_BYTES",
    "MAX_ENCODED_KEY_BYTES",
    "PatchOp",
    "PatchResult",
    "PoisonChange",
    "PutResult",
    "QueryMetrics",
    "ScanPage",
    "StrataClient",
    "StrataDocument",
    "StrataError",
    "TokenCache",
    "TokenProvider",
    "deadletter_idempotency_key",
    "encode_key_tuple",
    "exclusive_prefix_end",
    "generate_uuidv7",
    "map_http_status_to_error",
    "parse_key_pattern",
    "translate_field_name",
]
