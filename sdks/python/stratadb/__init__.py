"""StrataDB Python SDK."""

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

__all__ = [
    "BatchOutcome",
    "CallResult",
    "ChangeFeedProcessor",
    "FeedRecord",
    "FieldEncryptor",
    "MAX_CLIENT_DOC_BYTES",
    "MAX_ENCODED_KEY_BYTES",
    "PoisonChange",
    "StrataClient",
    "StrataError",
    "deadletter_idempotency_key",
    "encode_key_tuple",
    "exclusive_prefix_end",
    "generate_uuidv7",
    "map_http_status_to_error",
    "parse_key_pattern",
    "translate_field_name",
]
