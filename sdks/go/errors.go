package stratadb

import (
	"fmt"
	"strconv"
)

// StrataError is the canonical language-neutral SDK error type (`specs/client-behavior.md` §7).
type StrataError struct {
	Kind           string
	Reason         string
	Message        string
	OutcomeUnknown bool
	Attempts       int
	RetryAfterMs   int
}

func (e *StrataError) Error() string {
	return fmt.Sprintf("%s (%s): %s", e.Kind, e.Reason, e.Message)
}

// MapHTTPStatusToError maps a Connect/HTTP-JSON error response to a canonical StrataError.
func MapHTTPStatusToError(status int, body map[string]any, attempts int) *StrataError {
	reason, _ := body["reason"].(string)
	message, _ := body["message"].(string)
	if message == "" {
		message = fmt.Sprintf("HTTP %d", status)
	}
	retryAfterMs := 0
	if meta, ok := body["metadata"].(map[string]any); ok {
		switch raw := meta["retry_after_ms"].(type) {
		case string:
			if parsed, err := strconv.Atoi(raw); err == nil {
				retryAfterMs = parsed
			}
		case float64:
			retryAfterMs = int(raw)
		}
	}

	kind := "Internal"
	switch {
	case status == 409 && reason == "IDEMPOTENCY_CONFLICT":
		kind = "IdempotencyConflict"
	case status == 409:
		kind = "VersionConflict"
	case status == 412 && reason == "CONDITION_FAILED":
		kind = "ConditionFailed"
	case status == 412:
		kind = "PatchFailed"
	case status == 404 && reason == "KEYSPACE_NOT_FOUND":
		kind = "KeyspaceNotFound"
	case status == 404:
		kind = "NotFound"
	case status == 400:
		kind = "InvalidArgument"
	case status == 401:
		kind = "Unauthenticated"
	case status == 403:
		kind = "PermissionDenied"
	case status == 429:
		kind = "RateLimited"
	case status == 503:
		kind = "Unavailable"
	}

	return &StrataError{
		Kind:         kind,
		Reason:       reason,
		Message:      message,
		Attempts:     attempts,
		RetryAfterMs: retryAfterMs,
	}
}
