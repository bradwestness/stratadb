package stratadb

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// StrataError is the canonical language-neutral SDK error type (`specs/client-behavior.md` §7).
type StrataError struct {
	Kind             string
	Reason           string
	Message          string
	OutcomeUnknown   bool
	Attempts         int
	RetryAfterMs     int
	RedirectEndpoint string
	RoutingVersion   uint64
	Namespace        string
	RequiredLevel    string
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
	retryAfterMs := parseRetryAfterMs(body["retry_after_ms"])
	meta, _ := body["metadata"].(map[string]any)
	if retryAfterMs == 0 && meta != nil {
		retryAfterMs = parseRetryAfterMs(meta["retry_after_ms"])
	}

	var redirectEndpoint string
	var routingVersion uint64
	var redirectObj map[string]any
	if m, ok := body["moved"].(map[string]any); ok {
		redirectObj = m
	} else if m, ok := body["not_owner"].(map[string]any); ok {
		redirectObj = m
	}
	if redirectObj != nil {
		redirectEndpoint, _ = redirectObj["owner_addr"].(string)
		if rv, ok := toUint64OK(redirectObj["routing_version"]); ok {
			routingVersion = rv
		}
	}
	if redirectEndpoint == "" && meta != nil {
		redirectEndpoint, _ = meta["owner_addr"].(string)
	}
	ns, _ := meta["namespace"].(string)
	reqLevel, _ := meta["required_level"].(string)

	kind := "Internal"
	switch {
	case status == 410 || reason == "POSITION_EXPIRED":
		kind = "PositionExpired"
	case reason == "MOVED" || body["moved"] != nil:
		kind = "Moved"
	case reason == "NOT_OWNER" || body["not_owner"] != nil:
		kind = "NotOwner"
	case status == 409 && reason == "IDEMPOTENCY_CONFLICT":
		kind = "IdempotencyConflict"
	case (status == 409 || status == 412) && reason == "CONDITION_FAILED":
		kind = "ConditionFailed"
	case status == 409:
		kind = "VersionConflict"
	case status == 412:
		kind = "PatchFailed"
	case status == 404 && reason == "KEYSPACE_DROPPED":
		kind = "KeyspaceDropped"
	case status == 404 && reason == "KEYSPACE_NOT_FOUND":
		kind = "KeyspaceNotFound"
	case status == 404:
		kind = "NotFound"
	case status == 400 && reason == "LIMIT_EXCEEDED":
		kind = "LimitExceeded"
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
		Kind:             kind,
		Reason:           reason,
		Message:          message,
		Attempts:         attempts,
		RetryAfterMs:     retryAfterMs,
		RedirectEndpoint: redirectEndpoint,
		RoutingVersion:   routingVersion,
		Namespace:        ns,
		RequiredLevel:    reqLevel,
	}
}

func parseRetryAfterMs(raw any) int {
	switch v := raw.(type) {
	case json.Number:
		if parsed, err := strconv.Atoi(v.String()); err == nil && parsed > 0 {
			return parsed
		}
	case string:
		if parsed, err := strconv.Atoi(v); err == nil && parsed > 0 {
			return parsed
		}
	case float64:
		if v > 0 {
			return int(v)
		}
	case int:
		if v > 0 {
			return v
		}
	}
	return 0
}

func isArchivedDurability(raw any) bool {
	if n, ok := toUint64OK(raw); ok {
		return n == 2
	}
	if s, ok := raw.(string); ok {
		lower := strings.ToLower(strings.TrimSpace(s))
		return lower == "archived" || lower == "durability_archived"
	}
	return false
}

func verifyAchievedDurability(requested any, parsed map[string]any, attempts int) error {
	if !isArchivedDurability(requested) {
		return nil
	}
	if !isArchivedDurability(parsed["achieved_durability"]) {
		return &StrataError{
			Kind:           "Unavailable",
			Reason:         "ARCHIVE_DURABILITY_UNCONFIRMED",
			Message:        "server did not confirm requested ARCHIVED durability",
			OutcomeUnknown: true,
			Attempts:       attempts,
		}
	}
	return nil
}

func toUint64(raw any) uint64 {
	v, _ := toUint64OK(raw)
	return v
}

func toUint64OK(raw any) (uint64, bool) {
	switch v := raw.(type) {
	case json.Number:
		if n, err := strconv.ParseUint(v.String(), 10, 64); err == nil {
			return n, true
		}
		if f, err := v.Float64(); err == nil && f >= 0 {
			return uint64(f), true
		}
	case float64:
		if v >= 0 {
			return uint64(v), true
		}
	case int64:
		if v >= 0 {
			return uint64(v), true
		}
	case int32:
		if v >= 0 {
			return uint64(v), true
		}
	case int16:
		if v >= 0 {
			return uint64(v), true
		}
	case int8:
		if v >= 0 {
			return uint64(v), true
		}
	case int:
		if v >= 0 {
			return uint64(v), true
		}
	case uint64:
		return v, true
	case uint32:
		return uint64(v), true
	case uint16:
		return uint64(v), true
	case uint8:
		return uint64(v), true
	}
	return 0, false
}

func toInt64OK(raw any) (int64, bool) {
	switch v := raw.(type) {
	case json.Number:
		if n, err := strconv.ParseInt(v.String(), 10, 64); err == nil {
			return n, true
		}
		if f, err := v.Float64(); err == nil {
			return int64(f), true
		}
	case float64:
		return int64(v), true
	case int64:
		return v, true
	case int32:
		return int64(v), true
	case int16:
		return int64(v), true
	case int8:
		return int64(v), true
	case int:
		return int64(v), true
	case uint64:
		return int64(v), true
	case uint32:
		return int64(v), true
	case uint16:
		return int64(v), true
	case uint8:
		return int64(v), true
	}
	return 0, false
}
