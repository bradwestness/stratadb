package stratadb

import "context"

// GetAsOf performs a point-in-time read at asOfMicros (UTC microseconds) via StrataData/Get.
func (c *Client) GetAsOf(
	ctx context.Context,
	key []any,
	asOfMicros int64,
	consistency, namespace, keyspace string,
) (CallResult, error) {
	payload := map[string]any{
		"keyspace":     c.ksRef(namespace, keyspace),
		"key":          key,
		"as_of_micros": asOfMicros,
	}
	if consistency != "" {
		payload["consistency"] = consistency
	}
	return c.postRPC(ctx, "/strata.v1.StrataData/Get", payload, false)
}

// History reads ordered committed historical versions and tombstones via StrataData/History.
func (c *Client) History(ctx context.Context, args map[string]any) (CallResult, error) {
	payload := make(map[string]any, len(args)+1)
	for k, v := range args {
		payload[k] = v
	}
	if _, ok := payload["keyspace"]; !ok {
		payload["keyspace"] = c.defaultKeyspace
	}
	return c.postRPC(ctx, "/strata.v1.StrataData/History", payload, false)
}

// Aggregate executes bounded server-side COUNT/SUM/MIN/MAX/AVG + GROUP BY pushdown.
func (c *Client) Aggregate(ctx context.Context, args map[string]any) (CallResult, error) {
	payload := make(map[string]any, len(args)+1)
	for k, v := range args {
		payload[k] = v
	}
	if _, ok := payload["keyspace"]; !ok {
		payload["keyspace"] = c.defaultKeyspace
	}
	return c.postRPC(ctx, "/strata.v1.StrataData/Aggregate", payload, false)
}

// WatchBatch collects a bounded batch of live-query ENTERED/UPDATED/LEFT transitions via StrataFeed/Watch.
func (c *Client) WatchBatch(ctx context.Context, args map[string]any) (CallResult, error) {
	payload := make(map[string]any, len(args)+1)
	for k, v := range args {
		payload[k] = v
	}
	if _, ok := payload["keyspace"]; !ok {
		payload["keyspace"] = c.defaultKeyspace
	}
	return c.postRPC(ctx, "/strata.v1.StrataFeed/Watch", payload, false)
}
