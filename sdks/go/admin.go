package stratadb

import "context"

func (c *Client) ksRef(namespace, keyspace string) map[string]string {
	if namespace == "" {
		namespace = c.defaultKeyspace["namespace"]
	}
	if keyspace == "" {
		keyspace = c.defaultKeyspace["keyspace"]
	}
	return map[string]string{"namespace": namespace, "keyspace": keyspace}
}

// CreateKeyspace creates a keyspace via StrataAdmin/CreateKeyspace.
func (c *Client) CreateKeyspace(ctx context.Context, spec map[string]any, ifNotExists bool) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataAdmin/CreateKeyspace", map[string]any{
		"spec":          spec,
		"if_not_exists": ifNotExists,
	}, false)
}

// ApplySchema declaratively applies a namespace schema via StrataAdmin/ApplySchema.
func (c *Client) ApplySchema(ctx context.Context, args map[string]any) (CallResult, error) {
	payload := make(map[string]any, len(args)+1)
	for k, v := range args {
		payload[k] = v
	}
	if _, ok := payload["namespace"]; !ok {
		payload["namespace"] = c.defaultKeyspace["namespace"]
	}
	return c.postRPC(ctx, "/strata.v1.StrataAdmin/ApplySchema", payload, false)
}

// ListKeyspaces lists keyspaces in a namespace via StrataAdmin/ListKeyspaces.
func (c *Client) ListKeyspaces(ctx context.Context, namespace string) (CallResult, error) {
	if namespace == "" {
		namespace = c.defaultKeyspace["namespace"]
	}
	return c.postRPC(ctx, "/strata.v1.StrataAdmin/ListKeyspaces", map[string]any{
		"namespace": namespace,
	}, false)
}

// DropKeyspace soft-drops a keyspace via StrataAdmin/DropKeyspace.
func (c *Client) DropKeyspace(ctx context.Context, namespace, keyspace string, gracePeriodSeconds *uint64) (CallResult, error) {
	payload := map[string]any{"keyspace": c.ksRef(namespace, keyspace)}
	if gracePeriodSeconds != nil {
		payload["grace_period_seconds"] = *gracePeriodSeconds
	}
	return c.postRPC(ctx, "/strata.v1.StrataAdmin/DropKeyspace", payload, false)
}

// UndropKeyspace restores a soft-dropped keyspace via StrataAdmin/UndropKeyspace.
func (c *Client) UndropKeyspace(ctx context.Context, namespace, keyspace string) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataAdmin/UndropKeyspace", map[string]any{
		"keyspace": c.ksRef(namespace, keyspace),
	}, false)
}

// ListConsumers lists registered change-feed consumers via StrataAdmin/ListConsumers.
func (c *Client) ListConsumers(ctx context.Context, namespace, keyspace string) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataAdmin/ListConsumers", map[string]any{
		"keyspace": c.ksRef(namespace, keyspace),
	}, false)
}

// DropConsumer removes a change-feed consumer group via StrataAdmin/DropConsumer.
func (c *Client) DropConsumer(ctx context.Context, consumerGroup string, force bool, namespace, keyspace string) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataAdmin/DropConsumer", map[string]any{
		"keyspace":       c.ksRef(namespace, keyspace),
		"consumer_group": consumerGroup,
		"force":          force,
	}, false)
}

// GetIndexAdvice fetches server-side index recommendations via StrataAdmin/GetIndexAdvice.
func (c *Client) GetIndexAdvice(ctx context.Context, namespace, keyspace string) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataAdmin/GetIndexAdvice", map[string]any{
		"keyspace": c.ksRef(namespace, keyspace),
	}, false)
}

// DeleteRange executes a bounded half-open range deletion via StrataData/DeleteRange.
func (c *Client) DeleteRange(ctx context.Context, args map[string]any) (CallResult, error) {
	return c.postRPCWithMode(ctx, "/strata.v1.StrataData/DeleteRange", c.withDefaults(args, false), true, false)
}

// SetUpgradeGate pauses or resumes automated background operations via StrataAdmin/SetUpgradeGate.
func (c *Client) SetUpgradeGate(ctx context.Context, paused bool, targetVersion, reason string) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataAdmin/SetUpgradeGate", map[string]any{
		"paused":         paused,
		"target_version": targetVersion,
		"reason":         reason,
	}, false)
}

// GetUpgradeGate fetches the current cluster upgrade gate state via StrataAdmin/GetUpgradeGate.
func (c *Client) GetUpgradeGate(ctx context.Context) (CallResult, error) {
	return c.postRPC(ctx, "/strata.v1.StrataAdmin/GetUpgradeGate", map[string]any{}, false)
}
