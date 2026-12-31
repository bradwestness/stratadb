package stratadb

import (
	"context"
	"math"
	"sort"
	"sync"
)

// ConsumeMode selects ordering vs parallelism for CompetingFeedConsumer.
type ConsumeMode string

const (
	ConsumeModeKeySticky ConsumeMode = "KEY_STICKY"
	ConsumeModeUnordered ConsumeMode = "UNORDERED"
	maxConsumePullLimit  int         = 1024
)

// LeasedFeedRecord represents one leased change-feed event from StrataFeed/ConsumePull.
type LeasedFeedRecord struct {
	PartitionID      string
	DeliveryID       uint64
	OpIndex          uint32
	Attempt          uint32
	LeaseExpiresAtMs uint64
	Change           map[string]any
}

// ConsumePullResult contains the records and lag telemetry returned by PullPartition.
type ConsumePullResult struct {
	Records        []LeasedFeedRecord
	AckedFloor     uint64
	LagEntries     uint64
	InFlight       uint64
	SealedChildren []string
}

// CompetingBatchOutcome summarizes one PollAndProcess execution.
type CompetingBatchOutcome struct {
	Processed int
	Nacked    int
}

// CompetingConsumerConfig configures a CompetingFeedConsumer.
type CompetingConsumerConfig struct {
	Namespace           string
	Keyspace            string
	ConsumerGroup       string
	WorkerID            string
	Mode                ConsumeMode
	MaxRecords          int
	VisibilityTimeoutMs uint32
	MaxDeliveryAttempts uint32
}

// CompetingFeedConsumer enables brokerless KEDA worker scaling (`N >> partitions`).
type CompetingFeedConsumer struct {
	client    *Client
	cfg       CompetingConsumerConfig
	mu        sync.Mutex
	active    map[string]struct{}
	drainable map[string]struct{}
	sealed    map[string]struct{}
}

func clampPullLimit(limit int) int {
	if limit < 1 {
		return 1
	}
	if limit > maxConsumePullLimit {
		return maxConsumePullLimit
	}
	return limit
}

func clampUint32(v uint64) uint32 {
	if v > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(v)
}

// NewCompetingFeedConsumer creates a brokerless competing consumer bound to client.
func NewCompetingFeedConsumer(client *Client, cfg CompetingConsumerConfig) *CompetingFeedConsumer {
	if cfg.Mode == "" {
		cfg.Mode = ConsumeModeKeySticky
	}
	if cfg.MaxRecords <= 0 {
		cfg.MaxRecords = 32
	}
	cfg.MaxRecords = clampPullLimit(cfg.MaxRecords)
	if cfg.VisibilityTimeoutMs == 0 {
		cfg.VisibilityTimeoutMs = 30_000
	}
	if cfg.MaxDeliveryAttempts == 0 {
		cfg.MaxDeliveryAttempts = 5
	}
	return &CompetingFeedConsumer{
		client:    client,
		cfg:       cfg,
		active:    make(map[string]struct{}),
		drainable: make(map[string]struct{}),
		sealed:    make(map[string]struct{}),
	}
}

// DiscoverPartitions fetches current routing, updates client routing cache, and adds unsealed partitions.
func (c *CompetingFeedConsumer) DiscoverPartitions(ctx context.Context) ([]string, error) {
	ksRef := c.client.ksRef(c.cfg.Namespace, c.cfg.Keyspace)
	res, err := c.client.postRPC(ctx, "/strata.v1.StrataAdmin/GetRouting", map[string]any{
		"keyspace": ksRef,
	}, false)
	if err != nil {
		return nil, err
	}
	c.client.routing.updateRoutes(ksRef["namespace"]+"/"+ksRef["keyspace"], res.Value)
	c.mu.Lock()
	if parts, ok := res.Value["partitions"].([]any); ok {
		for _, item := range parts {
			if m, ok := item.(map[string]any); ok {
				if pid, ok := m["partition_id"].(string); ok && pid != "" {
					if _, done := c.sealed[pid]; !done {
						c.active[pid] = struct{}{}
					}
				}
			}
		}
	}
	c.mu.Unlock()
	return c.sortedActive(), nil
}

// PullPartition pulls leased records from one partition and follows split lineage if sealed.
func (c *CompetingFeedConsumer) PullPartition(
	ctx context.Context,
	partitionID string,
	maxRecords int,
) (ConsumePullResult, error) {
	if maxRecords <= 0 {
		maxRecords = c.cfg.MaxRecords
	}
	maxRecords = clampPullLimit(maxRecords)
	res, err := c.client.postRPC(ctx, "/strata.v1.StrataFeed/ConsumePull", map[string]any{
		"keyspace":              c.client.ksRef(c.cfg.Namespace, c.cfg.Keyspace),
		"consumer_group":        c.cfg.ConsumerGroup,
		"partition_id":          partitionID,
		"worker_id":             c.cfg.WorkerID,
		"mode":                  string(c.cfg.Mode),
		"max_records":           maxRecords,
		"visibility_timeout_ms": c.cfg.VisibilityTimeoutMs,
		"max_delivery_attempts": c.cfg.MaxDeliveryAttempts,
	}, false)
	if err != nil {
		return ConsumePullResult{}, err
	}
	out := ConsumePullResult{
		AckedFloor: toUint64(res.Value["acked_floor"]),
		LagEntries: toUint64(res.Value["lag_entries"]),
		InFlight:   toUint64(res.Value["in_flight"]),
	}
	if rawList, ok := res.Value["records"].([]any); ok {
		for _, item := range rawList {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			ch, _ := m["change"].(map[string]any)
			attempt := clampUint32(toUint64(m["attempt"]))
			if attempt == 0 {
				attempt = 1
			}
			out.Records = append(out.Records, LeasedFeedRecord{
				PartitionID:      partitionID,
				DeliveryID:       toUint64(m["delivery_id"]),
				OpIndex:          clampUint32(toUint64(m["op_index"])),
				Attempt:          attempt,
				LeaseExpiresAtMs: toUint64(m["lease_expires_at_ms"]),
				Change:           ch,
			})
		}
	}
	c.mu.Lock()
	if _, done := c.sealed[partitionID]; !done {
		c.active[partitionID] = struct{}{}
	}
	if len(out.Records) > 0 {
		c.drainable[partitionID] = struct{}{}
	}
	if sealed, ok := res.Value["sealed"].(map[string]any); ok {
		c.sealed[partitionID] = struct{}{}
		delete(c.active, partitionID)
		if children, ok := sealed["child_partition_ids"].([]any); ok {
			for _, ch := range children {
				if cid, ok := ch.(string); ok && cid != "" {
					out.SealedChildren = append(out.SealedChildren, cid)
					if _, done := c.sealed[cid]; !done {
						c.active[cid] = struct{}{}
					}
				}
			}
		}
	}
	c.mu.Unlock()
	return out, nil
}

// Pull fetches records across all discovered partitions.
func (c *CompetingFeedConsumer) Pull(ctx context.Context, maxRecords int) ([]LeasedFeedRecord, error) {
	if len(c.sortedActive()) == 0 {
		if _, err := c.DiscoverPartitions(ctx); err != nil {
			return nil, err
		}
	}
	if maxRecords <= 0 {
		maxRecords = c.cfg.MaxRecords
	}
	remaining := clampPullLimit(maxRecords)
	var all []LeasedFeedRecord
	for _, pid := range c.sortedActive() {
		if remaining <= 0 {
			break
		}
		res, err := c.PullPartition(ctx, pid, remaining)
		if err != nil {
			if len(all) > 0 {
				return all, nil
			}
			return nil, err
		}
		all = append(all, res.Records...)
		remaining -= len(res.Records)
	}
	return all, nil
}

// Ack acknowledges processed deliveries on partitionID.
func (c *CompetingFeedConsumer) Ack(ctx context.Context, partitionID string, deliveryIDs []uint64) (uint64, error) {
	if len(deliveryIDs) == 0 {
		return 0, nil
	}
	res, err := c.client.postRPC(ctx, "/strata.v1.StrataFeed/ConsumeAck", map[string]any{
		"keyspace":       c.client.ksRef(c.cfg.Namespace, c.cfg.Keyspace),
		"consumer_group": c.cfg.ConsumerGroup,
		"partition_id":   partitionID,
		"worker_id":      c.cfg.WorkerID,
		"delivery_ids":   deliveryIDs,
	}, false)
	if err != nil {
		return 0, err
	}
	return toUint64(res.Value["acked_count"]), nil
}

// Nack negatively acknowledges a delivery on partitionID.
func (c *CompetingFeedConsumer) Nack(
	ctx context.Context,
	partitionID string,
	deliveryID uint64,
	reason string,
	terminal bool,
) (string, error) {
	res, err := c.client.postRPC(ctx, "/strata.v1.StrataFeed/ConsumeNack", map[string]any{
		"keyspace":       c.client.ksRef(c.cfg.Namespace, c.cfg.Keyspace),
		"consumer_group": c.cfg.ConsumerGroup,
		"partition_id":   partitionID,
		"worker_id":      c.cfg.WorkerID,
		"delivery_id":    deliveryID,
		"reason":         reason,
		"terminal":       terminal,
	}, false)
	if err != nil {
		return "", err
	}
	if s, ok := res.Value["outcome"].(string); ok {
		return s, nil
	}
	return "stale", nil
}

// ExtendLease extends visibility timeouts for active deliveries on partitionID.
func (c *CompetingFeedConsumer) ExtendLease(ctx context.Context, partitionID string, deliveryIDs []uint64) (uint64, error) {
	if len(deliveryIDs) == 0 {
		return 0, nil
	}
	res, err := c.client.postRPC(ctx, "/strata.v1.StrataFeed/ConsumeExtendLease", map[string]any{
		"keyspace":       c.client.ksRef(c.cfg.Namespace, c.cfg.Keyspace),
		"consumer_group": c.cfg.ConsumerGroup,
		"partition_id":   partitionID,
		"worker_id":      c.cfg.WorkerID,
		"delivery_ids":   deliveryIDs,
	}, false)
	if err != nil {
		return 0, err
	}
	return toUint64(res.Value["extended_count"]), nil
}

// Drain releases all in-flight leases held by this worker across all active & drainable partitions.
func (c *CompetingFeedConsumer) Drain(ctx context.Context, graceful bool) (uint64, error) {
	var total uint64
	for _, pid := range c.sortedDrainTargets() {
		res, err := c.client.postRPC(ctx, "/strata.v1.StrataFeed/ConsumeRelease", map[string]any{
			"keyspace":       c.client.ksRef(c.cfg.Namespace, c.cfg.Keyspace),
			"consumer_group": c.cfg.ConsumerGroup,
			"partition_id":   pid,
			"worker_id":      c.cfg.WorkerID,
			"graceful":       graceful,
		}, false)
		if err != nil {
			return total, err
		}
		total += toUint64(res.Value["released_count"])
		c.mu.Lock()
		delete(c.drainable, pid)
		c.mu.Unlock()
	}
	return total, nil
}

// PollAndProcess pulls records, runs handler per record, and flushes all Acks/Nacks.
func (c *CompetingFeedConsumer) PollAndProcess(
	ctx context.Context,
	maxRecords int,
	handler func(LeasedFeedRecord) error,
) (CompetingBatchOutcome, error) {
	records, err := c.Pull(ctx, maxRecords)
	if err != nil {
		return CompetingBatchOutcome{}, err
	}
	var outcome CompetingBatchOutcome
	var firstErr error
	acks := make(map[string][]uint64)
	for _, rec := range records {
		if err := handler(rec); err != nil {
			if _, nerr := c.Nack(ctx, rec.PartitionID, rec.DeliveryID, err.Error(), false); nerr != nil && firstErr == nil {
				firstErr = nerr
			}
			outcome.Nacked++
		} else {
			acks[rec.PartitionID] = append(acks[rec.PartitionID], rec.DeliveryID)
			outcome.Processed++
		}
	}
	for pid, ids := range acks {
		if _, err := c.Ack(ctx, pid, ids); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return outcome, firstErr
}

func (c *CompetingFeedConsumer) sortedActive() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.active))
	for pid := range c.active {
		out = append(out, pid)
	}
	sort.Strings(out)
	return out
}

func (c *CompetingFeedConsumer) sortedDrainTargets() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := make(map[string]struct{}, len(c.active)+len(c.drainable))
	for pid := range c.active {
		seen[pid] = struct{}{}
	}
	for pid := range c.drainable {
		seen[pid] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for pid := range seen {
		out = append(out, pid)
	}
	sort.Strings(out)
	return out
}
