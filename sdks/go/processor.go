package stratadb

import (
	"context"
	"errors"
	"fmt"
)

// FeedRecord represents one change-feed event processed by ChangeFeedProcessor.
type FeedRecord struct {
	PartitionID string
	Position    uint64
	Key         []any
	Payload     any
}

// PoisonChange records a record that exhausted retries or failed deserialization.
type PoisonChange struct {
	Record         FeedRecord
	Reason         string
	Attempts       int
	IdempotencyKey string
}

// BatchOutcome summarizes one ChangeFeedProcessor.ProcessBatch call.
type BatchOutcome struct {
	Processed    int
	DeadLettered []PoisonChange
}

// CanonicalDeadLetterKey returns the canonical spec DLQ key (`dl:{partitionId}:{position}:{opIndex}`).
func CanonicalDeadLetterKey(partitionID string, position uint64, opIndex int) string {
	return fmt.Sprintf("dl:%s:%d:%d", partitionID, position, opIndex)
}

// DeadLetterIdempotencyKey builds the deterministic canonical idempotency key for DLQ writes.
func DeadLetterIdempotencyKey(_ string, partitionID string, position uint64) string {
	return CanonicalDeadLetterKey(partitionID, position, 0)
}

// ChangeFeedProcessor provides single-record poison isolation and DLQ replay (`DL-01`..`DL-05`).
type ChangeFeedProcessor struct {
	consumerGroup string
	policy        string
	maxAttempts   int
	onPoison      func(PoisonChange)
	deadLetters   []PoisonChange
}

// NewChangeFeedProcessor constructs a processor with the given policy ("DeadLetter", "Handler", "Stop").
func NewChangeFeedProcessor(
	consumerGroup string,
	policy string,
	maxAttempts int,
	onPoison func(PoisonChange),
) *ChangeFeedProcessor {
	if policy == "" {
		policy = "DeadLetter"
	}
	if maxAttempts < 1 {
		maxAttempts = 5
	}
	return &ChangeFeedProcessor{
		consumerGroup: consumerGroup,
		policy:        policy,
		maxAttempts:   maxAttempts,
		onPoison:      onPoison,
	}
}

// ProcessBatch processes records with single-record isolation and configurable poison handling.
func (p *ChangeFeedProcessor) ProcessBatch(
	records []FeedRecord,
	handler func(FeedRecord) error,
) (BatchOutcome, error) {
	var outcome BatchOutcome
	for _, rec := range records {
		var lastErr error
		attempts := 0
		succeeded := false
		for attempt := 1; attempt <= p.maxAttempts; attempt++ {
			attempts = attempt
			if err := handler(rec); err == nil {
				succeeded = true
				outcome.Processed++
				break
			} else {
				lastErr = err
				var se *StrataError
				if errors.As(err, &se) && se.Kind == "Deserialization" {
					break
				}
			}
		}
		if !succeeded {
			poison := PoisonChange{
				Record:         rec,
				Reason:         lastErr.Error(),
				Attempts:       attempts,
				IdempotencyKey: CanonicalDeadLetterKey(rec.PartitionID, rec.Position, 0),
			}
			if p.policy == "Stop" {
				return outcome, &StrataError{
					Kind:     "PoisonStop",
					Reason:   "POISON_STOP",
					Message:  poison.Reason,
					Attempts: poison.Attempts,
				}
			}
			if p.policy == "Handler" && p.onPoison != nil {
				p.onPoison(poison)
			} else {
				p.deadLetters = append(p.deadLetters, poison)
				outcome.DeadLettered = append(outcome.DeadLettered, poison)
			}
		}
	}
	return outcome, nil
}

// ReplayDeadLetters re-invokes `handler` on pending dead letters, removing those that succeed.
func (p *ChangeFeedProcessor) ReplayDeadLetters(handler func(FeedRecord) error) int {
	remaining := make([]PoisonChange, 0, len(p.deadLetters))
	replayed := 0
	for _, item := range p.deadLetters {
		if err := handler(item.Record); err == nil {
			replayed++
		} else {
			remaining = append(remaining, item)
		}
	}
	p.deadLetters = remaining
	return replayed
}

// PendingDeadLetters returns a copy of currently dead-lettered records.
func (p *ChangeFeedProcessor) PendingDeadLetters() []PoisonChange {
	out := make([]PoisonChange, len(p.deadLetters))
	copy(out, p.deadLetters)
	return out
}

// LiveChangeFeedProcessor wires EnsureConsumer, Subscribe, DLQ persistence, and Checkpoint.
type LiveChangeFeedProcessor struct {
	client             *Client
	namespace          string
	keyspace           string
	consumerGroup      string
	inner              *ChangeFeedProcessor
	deadLetterKeyspace string
}

func NewLiveChangeFeedProcessor(
	client *Client,
	consumerGroup, namespace, keyspace, policy string,
	maxAttempts int,
	onPoison func(PoisonChange),
) *LiveChangeFeedProcessor {
	if namespace == "" {
		namespace = client.defaultKeyspace["namespace"]
	}
	if keyspace == "" {
		keyspace = client.defaultKeyspace["keyspace"]
	}
	return &LiveChangeFeedProcessor{
		client:        client,
		namespace:     namespace,
		keyspace:      keyspace,
		consumerGroup: consumerGroup,
		inner:         NewChangeFeedProcessor(consumerGroup, policy, maxAttempts, onPoison),
	}
}

func (lp *LiveChangeFeedProcessor) Start(ctx context.Context, principal string) (CallResult, error) {
	res, err := lp.client.EnsureConsumer(ctx, lp.consumerGroup, principal, lp.namespace, lp.keyspace)
	if err == nil {
		if dl, ok := res.Value["deadletter_keyspace"].(string); ok && dl != "" {
			lp.deadLetterKeyspace = dl
		}
	}
	return res, err
}

func (lp *LiveChangeFeedProcessor) PollAndProcess(
	ctx context.Context,
	handler func(FeedRecord) error,
	fromBeginning bool,
	maxItems int,
) (BatchOutcome, error) {
	if maxItems <= 0 {
		maxItems = 100
	}
	partitions, err := lp.discoverActivePartitions(ctx)
	if err != nil {
		return BatchOutcome{}, err
	}
	var combined BatchOutcome
	for _, pid := range partitions {
		out, pollErr := lp.pollPartition(ctx, pid, handler, fromBeginning, maxItems)
		combined.Processed += out.Processed
		combined.DeadLettered = append(combined.DeadLettered, out.DeadLettered...)
		if pollErr != nil {
			return combined, pollErr
		}
	}
	return combined, nil
}

func (lp *LiveChangeFeedProcessor) discoverActivePartitions(ctx context.Context) ([]string, error) {
	ksRef := map[string]string{"namespace": lp.namespace, "keyspace": lp.keyspace}
	res, err := lp.client.postRPC(ctx, "/strata.v1.StrataAdmin/GetRouting", map[string]any{
		"keyspace": ksRef,
	}, false)
	if err != nil {
		var se *StrataError
		if errors.As(err, &se) && se.Kind == "NotFound" {
			return []string{""}, nil
		}
		return nil, err
	}
	lp.client.routing.updateRoutes(lp.namespace+"/"+lp.keyspace, res.Value)
	rawParts, _ := res.Value["partitions"].([]any)
	seen := map[string]struct{}{}
	ids := make([]string, 0, len(rawParts))
	for _, raw := range rawParts {
		part, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if sealed, _ := part["sealed"].(bool); sealed {
			continue
		}
		pid, _ := part["partition_id"].(string)
		if pid != "" {
			if _, dup := seen[pid]; !dup {
				seen[pid] = struct{}{}
				ids = append(ids, pid)
			}
		}
	}
	if len(ids) == 0 {
		return []string{""}, nil
	}
	return ids, nil
}

type feedCursorPos struct {
	epoch uint64
	pos   uint64
}

func normalizeFeedEpoch(epoch, pos uint64) uint64 {
	if pos == 0 {
		return 0
	}
	if epoch == 0 {
		return 1
	}
	return epoch
}

func (lp *LiveChangeFeedProcessor) pollPartition(
	ctx context.Context,
	partitionID string,
	handler func(FeedRecord) error,
	fromBeginning bool,
	maxItems int,
) (BatchOutcome, error) {
	ksRef := map[string]string{"namespace": lp.namespace, "keyspace": lp.keyspace}
	subReq := map[string]any{
		"keyspace":        ksRef,
		"consumer_group":  lp.consumerGroup,
		"from_beginning":  fromBeginning,
		"from_checkpoint": !fromBeginning,
		"max_items":       maxItems,
	}
	if partitionID != "" {
		subReq["partition_id"] = partitionID
	}
	subRes, err := lp.client.SubscribeBatch(ctx, subReq)
	if err != nil {
		return BatchOutcome{}, err
	}
	records, safeCursors := parseSubscribeResponse(subRes.Value, partitionID, maxItems)

	outcome, err := lp.inner.ProcessBatch(records, handler)
	if err != nil {
		return outcome, err
	}
	for _, poison := range outcome.DeadLettered {
		if _, dlErr := lp.PersistDeadLetter(ctx, poison); dlErr != nil {
			return outcome, dlErr
		}
	}
	if len(safeCursors) > 0 {
		curArr := make([]map[string]any, 0, len(safeCursors))
		for pid, cp := range safeCursors {
			curArr = append(curArr, map[string]any{"partition_id": pid, "epoch": cp.epoch, "position": cp.pos})
		}
		if _, cpErr := lp.client.Checkpoint(ctx, map[string]any{
			"keyspace":       ksRef,
			"consumer_group": lp.consumerGroup,
			"cursors":        curArr,
		}); cpErr != nil {
			return outcome, cpErr
		}
	}
	return outcome, nil
}

func parseSubscribeResponse(
	body map[string]any,
	fallbackPID string,
	maxItems int,
) ([]FeedRecord, map[string]feedCursorPos) {
	items, _ := body["items"].([]any)
	records := make([]FeedRecord, 0, len(items))
	pending := map[string]feedCursorPos{}
	inferredSafe := map[string]feedCursorPos{}
	for _, raw := range items {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		cur, _ := m["cursor"].(map[string]any)
		switch m["type"] {
		case "change":
			pid, _ := cur["partition_id"].(string)
			if pid == "" {
				pid = fallbackPID
			}
			pos := toUint64(cur["position"])
			epoch := normalizeFeedEpoch(toUint64(cur["epoch"]), pos)
			if pid != "" {
				if prev, ok := pending[pid]; ok && pos > prev.pos {
					inferredSafe[pid] = prev
				}
				pending[pid] = feedCursorPos{epoch: epoch, pos: pos}
			}
			key, _ := m["key"].([]any)
			if key == nil {
				key = []any{"<unknown>"}
			}
			records = append(records, FeedRecord{PartitionID: pid, Position: pos, Key: key, Payload: m["payload"]})
		case "heartbeat":
			pid, _ := cur["partition_id"].(string)
			if pid == "" {
				pid = fallbackPID
			}
			pos := toUint64(cur["position"])
			if prev, ok := pending[pid]; ok && pos >= prev.pos {
				inferredSafe[pid] = prev
				delete(pending, pid)
			}
		case "sealed":
			pid, _ := m["partition_id"].(string)
			if prev, ok := pending[pid]; ok {
				inferredSafe[pid] = prev
				delete(pending, pid)
			}
		}
	}
	if explicitSafe, ok := body["safe_cursors"].([]any); ok {
		serverSafe := make(map[string]feedCursorPos, len(explicitSafe))
		for _, raw := range explicitSafe {
			cur, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			pid, _ := cur["partition_id"].(string)
			if pid == "" {
				continue
			}
			pos := toUint64(cur["position"])
			epoch := normalizeFeedEpoch(toUint64(cur["epoch"]), pos)
			serverSafe[pid] = feedCursorPos{epoch: epoch, pos: pos}
		}
		return records, serverSafe
	}
	if len(records) < maxItems {
		for pid, cp := range pending {
			inferredSafe[pid] = cp
		}
	}
	return records, inferredSafe
}

func (lp *LiveChangeFeedProcessor) PersistDeadLetter(ctx context.Context, poison PoisonChange) (CallResult, error) {
	dlKs := lp.deadLetterKeyspace
	if dlKs == "" {
		dlKs = lp.keyspace + ".deadletter." + lp.consumerGroup
	}
	return lp.client.Put(ctx, map[string]any{
		"keyspace": map[string]string{"namespace": lp.namespace, "keyspace": dlKs},
		"key":      []any{poison.Record.PartitionID, poison.Record.Position, 0},
		"json": map[string]any{
			"partitionId":    poison.Record.PartitionID,
			"position":       poison.Record.Position,
			"reason":         poison.Reason,
			"attempts":       poison.Attempts,
			"idempotencyKey": poison.IdempotencyKey,
		},
		"idempotency_key": poison.IdempotencyKey,
	})
}
