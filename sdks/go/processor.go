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
	ksRef := map[string]string{"namespace": lp.namespace, "keyspace": lp.keyspace}
	subRes, err := lp.client.SubscribeBatch(ctx, map[string]any{
		"keyspace":        ksRef,
		"consumer_group":  lp.consumerGroup,
		"from_beginning":  fromBeginning,
		"from_checkpoint": !fromBeginning,
		"max_items":       maxItems,
	})
	if err != nil {
		return BatchOutcome{}, err
	}
	items, _ := subRes.Value["items"].([]any)
	records := make([]FeedRecord, 0, len(items))
	type curPos struct {
		epoch uint64
		pos   uint64
	}
	cursors := map[string]curPos{}
	for _, raw := range items {
		m, ok := raw.(map[string]any)
		if !ok || m["type"] != "change" {
			continue
		}
		cur, _ := m["cursor"].(map[string]any)
		pid, _ := cur["partition_id"].(string)
		epoch := toUint64(cur["epoch"])
		if epoch == 0 {
			epoch = 1
		}
		pos := toUint64(cur["position"])
		if pid != "" {
			cursors[pid] = curPos{epoch: epoch, pos: pos}
		}
		key, _ := m["key"].([]any)
		if key == nil {
			key = []any{"<unknown>"}
		}
		records = append(records, FeedRecord{PartitionID: pid, Position: pos, Key: key, Payload: m["payload"]})
	}

	outcome, err := lp.inner.ProcessBatch(records, handler)
	if err != nil {
		return outcome, err
	}
	for _, poison := range outcome.DeadLettered {
		if _, dlErr := lp.PersistDeadLetter(ctx, poison); dlErr != nil {
			return outcome, dlErr
		}
	}
	if len(cursors) > 0 {
		curArr := make([]map[string]any, 0, len(cursors))
		for pid, cp := range cursors {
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
