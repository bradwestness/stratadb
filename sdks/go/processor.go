package stratadb

import (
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

// DeadLetterIdempotencyKey builds the deterministic idempotency key for DLQ writes.
func DeadLetterIdempotencyKey(consumerGroup, partitionID string, position uint64) string {
	return fmt.Sprintf("dlq:%s:%s:%d", consumerGroup, partitionID, position)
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
				IdempotencyKey: DeadLetterIdempotencyKey(p.consumerGroup, rec.PartitionID, rec.Position),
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
