package stratadbconnect

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/redpanda-data/benthos/v4/public/service"

	stratadb "github.com/bradwestness/stratadb/sdks/go"
)

func outputConfigSpec() *service.ConfigSpec {
	spec := service.NewConfigSpec().
		Stable().
		Categories("Services").
		Summary("Writes JSON documents and deletes to StrataDB with atomic batching and idempotency keys.").
		Description(
			"Sinks messages from any Redpanda Connect input (Kafka, NATS, SQS, Postgres, HTTP, etc.) into StrataDB. " +
				"Supports Bloblang-interpolated tuple keys, automatic put/delete dispatch via `strata_op` metadata, " +
				"TTL expiration, per-attempt UUIDv7 or caller-supplied idempotency keys, and atomic `Batch` writes.",
		)
	for _, f := range commonClientFields() {
		spec = spec.Field(f)
	}
	return spec.
		Field(service.NewStringEnumField("operation", "auto", "put", "delete").
			Description("Write mode (`auto` deletes when metadata `strata_op == \"delete\"` or body is null; otherwise `put` or `delete`).").
			Default("auto")).
		Field(service.NewInterpolatedStringListField("key_components").
			Description("Bloblang-interpolated tuple key components (e.g. `[\"${! json(\\\"tenant\\\") }\", \"${! json(\\\"id\\\") }\"]`). When empty, reads JSON array from `key_metadata`.").
			Default([]string{})).
		Field(service.NewStringField("key_metadata").
			Description("Fallback metadata key containing a JSON array of tuple key components when `key_components` is empty.").
			Default("strata_key")).
		Field(service.NewInterpolatedStringField("idempotency_key").
			Description("Optional Bloblang-interpolated idempotency key derived from a unique upstream event ID (e.g. Kafka offset or Strata cursor). When omitted or empty, a fresh UUIDv7 is generated per WriteBatch attempt so SDK retries share one key without deduplicating distinct A->B->A writes.").
			Default("")).
		Field(service.NewIntField("ttl_seconds").
			Description("Optional document TTL in seconds (0 = keyspace default / never expire).").
			Default(0)).
		Field(service.NewIntField("max_in_flight").
			Description("Maximum number of concurrent batches in flight.").
			Default(64)).
		Field(service.NewBatchPolicyField("batching"))
}

type strataOutput struct {
	base           baseClientConfig
	operation      string
	keyComponents  []*service.InterpolatedString
	keyMetadata    string
	idempotencyKey *service.InterpolatedString
	ttlSeconds     int
	logger         *service.Logger

	mu     sync.Mutex
	client *stratadb.Client
}

func newStrataOutput(
	conf *service.ParsedConfig,
	mgr *service.Resources,
) (service.BatchOutput, service.BatchPolicy, int, error) {
	base, err := parseBaseClientConfig(conf)
	if err != nil {
		return nil, service.BatchPolicy{}, 0, err
	}
	operation, err := conf.FieldString("operation")
	if err != nil {
		return nil, service.BatchPolicy{}, 0, err
	}
	keyComponents, err := conf.FieldInterpolatedStringList("key_components")
	if err != nil {
		return nil, service.BatchPolicy{}, 0, err
	}
	keyMetadata, err := conf.FieldString("key_metadata")
	if err != nil {
		return nil, service.BatchPolicy{}, 0, err
	}
	idempotencyKey, err := conf.FieldInterpolatedString("idempotency_key")
	if err != nil {
		return nil, service.BatchPolicy{}, 0, err
	}
	ttlSeconds, err := conf.FieldInt("ttl_seconds")
	if err != nil {
		return nil, service.BatchPolicy{}, 0, err
	}
	if ttlSeconds < 0 {
		return nil, service.BatchPolicy{}, 0, fmt.Errorf("ttl_seconds must be >= 0")
	}
	maxInFlight, err := conf.FieldInt("max_in_flight")
	if err != nil {
		return nil, service.BatchPolicy{}, 0, err
	}
	if maxInFlight < 1 {
		maxInFlight = 1
	}
	batchPolicy, err := conf.FieldBatchPolicy("batching")
	if err != nil {
		return nil, service.BatchPolicy{}, 0, err
	}
	out := &strataOutput{
		base:           base,
		operation:      operation,
		keyComponents:  keyComponents,
		keyMetadata:    keyMetadata,
		idempotencyKey: idempotencyKey,
		ttlSeconds:     ttlSeconds,
		logger:         mgr.Logger(),
	}
	return out, batchPolicy, maxInFlight, nil
}

func (s *strataOutput) Connect(_ context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.client == nil {
		s.client = s.base.newClient()
	}
	return nil
}

func (s *strataOutput) WriteBatch(ctx context.Context, batch service.MessageBatch) error {
	if len(batch) == 0 {
		return nil
	}
	s.mu.Lock()
	client := s.client
	s.mu.Unlock()
	if client == nil {
		return service.ErrNotConnected
	}

	ksRef := map[string]string{"namespace": s.base.namespace, "keyspace": s.base.keyspace}
	if len(batch) == 1 {
		return s.writeSingle(ctx, client, ksRef, batch)
	}
	return s.writeMultiBatch(ctx, client, ksRef, batch)
}

func (s *strataOutput) writeSingle(
	ctx context.Context,
	client *stratadb.Client,
	ksRef map[string]string,
	batch service.MessageBatch,
) error {
	op, key, doc, idem, err := s.extractOp(batch, 0)
	if err != nil {
		return err
	}
	if op == "delete" {
		req := map[string]any{
			"keyspace": ksRef,
			"key":      key,
		}
		if idem != "" {
			req["idempotency_key"] = idem
		}
		_, err = client.Delete(ctx, req)
		return err
	}
	req := map[string]any{
		"keyspace": ksRef,
		"key":      key,
		"json":     doc,
	}
	if idem != "" {
		req["idempotency_key"] = idem
	}
	if s.ttlSeconds > 0 {
		req["ttl_seconds"] = s.ttlSeconds
	}
	_, err = client.Put(ctx, req)
	return err
}

const (
	maxBatchPayloadBytes = 1_800_000
	maxBatchOps          = 256
)

func (s *strataOutput) writeMultiBatch(
	ctx context.Context,
	client *stratadb.Client,
	ksRef map[string]string,
	batch service.MessageBatch,
) error {
	type preparedOp struct {
		entry    map[string]any
		rawBytes []byte
		idem     string
	}
	prepared := make([]preparedOp, 0, len(batch))
	for i := range batch {
		op, key, doc, idem, err := s.extractOp(batch, i)
		if err != nil {
			return err
		}
		entry := map[string]any{"op": op, "key": key}
		if op == "put" {
			entry["json"] = doc
			if s.ttlSeconds > 0 {
				entry["ttl_seconds"] = s.ttlSeconds
			}
		}
		rawEntry, err := json.Marshal(entry)
		if err != nil {
			return fmt.Errorf("encode batch op %d: %w", i, err)
		}
		prepared = append(prepared, preparedOp{entry: entry, rawBytes: rawEntry, idem: idem})
	}

	start := 0
	for start < len(prepared) {
		end := start
		chunkBytes := 0
		for end < len(prepared) && (end-start) < maxBatchOps {
			opBytes := len(prepared[end].rawBytes) + 64
			if end > start && chunkBytes+opBytes > maxBatchPayloadBytes {
				break
			}
			chunkBytes += opBytes
			end++
		}
		chunk := prepared[start:end]
		if len(chunk) == 1 {
			if err := s.writeSingle(ctx, client, ksRef, batch[start:end]); err != nil {
				return err
			}
			start = end
			continue
		}
		ops := make([]map[string]any, 0, len(chunk))
		hasher := sha256.New()
		allExplicit := true
		for _, item := range chunk {
			ops = append(ops, item.entry)
			if item.idem == "" {
				allExplicit = false
			} else if allExplicit {
				_, _ = hasher.Write([]byte(strconv.Itoa(len(item.idem))))
				_, _ = hasher.Write([]byte(":"))
				_, _ = hasher.Write([]byte(item.idem))
				_, _ = hasher.Write([]byte(":"))
				_, _ = hasher.Write([]byte(strconv.Itoa(len(item.rawBytes))))
				_, _ = hasher.Write([]byte(":"))
				_, _ = hasher.Write(item.rawBytes)
			}
		}
		req := map[string]any{
			"keyspace": ksRef,
			"ops":      ops,
		}
		if allExplicit {
			req["idempotency_key"] = "rpc-" + hex.EncodeToString(hasher.Sum(nil)[:16])
		}
		if _, err := client.Batch(ctx, req); err != nil {
			return err
		}
		start = end
	}
	return nil
}

func (s *strataOutput) extractOp(
	batch service.MessageBatch,
	idx int,
) (op string, key []any, doc any, idem string, err error) {
	msg := batch[idx]
	key, err = s.resolveKey(batch, idx)
	if err != nil {
		return "", nil, nil, "", err
	}
	rawBytes, err := msg.AsBytes()
	if err != nil {
		return "", nil, nil, "", fmt.Errorf("read message bytes: %w", err)
	}
	trimmed := strings.TrimSpace(string(rawBytes))

	op = s.operation
	if op == "auto" {
		metaOp, _ := msg.MetaGet("strata_op")
		if strings.EqualFold(metaOp, "delete") || trimmed == "" || trimmed == "null" {
			op = "delete"
		} else {
			op = "put"
		}
	}

	if op == "put" {
		if err := json.Unmarshal(rawBytes, &doc); err != nil {
			return "", nil, nil, "", fmt.Errorf("message body must be valid JSON for StrataDB put: %w", err)
		}
	}

	if s.idempotencyKey != nil {
		val, iErr := batch.TryInterpolatedString(idx, s.idempotencyKey)
		if iErr != nil {
			return "", nil, nil, "", fmt.Errorf("evaluate idempotency_key: %w", iErr)
		}
		idem = strings.TrimSpace(val)
	}
	return op, key, doc, idem, nil
}

func (s *strataOutput) resolveKey(batch service.MessageBatch, idx int) ([]any, error) {
	if len(s.keyComponents) > 0 {
		out := make([]any, 0, len(s.keyComponents))
		for _, expr := range s.keyComponents {
			val, err := batch.TryInterpolatedString(idx, expr)
			if err != nil {
				return nil, fmt.Errorf("interpolate key component: %w", err)
			}
			if val == "" {
				return nil, fmt.Errorf("interpolated key component evaluated to empty string")
			}
			out = append(out, val)
		}
		return out, nil
	}
	rawMeta, ok := batch[idx].MetaGet(s.keyMetadata)
	if !ok || strings.TrimSpace(rawMeta) == "" {
		return nil, fmt.Errorf("missing key_components and metadata %q", s.keyMetadata)
	}
	var parsed []any
	if err := json.Unmarshal([]byte(rawMeta), &parsed); err != nil || len(parsed) == 0 {
		return nil, fmt.Errorf("metadata %q must be a non-empty JSON array", s.keyMetadata)
	}
	return parsed, nil
}

func (s *strataOutput) Close(_ context.Context) error {
	s.mu.Lock()
	client := s.client
	s.client = nil
	s.mu.Unlock()
	if client != nil {
		return client.Close()
	}
	return nil
}
