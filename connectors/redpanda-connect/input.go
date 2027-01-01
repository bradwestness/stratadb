package stratadbconnect

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/redpanda-data/benthos/v4/public/service"

	stratadb "github.com/bradwestness/stratadb/sdks/go"
)

func inputConfigSpec() *service.ConfigSpec {
	spec := service.NewConfigSpec().
		Stable().
		Categories("Services").
		Summary("Consumes StrataDB snapshots and live change-feed (CDC) streams with durable checkpointing.").
		Description(
			"Streams document snapshots and live change-feed mutations from a StrataDB keyspace. " +
				"Supports gap-free `snapshot_handoff` bootstrap, durable `Checkpoint` commits on downstream ack, " +
				"and multi-partition discovery via `GetRouting`.",
		)
	for _, f := range commonClientFields() {
		spec = spec.Field(f)
	}
	return spec.
		Field(service.NewStringField("consumer_group").
			Description("Durable StrataDB consumer group name (must match `[a-z][a-z0-9_]{0,62}`).").
			Default("redpanda_connect")).
		Field(service.NewStringField("principal").
			Description("Principal identifier recorded on EnsureConsumer.").
			Default("redpanda_connect")).
		Field(service.NewStringEnumField("start_from", "snapshot_handoff", "checkpoint", "earliest", "latest").
			Description("Initial cursor mode when no checkpoint exists (`snapshot_handoff`, `checkpoint`, `earliest`, or `latest`).").
			Default("snapshot_handoff")).
		Field(service.NewStringField("partition_id").
			Description("Optional single partition ID to pin; when empty, all keyspace partitions are discovered.").
			Default("")).
		Field(service.NewIntField("batch_size").
			Description("Maximum items fetched per Snapshot or Subscribe poll.").
			Default(100)).
		Field(service.NewDurationField("poll_interval").
			Description("Backoff sleep when a Subscribe poll returns no new changes.").
			Default("250ms")).
		Field(service.NewBoolField("emit_envelope").
			Description("When true, emits a full CDC envelope JSON (`op`, `key`, `after`, `before`, `cursor`); when false, emits the document JSON directly.").
			Default(false))
}

type strataInput struct {
	base         baseClientConfig
	consumerGrp  string
	principal    string
	startFrom    string
	partitionID  string
	batchSize    int
	pollInterval time.Duration
	emitEnvelope bool
	logger       *service.Logger

	mu               sync.Mutex
	client           *stratadb.Client
	connGen          uint64
	nextToken        uint64
	closedCh         chan struct{}
	partitions       []string
	nextPartIdx      int
	inFlight         map[string]uint64
	ackNotify        chan struct{}
	checkpoints      map[string]cursorPos
	snapshotDone     map[string]bool
	snapshotResume   map[string]string
	snapshotStartPos map[string]cursorPos
	latestAnchored   map[string]bool
}

const (
	maxInputBatchSize = 1000
	minPollInterval   = 10 * time.Millisecond
)

func newStrataInput(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
	base, err := parseBaseClientConfig(conf)
	if err != nil {
		return nil, err
	}
	consumerGrp, err := conf.FieldString("consumer_group")
	if err != nil {
		return nil, err
	}
	principal, err := conf.FieldString("principal")
	if err != nil {
		return nil, err
	}
	startFrom, err := conf.FieldString("start_from")
	if err != nil {
		return nil, err
	}
	partitionID, err := conf.FieldString("partition_id")
	if err != nil {
		return nil, err
	}
	batchSize, err := conf.FieldInt("batch_size")
	if err != nil {
		return nil, err
	}
	if batchSize < 1 || batchSize > maxInputBatchSize {
		return nil, fmt.Errorf("batch_size must be between 1 and %d (got %d)", maxInputBatchSize, batchSize)
	}
	pollInterval, err := conf.FieldDuration("poll_interval")
	if err != nil {
		return nil, err
	}
	if pollInterval < minPollInterval {
		return nil, fmt.Errorf("poll_interval must be >= %s (got %s)", minPollInterval, pollInterval)
	}
	emitEnvelope, err := conf.FieldBool("emit_envelope")
	if err != nil {
		return nil, err
	}
	return &strataInput{
		base:             base,
		consumerGrp:      consumerGrp,
		principal:        principal,
		startFrom:        startFrom,
		partitionID:      strings.TrimSpace(partitionID),
		batchSize:        batchSize,
		pollInterval:     pollInterval,
		emitEnvelope:     emitEnvelope,
		logger:           mgr.Logger(),
		inFlight:         map[string]uint64{},
		ackNotify:        make(chan struct{}, 1),
		checkpoints:      map[string]cursorPos{},
		snapshotDone:     map[string]bool{},
		snapshotResume:   map[string]string{},
		snapshotStartPos: map[string]cursorPos{},
		latestAnchored:   map[string]bool{},
	}, nil
}

func (s *strataInput) Connect(ctx context.Context) error {
	s.mu.Lock()
	if s.client != nil {
		s.mu.Unlock()
		return nil
	}
	startGen := s.connGen
	s.mu.Unlock()

	client := s.base.newClient()
	if _, err := client.EnsureConsumer(ctx, s.consumerGrp, s.principal, s.base.namespace, s.base.keyspace); err != nil {
		_ = client.Close()
		return fmt.Errorf("ensure StrataDB consumer %q: %w", s.consumerGrp, err)
	}
	parts, err := s.discoverPartitions(ctx, client)
	if err != nil {
		_ = client.Close()
		return err
	}
	cpRes, err := client.GetCheckpoints(ctx, s.consumerGrp, s.base.namespace, s.base.keyspace)
	if err != nil {
		_ = client.Close()
		return fmt.Errorf("load StrataDB checkpoints for %q: %w", s.consumerGrp, err)
	}
	loadedCPs := parseCheckpoints(cpRes.Value)

	s.mu.Lock()
	if s.client != nil {
		s.mu.Unlock()
		_ = client.Close()
		return nil
	}
	if s.connGen != startGen {
		s.mu.Unlock()
		_ = client.Close()
		return service.ErrNotConnected
	}
	s.connGen++
	s.closedCh = make(chan struct{})
	s.client = client
	s.partitions = parts
	s.nextPartIdx = 0
	s.inFlight = map[string]uint64{}
	s.checkpoints = map[string]cursorPos{}
	s.snapshotDone = map[string]bool{}
	s.snapshotResume = map[string]string{}
	s.snapshotStartPos = map[string]cursorPos{}
	s.latestAnchored = map[string]bool{}
	for pid, cp := range loadedCPs {
		s.checkpoints[pid] = cp
		s.snapshotDone[pid] = true
	}
	s.mu.Unlock()
	return nil
}

func (s *strataInput) discoverPartitions(ctx context.Context, client *stratadb.Client) ([]string, error) {
	if s.partitionID != "" {
		return []string{s.partitionID}, nil
	}
	res, err := client.GetRouting(ctx)
	if err != nil {
		return nil, fmt.Errorf("discover StrataDB partitions: %w", err)
	}
	parts, _ := res.Value["partitions"].([]any)
	out := make([]string, 0, len(parts))
	for _, raw := range parts {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if pid, _ := m["partition_id"].(string); pid != "" {
			out = append(out, pid)
		}
	}
	if len(out) == 0 {
		out = append(out, "p0")
	}
	sort.Strings(out)
	return out, nil
}

func (s *strataInput) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		batch, ack, allBusy, closedCh, err := s.pollOnce(ctx)
		if err != nil {
			return nil, nil, err
		}
		if len(batch) > 0 {
			return batch, ack, nil
		}
		if closedCh == nil {
			return nil, nil, service.ErrNotConnected
		}
		if allBusy {
			select {
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			case <-closedCh:
				return nil, nil, service.ErrNotConnected
			case <-s.ackNotify:
			}
			continue
		}
		timer := time.NewTimer(s.pollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, nil, ctx.Err()
		case <-closedCh:
			timer.Stop()
			return nil, nil, service.ErrNotConnected
		case <-s.ackNotify:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (s *strataInput) releasePartition(pid string, token uint64, notify bool) {
	s.mu.Lock()
	released := false
	if s.inFlight[pid] == token {
		delete(s.inFlight, pid)
		released = true
	}
	s.mu.Unlock()
	if notify && released {
		select {
		case s.ackNotify <- struct{}{}:
		default:
		}
	}
}

func (s *strataInput) isStaleGen(connGen uint64) bool {
	s.mu.Lock()
	stale := s.connGen != connGen || s.client == nil
	s.mu.Unlock()
	return stale
}

func (s *strataInput) Close(_ context.Context) error {
	s.mu.Lock()
	s.connGen++
	client := s.client
	s.client = nil
	s.inFlight = map[string]uint64{}
	s.checkpoints = map[string]cursorPos{}
	s.snapshotDone = map[string]bool{}
	s.snapshotResume = map[string]string{}
	s.snapshotStartPos = map[string]cursorPos{}
	s.latestAnchored = map[string]bool{}
	if s.closedCh != nil {
		close(s.closedCh)
		s.closedCh = nil
	}
	s.mu.Unlock()
	if client != nil {
		return client.Close()
	}
	return nil
}
