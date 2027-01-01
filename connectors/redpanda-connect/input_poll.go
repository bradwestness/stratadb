package stratadbconnect

import (
	"context"
	"sync"

	"github.com/redpanda-data/benthos/v4/public/service"

	stratadb "github.com/bradwestness/stratadb/sdks/go"
)

type partitionDispatch struct {
	client         *stratadb.Client
	pid            string
	token          uint64
	connGen        uint64
	closedCh       chan struct{}
	needSnapshot   bool
	resumeAfter    string
	startPos       cursorPos
	hasStartPos    bool
	cp             cursorPos
	hasCheckpoint  bool
	latestAnchored bool
}

func (s *strataInput) acquireNextPartition(tried map[string]bool) (partitionDispatch, bool, chan struct{}, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.client == nil {
		return partitionDispatch{}, false, nil, service.ErrNotConnected
	}
	closedCh := s.closedCh
	for i := 0; i < len(s.partitions); i++ {
		cand := s.partitions[(s.nextPartIdx+i)%len(s.partitions)]
		if tried[cand] || s.inFlight[cand] != 0 {
			continue
		}
		s.nextPartIdx = (s.nextPartIdx + i + 1) % len(s.partitions)
		s.nextToken++
		token := s.nextToken
		s.inFlight[cand] = token
		cp, hasCP := s.checkpoints[cand]
		startPos, hasStart := s.snapshotStartPos[cand]
		return partitionDispatch{
			client:         s.client,
			pid:            cand,
			token:          token,
			connGen:        s.connGen,
			closedCh:       closedCh,
			needSnapshot:   s.startFrom == "snapshot_handoff" && !s.snapshotDone[cand],
			resumeAfter:    s.snapshotResume[cand],
			startPos:       startPos,
			hasStartPos:    hasStart,
			cp:             cp,
			hasCheckpoint:  hasCP,
			latestAnchored: s.latestAnchored[cand],
		}, true, closedCh, nil
	}
	return partitionDispatch{}, false, closedCh, nil
}

func (s *strataInput) pollOnce(ctx context.Context) (service.MessageBatch, service.AckFunc, bool, chan struct{}, error) {
	tried := map[string]bool{}
	triedAny := false
	var closedCh chan struct{}

	for {
		d, ok, ch, err := s.acquireNextPartition(tried)
		if err != nil {
			return nil, nil, false, nil, err
		}
		closedCh = ch
		if !ok {
			return nil, nil, !triedAny, closedCh, nil
		}
		triedAny = true
		tried[d.pid] = true

		var (
			batch service.MessageBatch
			ack   service.AckFunc
		)
		if d.needSnapshot {
			batch, ack, err = s.pollSnapshot(ctx, d)
		} else {
			batch, ack, err = s.pollSubscribe(ctx, d)
		}
		if err != nil {
			s.releasePartition(d.pid, d.token, false)
			return nil, nil, false, closedCh, err
		}
		if len(batch) > 0 {
			return batch, ack, false, closedCh, nil
		}
		// Synchronous empty poll: unlock without self-signaling ackNotify so poll_interval is respected.
		s.releasePartition(d.pid, d.token, false)
	}
}

func (s *strataInput) pollSnapshot(
	ctx context.Context,
	d partitionDispatch,
) (service.MessageBatch, service.AckFunc, error) {
	req := map[string]any{
		"keyspace":     map[string]string{"namespace": s.base.namespace, "keyspace": s.base.keyspace},
		"partition_id": d.pid,
		"batch_size":   s.batchSize,
		"max_batches":  1,
	}
	if d.resumeAfter != "" {
		req["resume_after"] = d.resumeAfter
	}
	res, err := d.client.Snapshot(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	docs, _ := res.Value["documents"].([]any)
	done, _ := res.Value["done"].(bool)
	nextResume, _ := res.Value["resume_after"].(string)
	snapPos := parseSnapshotPosition(res.Value)

	// Commit the first page's snapshot cut so writes occurring between pages are replayed by Subscribe.
	commitPos := snapPos
	if d.hasStartPos {
		commitPos = d.startPos
	}

	batch := make(service.MessageBatch, 0, len(docs))
	for _, raw := range docs {
		doc, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		keyArr, _ := doc["key"].([]any)
		ver, _ := doc["version"].(map[string]any)
		msg, mErr := buildStrataMessage(
			s.emitEnvelope,
			s.base.namespace,
			s.base.keyspace,
			"snapshot",
			d.pid,
			keyArr,
			doc["json"],
			nil,
			toUint64(ver["epoch"]),
			toUint64(ver["position"]),
			toInt64(doc["updated_at_micros"]),
			"",
		)
		if mErr != nil {
			return nil, nil, mErr
		}
		batch = append(batch, msg)
	}

	if len(batch) == 0 {
		if done {
			if commitPos.position > 0 && !s.isStaleGen(d.connGen) {
				if err := commitCheckpoints(ctx, d.client, s.base.namespace, s.base.keyspace, s.consumerGrp, map[string]cursorPos{d.pid: commitPos}); err != nil {
					return nil, nil, err
				}
			}
			s.mu.Lock()
			if s.connGen == d.connGen {
				s.snapshotDone[d.pid] = true
				delete(s.snapshotResume, d.pid)
				delete(s.snapshotStartPos, d.pid)
				if commitPos.position > 0 {
					s.checkpoints[d.pid] = commitPos
				}
			}
			s.mu.Unlock()
		} else if nextResume != "" {
			s.mu.Lock()
			if s.connGen == d.connGen {
				s.snapshotResume[d.pid] = nextResume
				if !d.hasStartPos {
					s.snapshotStartPos[d.pid] = snapPos
				}
			}
			s.mu.Unlock()
		}
		return nil, nil, nil
	}

	var ackOnce sync.Once
	var ackRetErr error
	ack := func(ackCtx context.Context, ackErr error) error {
		ackOnce.Do(func() {
			defer s.releasePartition(d.pid, d.token, true)
			if ackErr != nil || s.isStaleGen(d.connGen) {
				return
			}
			if done && commitPos.position > 0 {
				if err := commitCheckpoints(ackCtx, d.client, s.base.namespace, s.base.keyspace, s.consumerGrp, map[string]cursorPos{d.pid: commitPos}); err != nil {
					ackRetErr = err
					return
				}
			}
			s.mu.Lock()
			if s.connGen == d.connGen {
				if done {
					s.snapshotDone[d.pid] = true
					delete(s.snapshotResume, d.pid)
					delete(s.snapshotStartPos, d.pid)
					if commitPos.position > 0 {
						s.checkpoints[d.pid] = commitPos
					}
				} else {
					s.snapshotResume[d.pid] = nextResume
					if !d.hasStartPos {
						s.snapshotStartPos[d.pid] = snapPos
					}
				}
			}
			s.mu.Unlock()
		})
		return ackRetErr
	}
	return batch, ack, nil
}

func (s *strataInput) anchorLatestPartition(
	ctx context.Context,
	d partitionDispatch,
) (cursorPos, bool, error) {
	res, err := d.client.Snapshot(ctx, map[string]any{
		"keyspace":     map[string]string{"namespace": s.base.namespace, "keyspace": s.base.keyspace},
		"partition_id": d.pid,
		"batch_size":   1,
		"max_batches":  1,
	})
	if err != nil {
		return cursorPos{}, false, err
	}
	snapPos := parseSnapshotPosition(res.Value)
	if snapPos.position > 0 && !s.isStaleGen(d.connGen) {
		if err := commitCheckpoints(ctx, d.client, s.base.namespace, s.base.keyspace, s.consumerGrp, map[string]cursorPos{d.pid: snapPos}); err != nil {
			return cursorPos{}, false, err
		}
	}
	s.mu.Lock()
	if s.connGen == d.connGen {
		s.latestAnchored[d.pid] = true
		if snapPos.position > 0 {
			s.checkpoints[d.pid] = snapPos
		}
	}
	s.mu.Unlock()
	return snapPos, snapPos.position > 0, nil
}

func (s *strataInput) pollSubscribe(
	ctx context.Context,
	d partitionDispatch,
) (service.MessageBatch, service.AckFunc, error) {
	cp := d.cp
	hasCheckpoint := d.hasCheckpoint
	if s.startFrom == "latest" && !hasCheckpoint && !d.latestAnchored {
		anchoredPos, hasAnchoredCP, err := s.anchorLatestPartition(ctx, d)
		if err != nil {
			return nil, nil, err
		}
		cp = anchoredPos
		hasCheckpoint = hasAnchoredCP
	}

	req := map[string]any{
		"keyspace":       map[string]string{"namespace": s.base.namespace, "keyspace": s.base.keyspace},
		"consumer_group": s.consumerGrp,
		"partition_id":   d.pid,
		"max_items":      s.batchSize,
	}
	switch {
	case hasCheckpoint && cp.position > 0:
		req["from_checkpoint"] = true
	case s.startFrom == "checkpoint":
		req["from_checkpoint"] = true
	default:
		req["from_beginning"] = true
	}
	res, err := d.client.SubscribeBatch(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	items, _ := res.Value["items"].([]any)
	batch := make(service.MessageBatch, 0, len(items))
	pending := map[string]cursorPos{}
	inferredSafe := map[string]cursorPos{}

	for _, raw := range items {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		cur, _ := m["cursor"].(map[string]any)
		switch m["type"] {
		case "change":
			itemPID, _ := cur["partition_id"].(string)
			if itemPID == "" {
				itemPID = d.pid
			}
			pos := toUint64(cur["position"])
			ep := normalizeEpoch(toUint64(cur["epoch"]), pos)
			curPos := cursorPos{epoch: ep, position: pos}
			if pos > 0 {
				if prev, exists := pending[itemPID]; exists && cursorGreater(curPos, prev) {
					if safePrev, ok := inferredSafe[itemPID]; !ok || cursorGreater(prev, safePrev) {
						inferredSafe[itemPID] = prev
					}
				}
				if prev, exists := pending[itemPID]; !exists || !cursorLess(curPos, prev) {
					pending[itemPID] = curPos
				}
			}
			kind, _ := m["kind"].(string)
			if kind == "" {
				kind = "upsert"
			}
			payload, _ := m["payload"].(map[string]any)
			keyArr, _ := m["key"].([]any)
			reason, _ := payload["reason"].(string)
			msg, mErr := buildStrataMessage(
				s.emitEnvelope,
				s.base.namespace,
				s.base.keyspace,
				kind,
				itemPID,
				keyArr,
				payload["new_json"],
				payload["old_json"],
				ep,
				pos,
				toInt64(m["committed_at_micros"]),
				reason,
			)
			if mErr != nil {
				return nil, nil, mErr
			}
			batch = append(batch, msg)
		case "heartbeat":
			itemPID, _ := cur["partition_id"].(string)
			if itemPID == "" {
				itemPID = d.pid
			}
			pos := toUint64(cur["position"])
			hbPos := cursorPos{epoch: normalizeEpoch(toUint64(cur["epoch"]), pos), position: pos}
			if prev, exists := pending[itemPID]; exists && !cursorLess(hbPos, prev) {
				if safePrev, ok := inferredSafe[itemPID]; !ok || cursorGreater(prev, safePrev) {
					inferredSafe[itemPID] = prev
				}
				delete(pending, itemPID)
			}
		case "sealed":
			sealedPID, _ := m["partition_id"].(string)
			if prev, exists := pending[sealedPID]; exists {
				if safePrev, ok := inferredSafe[sealedPID]; !ok || cursorGreater(prev, safePrev) {
					inferredSafe[sealedPID] = prev
				}
				delete(pending, sealedPID)
			}
		}
	}

	var nextCursors map[string]cursorPos
	if parsed, hasExplicit := parseSafeCursors(res.Value); hasExplicit {
		nextCursors = parsed
	} else {
		nextCursors = inferredSafe
		if len(batch) < s.batchSize {
			for k, v := range pending {
				if prev, ok := nextCursors[k]; !ok || cursorGreater(v, prev) {
					nextCursors[k] = v
				}
			}
		}
	}
	if len(batch) == 0 {
		return nil, nil, nil
	}

	var ackOnce sync.Once
	var ackRetErr error
	ack := func(ackCtx context.Context, ackErr error) error {
		ackOnce.Do(func() {
			defer s.releasePartition(d.pid, d.token, true)
			if ackErr != nil || len(nextCursors) == 0 || s.isStaleGen(d.connGen) {
				return
			}
			if err := commitCheckpoints(ackCtx, d.client, s.base.namespace, s.base.keyspace, s.consumerGrp, nextCursors); err != nil {
				ackRetErr = err
				return
			}
			s.mu.Lock()
			if s.connGen == d.connGen {
				for k, v := range nextCursors {
					if prev, exists := s.checkpoints[k]; !exists || cursorGreater(v, prev) {
						s.checkpoints[k] = v
					}
				}
			}
			s.mu.Unlock()
		})
		return ackRetErr
	}
	return batch, ack, nil
}
