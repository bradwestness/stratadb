package stratadbconnect

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/redpanda-data/benthos/v4/public/service"

	stratadb "github.com/bradwestness/stratadb/sdks/go"
)

type cursorPos struct {
	epoch    uint64
	position uint64
}

func cursorLess(a, b cursorPos) bool {
	if a.epoch != b.epoch {
		return a.epoch < b.epoch
	}
	return a.position < b.position
}

func cursorGreater(a, b cursorPos) bool {
	return cursorLess(b, a)
}

func normalizeEpoch(epoch, pos uint64) uint64 {
	if pos == 0 {
		return 0
	}
	if epoch == 0 {
		return 1
	}
	return epoch
}

func parseSnapshotPosition(val map[string]any) cursorPos {
	sp, ok := val["snapshot_position"].(map[string]any)
	if !ok {
		return cursorPos{}
	}
	pos := toUint64(sp["position"])
	return cursorPos{epoch: normalizeEpoch(toUint64(sp["epoch"]), pos), position: pos}
}

func parseCheckpoints(val map[string]any) map[string]cursorPos {
	out := map[string]cursorPos{}
	cursors, ok := val["cursors"].([]any)
	if !ok {
		return out
	}
	for _, raw := range cursors {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		pid, _ := m["partition_id"].(string)
		pos := toUint64(m["position"])
		if pid != "" && pos > 0 {
			out[pid] = cursorPos{epoch: normalizeEpoch(toUint64(m["epoch"]), pos), position: pos}
		}
	}
	return out
}

func parseSafeCursors(val map[string]any) (map[string]cursorPos, bool) {
	explicitSafe, ok := val["safe_cursors"].([]any)
	if !ok {
		return nil, false
	}
	parsed := make(map[string]cursorPos, len(explicitSafe))
	for _, raw := range explicitSafe {
		cur, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		cpid, _ := cur["partition_id"].(string)
		pos := toUint64(cur["position"])
		if cpid != "" && pos > 0 {
			cp := cursorPos{epoch: normalizeEpoch(toUint64(cur["epoch"]), pos), position: pos}
			if prev, exists := parsed[cpid]; !exists || cursorGreater(cp, prev) {
				parsed[cpid] = cp
			}
		}
	}
	return parsed, true
}

func commitCheckpoints(
	ctx context.Context,
	client *stratadb.Client,
	namespace string,
	keyspace string,
	consumerGroup string,
	cursors map[string]cursorPos,
) error {
	arr := make([]map[string]any, 0, len(cursors))
	for pid, cp := range cursors {
		arr = append(arr, map[string]any{
			"partition_id": pid,
			"epoch":        cp.epoch,
			"position":     cp.position,
		})
	}
	_, err := client.Checkpoint(ctx, map[string]any{
		"keyspace":       map[string]string{"namespace": namespace, "keyspace": keyspace},
		"consumer_group": consumerGroup,
		"cursors":        arr,
	})
	return err
}

func buildStrataMessage(
	emitEnvelope bool,
	namespace string,
	keyspace string,
	op string,
	pid string,
	keyArr []any,
	after any,
	before any,
	epoch uint64,
	position uint64,
	committedAtMicros int64,
	deleteReason string,
) (*service.Message, error) {
	var body any
	if emitEnvelope {
		body = map[string]any{
			"op":                  op,
			"namespace":           namespace,
			"keyspace":            keyspace,
			"partition_id":        pid,
			"key":                 keyArr,
			"after":               after,
			"before":              before,
			"epoch":               epoch,
			"position":            position,
			"committed_at_micros": committedAtMicros,
			"delete_reason":       deleteReason,
		}
	} else if op == "delete" {
		body = before
	} else {
		body = after
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal StrataDB message: %w", err)
	}
	keyJSON, err := json.Marshal(keyArr)
	if err != nil {
		return nil, fmt.Errorf("marshal StrataDB key: %w", err)
	}
	msg := service.NewMessage(raw)
	msg.MetaSetMut("strata_namespace", namespace)
	msg.MetaSetMut("strata_keyspace", keyspace)
	msg.MetaSetMut("strata_partition_id", pid)
	msg.MetaSetMut("strata_key", string(keyJSON))
	msg.MetaSetMut("strata_op", op)
	msg.MetaSetMut("strata_epoch", strconv.FormatUint(epoch, 10))
	msg.MetaSetMut("strata_position", strconv.FormatUint(position, 10))
	msg.MetaSetMut("strata_committed_at_micros", strconv.FormatInt(committedAtMicros, 10))
	if deleteReason != "" {
		msg.MetaSetMut("strata_delete_reason", deleteReason)
	}
	return msg, nil
}
