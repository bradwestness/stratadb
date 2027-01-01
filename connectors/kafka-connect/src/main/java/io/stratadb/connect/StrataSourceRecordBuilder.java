package io.stratadb.connect;

import io.stratadb.client.MiniJson;
import io.stratadb.connect.StrataConnectUtil.CursorPos;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.source.SourceRecord;

/** Constructs Kafka Connect {@link SourceRecord}s, CDC envelopes, headers, and offset maps. */
final class StrataSourceRecordBuilder {
    static final String OFFSET_EPOCH = "epoch";
    static final String OFFSET_POSITION = "position";
    static final String OFFSET_SNAPSHOT_DONE = "snapshot_done";
    static final String OFFSET_RESUME_AFTER = "resume_after";
    static final String OFFSET_SNAP_CUT_EPOCH = "snapshot_cut_epoch";
    static final String OFFSET_SNAP_CUT_POS = "snapshot_cut_position";
    static final String OFFSET_COMMIT_EPOCH = "commit_epoch";
    static final String OFFSET_COMMIT_POS = "commit_position";

    private StrataSourceRecordBuilder() {}

    static Map<String, String> sourcePartition(StrataConnectorConfig cfg, String pid) {
        Map<String, String> sp = new LinkedHashMap<>();
        sp.put("namespace", cfg.namespace());
        sp.put("keyspace", cfg.keyspace());
        sp.put("partition_id", pid);
        return sp;
    }

    static Map<String, Object> snapshotOffset(
            boolean done, boolean isLast, CursorPos cutPos, String recordResume) {
        Map<String, Object> offset = new LinkedHashMap<>();
        offset.put(OFFSET_SNAPSHOT_DONE, done && isLast);
        if (done && isLast && cutPos != null && cutPos.position() > 0L) {
            offset.put(OFFSET_EPOCH, cutPos.epoch());
            offset.put(OFFSET_POSITION, cutPos.position());
            offset.put(OFFSET_COMMIT_EPOCH, cutPos.epoch());
            offset.put(OFFSET_COMMIT_POS, cutPos.position());
        } else {
            if (recordResume != null && !recordResume.isEmpty()) {
                offset.put(OFFSET_RESUME_AFTER, recordResume);
            }
            if (cutPos != null && cutPos.position() > 0L) {
                offset.put(OFFSET_SNAP_CUT_EPOCH, cutPos.epoch());
                offset.put(OFFSET_SNAP_CUT_POS, cutPos.position());
            }
        }
        return offset;
    }

    static Map<String, Object> subscribeOffset(
            boolean isLast, CursorPos safeCursor, CursorPos prevDelivered) {
        Map<String, Object> offset = new LinkedHashMap<>();
        offset.put(OFFSET_SNAPSHOT_DONE, true);
        if (isLast && safeCursor != null && safeCursor.position() > 0L) {
            offset.put(OFFSET_EPOCH, safeCursor.epoch());
            offset.put(OFFSET_POSITION, safeCursor.position());
            offset.put(OFFSET_COMMIT_EPOCH, safeCursor.epoch());
            offset.put(OFFSET_COMMIT_POS, safeCursor.position());
        } else {
            offset.put(OFFSET_EPOCH, prevDelivered != null ? prevDelivered.epoch() : 0L);
            offset.put(OFFSET_POSITION, prevDelivered != null ? prevDelivered.position() : 0L);
        }
        return offset;
    }

    @SuppressWarnings("unchecked")
    static SourceRecord fromSnapshotDoc(
            StrataConnectorConfig cfg, String pid, Map<?, ?> doc, Map<String, Object> offset) {
        List<Object> keyArr = doc.get("key") instanceof List<?> k ? (List<Object>) k : List.of();
        Map<?, ?> ver = doc.get("version") instanceof Map<?, ?> v ? v : Map.of();
        long pos = StrataConnectUtil.toLong(ver.get("position"));
        long ep = StrataConnectUtil.normalizeEpoch(StrataConnectUtil.toLong(ver.get("epoch")), pos);
        long updatedAt = StrataConnectUtil.toLong(doc.get("updated_at_micros"));
        return build(cfg, "snapshot", pid, keyArr, doc.get("json"), null, ep, pos, updatedAt, "", offset);
    }

    @SuppressWarnings("unchecked")
    static SourceRecord fromSubscribeChange(
            StrataConnectorConfig cfg, String itemPid, Map<?, ?> m, Map<String, Object> offset) {
        Map<?, ?> cur = m.get("cursor") instanceof Map<?, ?> c ? c : Map.of();
        long pos = StrataConnectUtil.toLong(cur.get("position"));
        long ep = StrataConnectUtil.normalizeEpoch(StrataConnectUtil.toLong(cur.get("epoch")), pos);
        String kind = StrataConnectUtil.asString(m.get("kind"));
        if (kind.isEmpty()) {
            kind = "upsert";
        }
        Map<?, ?> payload = m.get("payload") instanceof Map<?, ?> p ? p : Map.of();
        List<Object> keyArr = m.get("key") instanceof List<?> k ? (List<Object>) k : List.of();
        long committedAt = StrataConnectUtil.toLong(m.get("committed_at_micros"));
        String reason = decodeDeleteReason(payload.get("reason"));
        return build(
                cfg,
                kind,
                itemPid,
                keyArr,
                payload.get("new_json"),
                payload.get("old_json"),
                ep,
                pos,
                committedAt,
                reason,
                offset);
    }

    static String decodeDeleteReason(Object raw) {
        if (raw == null) {
            return "";
        }
        if (raw instanceof Number n) {
            return deleteReasonFromCode(n.longValue());
        }
        if (raw instanceof String s) {
            String trimmed = s.trim();
            if (trimmed.isEmpty()) {
                return "";
            }
            return switch (trimmed.toUpperCase(Locale.ROOT)) {
                case "0", "UNSPECIFIED", "DELETE_REASON_UNSPECIFIED" -> "";
                case "1", "EXPLICIT", "DELETE_REASON_EXPLICIT" -> "explicit";
                case "2", "EXPIRED", "DELETE_REASON_EXPIRED" -> "expired";
                case "3", "EVICTED", "DELETE_REASON_EVICTED" -> "evicted";
                default -> trimmed;
            };
        }
        return "";
    }

    private static String deleteReasonFromCode(long code) {
        if (code == 0L) {
            return "";
        }
        if (code == 1L) {
            return "explicit";
        }
        if (code == 2L) {
            return "expired";
        }
        if (code == 3L) {
            return "evicted";
        }
        return code > 0L ? Long.toString(code) : "";
    }

    static SourceRecord build(
            StrataConnectorConfig cfg,
            String op,
            String pid,
            List<Object> keyArr,
            Object after,
            Object before,
            long epoch,
            long position,
            long committedAtMicros,
            String deleteReason,
            Map<String, Object> offset) {
        String keyJson = MiniJson.stringify(keyArr);
        String valueJson;
        if (cfg.emitEnvelope()) {
            Map<String, Object> env = new LinkedHashMap<>();
            env.put("op", op);
            env.put("namespace", cfg.namespace());
            env.put("keyspace", cfg.keyspace());
            env.put("partition_id", pid);
            env.put("key", keyArr);
            env.put("after", after);
            env.put("before", before);
            env.put("epoch", epoch);
            env.put("position", position);
            env.put("committed_at_micros", committedAtMicros);
            env.put("delete_reason", deleteReason);
            valueJson = MiniJson.stringify(env);
        } else if ("delete".equals(op)) {
            valueJson = null;
        } else {
            valueJson = MiniJson.stringify(after);
        }

        ConnectHeaders headers = new ConnectHeaders();
        headers.addString("strata.op", op);
        headers.addString("strata.namespace", cfg.namespace());
        headers.addString("strata.keyspace", cfg.keyspace());
        headers.addString("strata.partition_id", pid);
        headers.addString("strata.epoch", Long.toUnsignedString(epoch));
        headers.addString("strata.position", Long.toUnsignedString(position));
        headers.addString("strata.committed_at_micros", Long.toString(committedAtMicros));
        if (!deleteReason.isEmpty()) {
            headers.addString("strata.delete_reason", deleteReason);
        }

        Long timestampMs = committedAtMicros > 0L ? committedAtMicros / 1000L : null;
        return new SourceRecord(
                sourcePartition(cfg, pid),
                offset,
                cfg.resolvedTopic(),
                null,
                Schema.STRING_SCHEMA,
                keyJson,
                Schema.OPTIONAL_STRING_SCHEMA,
                valueJson,
                timestampMs,
                headers);
    }
}
