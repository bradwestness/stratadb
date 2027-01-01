package io.stratadb.connect;

import io.stratadb.client.MiniJson;
import io.stratadb.client.StrataClient;
import io.stratadb.client.StrataException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;

/**
 * Kafka Connect {@link SinkTask} writing Kafka record batches into StrataDB using bounded,
 * idempotent {@code Batch}/{@code Put}/{@code Delete} RPCs with automatic single-op fallback on
 * cross-partition or cross-group batch rejections.
 */
public final class StrataSinkTask extends SinkTask {
    static final int MAX_BATCH_OPS = 256;
    static final int MAX_BATCH_BYTES = 2 * 1024 * 1024;
    static final int MAX_IDEMPOTENCY_KEY_BYTES = 128;

    private volatile StrataConnectorConfig cfg;
    private volatile StrataClient client;

    @Override
    public String version() {
        return StrataConnectorConfig.VERSION;
    }

    @Override
    public void start(Map<String, String> props) {
        this.cfg = new StrataConnectorConfig(StrataConnectorConfig.sinkConfigDef(), props);
        this.client = StrataConnectUtil.newClient(cfg);
    }

    @Override
    public void put(Collection<SinkRecord> records) {
        StrataClient c = this.client;
        if (records == null || records.isEmpty() || c == null) {
            return;
        }
        List<Map<String, Object>> ops = new ArrayList<>(records.size());
        List<String> coordTokens = new ArrayList<>(records.size());

        for (SinkRecord rec : records) {
            if (rec == null) {
                continue;
            }
            String coord = recordCoordinate(rec);
            if (rec.value() == null) {
                if (!cfg.deleteOnNull()) {
                    continue;
                }
                List<Object> key = StrataConnectUtil.keyFromKafkaKey(cfg.keyFields(), rec.key());
                Map<String, Object> op = new LinkedHashMap<>();
                op.put("op", "delete");
                op.put("key", key);
                ops.add(op);
                coordTokens.add(coord);
                continue;
            }
            Object doc = StrataConnectUtil.topLevelValueToJson(rec.value());
            if (!(doc instanceof Map<?, ?>)) {
                throw new IllegalArgumentException(
                        "Kafka record value must decode to a JSON object (use null value for tombstones)");
            }
            List<Object> key = StrataConnectUtil.resolveTupleKey(cfg.keyFields(), rec.key(), doc);
            Map<String, Object> op = new LinkedHashMap<>();
            op.put("op", "put");
            op.put("key", key);
            op.put("json", doc);
            if (cfg.ttlSeconds() > 0L) {
                op.put("ttl_seconds", cfg.ttlSeconds());
            }
            ops.add(op);
            coordTokens.add(coord);
        }

        if (ops.isEmpty()) {
            return;
        }
        Map<String, String> ksRef = Map.of("namespace", cfg.namespace(), "keyspace", cfg.keyspace());
        try {
            dispatchChunked(c, ksRef, ops, coordTokens);
        } catch (StrataException e) {
            throw StrataConnectUtil.wrapStrataException(e);
        }
    }

    private void dispatchChunked(
            StrataClient c,
            Map<String, String> ksRef,
            List<Map<String, Object>> ops,
            List<String> coordTokens) {
        List<Map<String, Object>> chunkOps = new ArrayList<>();
        List<String> chunkCoords = new ArrayList<>();
        int chunkBytes = 0;

        for (int i = 0; i < ops.size(); i++) {
            Map<String, Object> op = ops.get(i);
            String coord = coordTokens.get(i);
            int opBytes = MiniJson.stringify(op).getBytes(StandardCharsets.UTF_8).length + 1;
            if (!chunkOps.isEmpty()
                    && (chunkOps.size() >= MAX_BATCH_OPS || chunkBytes + opBytes > MAX_BATCH_BYTES)) {
                dispatchChunk(c, ksRef, chunkOps, chunkCoords);
                chunkOps.clear();
                chunkCoords.clear();
                chunkBytes = 0;
            }
            chunkOps.add(op);
            chunkCoords.add(coord);
            chunkBytes += opBytes;
        }
        if (!chunkOps.isEmpty()) {
            dispatchChunk(c, ksRef, chunkOps, chunkCoords);
        }
    }

    private void dispatchChunk(
            StrataClient c,
            Map<String, String> ksRef,
            List<Map<String, Object>> chunkOps,
            List<String> chunkCoords) {
        if (chunkOps.size() == 1) {
            dispatchSingle(c, ksRef, chunkOps.get(0), singleIdempotencyKey(chunkCoords.get(0)));
            return;
        }
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("keyspace", ksRef);
        req.put("ops", List.copyOf(chunkOps));
        req.put("idempotency_key", batchIdempotencyKey(chunkCoords));
        try {
            c.batch(req);
        } catch (StrataException e) {
            if (!shouldFallbackToSingle(e)) {
                throw e;
            }
            for (int i = 0; i < chunkOps.size(); i++) {
                dispatchSingle(c, ksRef, chunkOps.get(i), singleIdempotencyKey(chunkCoords.get(i)));
            }
        }
    }

    private static boolean shouldFallbackToSingle(StrataException e) {
        if (e.outcomeUnknown()) {
            return false;
        }
        String kind = e.kind();
        if ("LimitExceeded".equals(kind) || "Moved".equals(kind) || "NotOwner".equals(kind)) {
            return true;
        }
        if ("InvalidArgument".equals(kind) || "Timeout".equals(kind)) {
            return mentionsBatchScope(e);
        }
        return false;
    }

    private static boolean mentionsBatchScope(StrataException e) {
        String combined =
                ((e.reason() == null ? "" : e.reason())
                                + " "
                                + (e.getMessage() == null ? "" : e.getMessage()))
                        .toLowerCase(Locale.ROOT);
        return combined.contains("partition")
                || combined.contains("group")
                || combined.contains("batch")
                || combined.contains("moved")
                || combined.contains("not owner")
                || combined.contains("limit");
    }

    private void dispatchSingle(
            StrataClient c, Map<String, String> ksRef, Map<String, Object> op, String idemKey) {
        if ("delete".equals(op.get("op"))) {
            Map<String, Object> req = new LinkedHashMap<>();
            req.put("keyspace", ksRef);
            req.put("key", op.get("key"));
            req.put("idempotency_key", idemKey);
            c.delete(req);
            return;
        }
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("keyspace", ksRef);
        req.put("key", op.get("key"));
        req.put("json", op.get("json"));
        req.put("idempotency_key", idemKey);
        if (op.containsKey("ttl_seconds")) {
            req.put("ttl_seconds", op.get("ttl_seconds"));
        }
        c.put(req);
    }

    private static String recordCoordinate(SinkRecord rec) {
        String origTopic =
                rec.originalTopic() != null
                        ? rec.originalTopic()
                        : (rec.topic() == null ? "" : rec.topic());
        Integer origPart =
                rec.originalKafkaPartition() != null
                        ? rec.originalKafkaPartition()
                        : rec.kafkaPartition();
        return origTopic + ":" + origPart + ":" + rec.originalKafkaOffset();
    }

    static String singleIdempotencyKey(String coord) {
        String raw = "kafka:" + coord;
        byte[] utf8 = raw.getBytes(StandardCharsets.UTF_8);
        if (utf8.length <= MAX_IDEMPOTENCY_KEY_BYTES && !hasControlChar(raw)) {
            return raw;
        }
        return "kafka-op-" + sha256Hex16(List.of(coord));
    }

    private static boolean hasControlChar(String s) {
        return s.codePoints().anyMatch(Character::isISOControl);
    }

    private static String batchIdempotencyKey(List<String> coordTokens) {
        return "kafka-batch-" + sha256Hex16(coordTokens);
    }

    private static String sha256Hex16(List<String> tokens) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            for (String token : tokens) {
                byte[] b = token.getBytes(StandardCharsets.UTF_8);
                md.update((byte) (b.length >>> 24));
                md.update((byte) (b.length >>> 16));
                md.update((byte) (b.length >>> 8));
                md.update((byte) b.length);
                md.update(b);
            }
            byte[] digest = md.digest();
            return HexFormat.of().formatHex(digest, 0, 16);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }

    @Override
    public void stop() {
        StrataClient c = this.client;
        this.client = null;
        if (c != null) {
            c.close();
        }
    }
}
