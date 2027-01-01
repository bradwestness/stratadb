package io.stratadb.connect;

import static io.stratadb.connect.TestHttpSupport.assertEq;
import static io.stratadb.connect.TestHttpSupport.baseUrl;
import static io.stratadb.connect.TestHttpSupport.readJson;
import static io.stratadb.connect.TestHttpSupport.startServer;
import static io.stratadb.connect.TestHttpSupport.writeJson;
import static io.stratadb.connect.TestHttpSupport.writeJsonStatus;

import com.sun.net.httpserver.HttpServer;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.sink.SinkRecord;

/** Regression tests for SinkTask value/key conversion, chunking, fallback, and error wrapping. */
final class StrataKafkaConnectSinkRegressionTest {
    private StrataKafkaConnectSinkRegressionTest() {}

    static void runAll() throws Exception {
        testConnectValuePreservesNestedStringsBytesDatesAndRejectsNonFinite();
        testKeyExtractionTombstonesAndNonNullBlankValues();
        testSinkBatchChunkingAndLongTopicIdempotencyKey();
        testSinkFallbackOnCrossGroupAndMovedButNotAmbiguousUnavailable();
        testSinkTransientVsPermanentExceptionWrapping();
        testBinaryKeysAndStrictUtf8Payloads();
        testSmtMultiTopicRoutingPreservesOriginalIdempotencyKey();
        testExcessiveNestingDepthRejectedCleanly();
    }

    @SuppressWarnings("unchecked")
    private static void testConnectValuePreservesNestedStringsBytesDatesAndRejectsNonFinite() {
        Schema schema =
                SchemaBuilder.struct()
                        .field("zip", Schema.STRING_SCHEMA)
                        .field("order_id", Schema.STRING_SCHEMA)
                        .field("flag", Schema.STRING_SCHEMA)
                        .field("notes", Schema.STRING_SCHEMA)
                        .field("raw_json", Schema.STRING_SCHEMA)
                        .field("raw_bytes", Schema.BYTES_SCHEMA)
                        .field("buf_bytes", Schema.BYTES_SCHEMA)
                        .build();
        byte[] bin = new byte[] {(byte) 0xFF, 0x00, 0x01, 0x7B};
        ByteBuffer buf = ByteBuffer.wrap(new byte[] {0x10, 0x20, 0x30});
        buf.position(1);
        Struct s =
                new Struct(schema)
                        .put("zip", "00123")
                        .put("order_id", "42")
                        .put("flag", "true")
                        .put("notes", "")
                        .put("raw_json", "{\"a\":1}")
                        .put("raw_bytes", bin)
                        .put("buf_bytes", buf);

        Map<String, Object> out = (Map<String, Object>) StrataConnectUtil.topLevelValueToJson(s);
        assertEq("00123", out.get("zip"), "leading-zero string preserved");
        assertEq("42", out.get("order_id"), "numeric string preserved as String");
        assertEq("true", out.get("flag"), "boolean-looking string preserved as String");
        assertEq("", out.get("notes"), "empty string preserved as empty String");
        assertEq("{\"a\":1}", out.get("raw_json"), "nested JSON string preserved verbatim");
        assertEq(Base64.getEncoder().encodeToString(bin), out.get("raw_bytes"), "byte[] base64");
        assertEq(
                Base64.getEncoder().encodeToString(new byte[] {0x20, 0x30}),
                out.get("buf_bytes"),
                "ByteBuffer base64");
        assertEq(1, buf.position(), "ByteBuffer position must not be mutated");
        assertEq(3, buf.limit(), "ByteBuffer limit must not be mutated");

        Instant ts = Instant.parse("2026-01-02T03:04:05Z");
        Map<String, Object> withDate =
                (Map<String, Object>) StrataConnectUtil.connectValueToJson(Map.of("created_at", Date.from(ts)));
        assertEq("2026-01-02T03:04:05Z", withDate.get("created_at"), "Date encoded as ISO-8601 UTC");

        assertThrowsIllegalArg(
                () -> StrataConnectUtil.connectValueToJson(Map.of("x", Double.NaN)),
                "Double.NaN rejected");
        assertThrowsIllegalArg(
                () -> StrataConnectUtil.connectValueToJson(Map.of("x", Float.POSITIVE_INFINITY)),
                "Float.POSITIVE_INFINITY rejected");
    }

    @SuppressWarnings("unchecked")
    private static void testKeyExtractionTombstonesAndNonNullBlankValues() throws Exception {
        // Scalar string keys must preserve leading zeros and literal "true"/"null" without NPE.
        assertEq(List.of("00123"), StrataConnectUtil.keyFromKafkaKey(List.of(), "00123"), "00123 key");
        assertEq(List.of("true"), StrataConnectUtil.keyFromKafkaKey(List.of(), "true"), "true key");
        assertEq(List.of("null"), StrataConnectUtil.keyFromKafkaKey(List.of(), "null"), "null key");
        assertEq(
                List.of("acme", "ord-1"),
                StrataConnectUtil.keyFromKafkaKey(List.of(), "[\"acme\",\"ord-1\"]"),
                "JSON array key");
        assertThrowsIllegalArg(
                () -> StrataConnectUtil.keyFromKafkaKey(List.of(), ""), "empty string key");
        assertThrowsIllegalArg(
                () -> StrataConnectUtil.keyFromKafkaKey(List.of(), "   "), "blank string key");
        assertThrowsIllegalArg(
                () -> StrataConnectUtil.keyFromKafkaKey(List.of(), new byte[0]), "empty byte[] key");
        assertThrowsIllegalArg(
                () -> StrataConnectUtil.keyFromKafkaKey(List.of(), "[\"a\",null]"), "null tuple element");

        // Unordered HashMap key respects configured strata.key.fields order.
        Map<String, Object> hashKey = new HashMap<>();
        hashKey.put("order_id", "00042");
        hashKey.put("tenant", "acme");
        assertEq(
                List.of("acme", "00042"),
                StrataConnectUtil.keyFromKafkaKey(List.of("tenant", "order_id"), hashKey),
                "HashMap tombstone key uses keyFields order");
        // Without keyFields, unordered HashMap is sorted deterministically by key name.
        assertEq(
                List.of("00042", "acme"),
                StrataConnectUtil.keyFromKafkaKey(List.of(), hashKey),
                "HashMap without keyFields sorted deterministically by field name");

        // Verify SinkTask tombstone respects keyFields and blank non-null payload throws instead of deleting.
        List<Map<String, Object>> deleteReqs = new CopyOnWriteArrayList<>();
        HttpServer srv = startServer(ex -> {
            if ("/strata.v1.StrataData/Delete".equals(ex.getRequestURI().getPath())) {
                deleteReqs.add(readJson(ex));
            }
            writeJson(ex, Map.of());
        });
        try {
            StrataSinkTask sink = new StrataSinkTask();
            sink.start(
                    Map.of(
                            "strata.endpoint", baseUrl(srv),
                            "strata.key.fields", "tenant,order_id",
                            "strata.delete.on.null", "true"));

            // Real tombstone (value == null) with HashMap key deletes ["acme", "00042"].
            sink.put(List.of(new SinkRecord("orders", 0, null, hashKey, null, null, 1L)));
            assertEq(1, deleteReqs.size(), "tombstone delete count");
            assertEq(List.of("acme", "00042"), deleteReqs.get(0).get("key"), "tombstone key order");

            // Blank non-null value must throw IllegalArgumentException and NEVER issue Delete.
            assertThrowsIllegalArg(
                    () -> sink.put(List.of(new SinkRecord("orders", 0, null, hashKey, Schema.STRING_SCHEMA, "   ", 2L))),
                    "blank value rejected instead of deleting");
            assertThrowsIllegalArg(
                    () -> sink.put(List.of(new SinkRecord("orders", 0, null, hashKey, Schema.STRING_SCHEMA, "null", 3L))),
                    "JSON null value rejected instead of deleting");
            assertEq(1, deleteReqs.size(), "no extra deletes issued for blank/null-text values");
            sink.stop();
        } finally {
            srv.stop(0);
        }
    }

    @SuppressWarnings("unchecked")
    private static void testSinkBatchChunkingAndLongTopicIdempotencyKey() throws Exception {
        List<Map<String, Object>> batchReqs = new CopyOnWriteArrayList<>();
        List<Map<String, Object>> putReqs = new CopyOnWriteArrayList<>();
        HttpServer srv = startServer(ex -> {
            Map<String, Object> body = readJson(ex);
            if ("/strata.v1.StrataData/Batch".equals(ex.getRequestURI().getPath())) {
                batchReqs.add(body);
                writeJson(ex, Map.of("results", List.of()));
            } else if ("/strata.v1.StrataData/Put".equals(ex.getRequestURI().getPath())) {
                putReqs.add(body);
                writeJson(ex, Map.of());
            } else {
                writeJson(ex, Map.of());
            }
        });
        try {
            StrataSinkTask sink = new StrataSinkTask();
            sink.start(Map.of("strata.endpoint", baseUrl(srv)));

            // 300 records -> chunked into 256 + 44 ops.
            List<SinkRecord> recs = new ArrayList<>(300);
            for (int i = 0; i < 300; i++) {
                recs.add(
                        new SinkRecord(
                                "orders",
                                0,
                                Schema.STRING_SCHEMA,
                                "k-" + i,
                                Schema.STRING_SCHEMA,
                                "{\"i\":" + i + "}",
                                i));
            }
            sink.put(recs);
            assertEq(2, batchReqs.size(), "300 ops split into 2 batches");
            assertEq(256, ((List<?>) batchReqs.get(0).get("ops")).size(), "batch 1 has 256 ops");
            assertEq(44, ((List<?>) batchReqs.get(1).get("ops")).size(), "batch 2 has 44 ops");

            // Single record on a 150-char Kafka topic -> bounded <= 128-byte idempotency_key.
            String longTopic = "org.enterprise.events." + "x".repeat(130);
            sink.put(
                    List.of(
                            new SinkRecord(
                                    longTopic,
                                    0,
                                    Schema.STRING_SCHEMA,
                                    "k-long",
                                    Schema.STRING_SCHEMA,
                                    "{\"ok\":true}",
                                    42L)));
            assertEq(1, putReqs.size(), "single put count");
            String idem = StrataConnectUtil.asString(putReqs.get(0).get("idempotency_key"));
            int len = idem.getBytes(StandardCharsets.UTF_8).length;
            if (len == 0 || len > StrataSinkTask.MAX_IDEMPOTENCY_KEY_BYTES || !idem.startsWith("kafka-op-")) {
                throw new AssertionError("expected hashed <=128B single idempotency_key, got: " + idem);
            }

            // Byte-budget chunking: 3 ops of ~900 KB each must split into multiple chunks <= 2 MiB.
            batchReqs.clear();
            putReqs.clear();
            String bigBody = "{\"blob\":\"" + "a".repeat(900_000) + "\"}";
            sink.put(
                    List.of(
                            new SinkRecord("big", 0, Schema.STRING_SCHEMA, "b0", Schema.STRING_SCHEMA, bigBody, 0L),
                            new SinkRecord("big", 0, Schema.STRING_SCHEMA, "b1", Schema.STRING_SCHEMA, bigBody, 1L),
                            new SinkRecord("big", 0, Schema.STRING_SCHEMA, "b2", Schema.STRING_SCHEMA, bigBody, 2L)));
            assertEq(1, batchReqs.size(), "first 2x900KB fit in 1 batch");
            assertEq(2, ((List<?>) batchReqs.get(0).get("ops")).size(), "batch has 2 big ops");
            assertEq(1, putReqs.size(), "3rd 900KB op dispatched in next single-op chunk");
            sink.stop();
        } finally {
            srv.stop(0);
        }
    }

    private static void testSinkFallbackOnCrossGroupAndMovedButNotAmbiguousUnavailable()
            throws Exception {
        AtomicInteger batchFailureMode = new AtomicInteger(1); // 1=CrossGroup, 2=Moved, 3=503
        List<Map<String, Object>> putReqs = new CopyOnWriteArrayList<>();
        HttpServer srv = startServer(ex -> {
            Map<String, Object> body = readJson(ex);
            String path = ex.getRequestURI().getPath();
            if ("/strata.v1.StrataData/Batch".equals(path)) {
                int mode = batchFailureMode.get();
                if (mode == 1) {
                    writeJsonStatus(
                            ex,
                            400,
                            Map.of(
                                    "message", "batch spans multiple transaction groups",
                                    "reason", "LIMIT_EXCEEDED"));
                } else if (mode == 2) {
                    writeJsonStatus(
                            ex,
                            409,
                            Map.of(
                                    "message", "batch keys span outside partition p0",
                                    "reason", "MOVED",
                                    "moved", Map.of("routing_version", 2)));
                } else {
                    writeJsonStatus(ex, 503, Map.of("message", "temporarily unavailable", "reason", "UNAVAILABLE"));
                }
            } else if ("/strata.v1.StrataData/Put".equals(path)) {
                putReqs.add(body);
                writeJson(ex, Map.of());
            } else {
                writeJson(ex, Map.of());
            }
        });
        try {
            StrataSinkTask sink = new StrataSinkTask();
            sink.start(
                    Map.of(
                            "strata.endpoint", baseUrl(srv),
                            "strata.max.retries", "0",
                            "strata.timeout.ms", "1000"));
            List<SinkRecord> two =
                    List.of(
                            new SinkRecord("t", 0, Schema.STRING_SCHEMA, "[\"a\",\"1\"]", Schema.STRING_SCHEMA, "{\"v\":1}", 1L),
                            new SinkRecord("t", 0, Schema.STRING_SCHEMA, "[\"b\",\"2\"]", Schema.STRING_SCHEMA, "{\"v\":2}", 2L));

            // 1. CrossGroupBatch (LimitExceeded) -> fallback to 2 ordered Put RPCs.
            sink.put(two);
            assertEq(2, putReqs.size(), "CrossGroupBatch falls back to 2 Puts");
            assertEq(List.of("a", "1"), putReqs.get(0).get("key"), "put 0 key order");
            assertEq(List.of("b", "2"), putReqs.get(1).get("key"), "put 1 key order");

            // 2. Cross-partition MOVED -> fallback to 2 ordered Put RPCs.
            putReqs.clear();
            batchFailureMode.set(2);
            sink.put(two);
            assertEq(2, putReqs.size(), "cross-partition MOVED falls back to 2 Puts");

            // 3. 503 Unavailable (ambiguous write) -> MUST NOT fall back; throws RetriableException.
            putReqs.clear();
            batchFailureMode.set(3);
            boolean sawRetriable = false;
            try {
                sink.put(two);
            } catch (RetriableException expected) {
                sawRetriable = true;
            }
            if (!sawRetriable) {
                throw new AssertionError("expected RetriableException on 503 Batch");
            }
            assertEq(0, putReqs.size(), "503 ambiguous batch must not fall back to single Puts");
            sink.stop();
        } finally {
            srv.stop(0);
        }
    }

    private static void testSinkTransientVsPermanentExceptionWrapping() throws Exception {
        AtomicInteger status = new AtomicInteger(429);
        HttpServer srv = startServer(ex -> {
            if (status.get() == 429) {
                writeJsonStatus(ex, 429, Map.of("message", "rate limited", "reason", "RATE_LIMITED"));
            } else {
                writeJsonStatus(ex, 403, Map.of("message", "forbidden", "reason", "PERMISSION_DENIED"));
            }
        });
        try {
            StrataSinkTask sink = new StrataSinkTask();
            sink.start(
                    Map.of(
                            "strata.endpoint", baseUrl(srv),
                            "strata.max.retries", "0",
                            "strata.timeout.ms", "1000"));
            SinkRecord one =
                    new SinkRecord("t", 0, Schema.STRING_SCHEMA, "k1", Schema.STRING_SCHEMA, "{\"v\":1}", 1L);

            boolean sawRetriable = false;
            try {
                sink.put(List.of(one));
            } catch (RetriableException expected) {
                sawRetriable = true;
            }
            if (!sawRetriable) {
                throw new AssertionError("expected RetriableException on 429 RateLimited");
            }

            status.set(403);
            boolean sawPermanent = false;
            try {
                sink.put(List.of(one));
            } catch (RetriableException unexpected) {
                throw new AssertionError("403 PermissionDenied must NOT be RetriableException", unexpected);
            } catch (ConnectException expected) {
                sawPermanent = true;
            }
            if (!sawPermanent) {
                throw new AssertionError("expected non-retriable ConnectException on 403");
            }
            sink.stop();
        } finally {
            srv.stop(0);
        }
    }

    private static void testBinaryKeysAndStrictUtf8Payloads() {
        byte[] int128 = new byte[] {0x00, 0x00, 0x00, (byte) 0x80};
        byte[] int129 = new byte[] {0x00, 0x00, 0x00, (byte) 0x81};
        byte[] intZero = new byte[] {0x00, 0x00, 0x00, 0x00};
        byte[] badNoNul = new byte[] {(byte) 0xFF, (byte) 0xFE};
        List<Object> k128 = StrataConnectUtil.keyFromKafkaKey(List.of(), int128);
        List<Object> k129 = StrataConnectUtil.keyFromKafkaKey(List.of(), int129);
        assertEq(List.of(Map.of("$bytes", "00000080")), k128, "binary 128 key uses $bytes");
        assertEq(List.of(Map.of("$bytes", "00000081")), k129, "binary 129 key uses $bytes");
        if (k128.equals(k129)) {
            throw new AssertionError("distinct binary keys must never collide");
        }
        assertEq(
                List.of(Map.of("$bytes", "00000000")),
                StrataConnectUtil.keyFromKafkaKey(List.of(), intZero),
                "NUL-padded binary key uses $bytes");
        assertEq(
                List.of(Map.of("$bytes", "fffe")),
                StrataConnectUtil.keyFromKafkaKey(List.of(), badNoNul),
                "invalid UTF-8 without NUL uses $bytes");

        ByteBuffer bufKey = ByteBuffer.wrap(new byte[] {0x11, (byte) 0xC3, 0x28});
        bufKey.position(1);
        assertEq(
                List.of(Map.of("$bytes", "c328")),
                StrataConnectUtil.keyFromKafkaKey(List.of(), bufKey),
                "ByteBuffer binary key uses $bytes");
        assertEq(1, bufKey.position(), "ByteBuffer key position preserved");
        assertEq(
                List.of("acme", "ord-1"),
                StrataConnectUtil.keyFromKafkaKey(
                        List.of(), "[\"acme\",\"ord-1\"]".getBytes(StandardCharsets.UTF_8)),
                "valid UTF-8 byte[] JSON key still decodes as tuple");

        byte[] latin1Json =
                new byte[] {'{', '"', 'n', '"', ':', '"', 'J', 'o', 's', (byte) 0xE9, '"', '}'};
        assertThrowsIllegalArg(
                () -> StrataConnectUtil.topLevelValueToJson(latin1Json),
                "malformed UTF-8 byte[] payload rejected");
        assertThrowsIllegalArg(
                () -> StrataConnectUtil.topLevelValueToJson(ByteBuffer.wrap(latin1Json)),
                "malformed UTF-8 ByteBuffer payload rejected");
    }

    private static void testSmtMultiTopicRoutingPreservesOriginalIdempotencyKey() throws Exception {
        List<Map<String, Object>> putReqs = new CopyOnWriteArrayList<>();
        HttpServer srv = startServer(ex -> {
            if ("/strata.v1.StrataData/Put".equals(ex.getRequestURI().getPath())) {
                putReqs.add(readJson(ex));
            }
            writeJson(ex, Map.of());
        });
        try {
            StrataSinkTask sink = new StrataSinkTask();
            sink.start(Map.of("strata.endpoint", baseUrl(srv)));
            SinkRecord us =
                    new SinkRecord(
                            "orders",
                            0,
                            Schema.STRING_SCHEMA,
                            "k-us",
                            Schema.STRING_SCHEMA,
                            "{\"region\":\"us\"}",
                            42L,
                            null,
                            null,
                            null,
                            "orders_us",
                            0,
                            42L);
            SinkRecord eu =
                    new SinkRecord(
                                    "orders_eu",
                                    0,
                                    Schema.STRING_SCHEMA,
                                    "k-eu",
                                    Schema.STRING_SCHEMA,
                                    "{\"region\":\"eu\"}",
                                    42L)
                            .newRecord(
                                    "orders",
                                    0,
                                    Schema.STRING_SCHEMA,
                                    "k-eu",
                                    Schema.STRING_SCHEMA,
                                    "{\"region\":\"eu\"}",
                                    null);
            sink.put(List.of(us));
            sink.put(List.of(eu));
            assertEq(2, putReqs.size(), "two single puts");
            assertEq("kafka:orders_us:0:42", putReqs.get(0).get("idempotency_key"), "us orig coord");
            assertEq("kafka:orders_eu:0:42", putReqs.get(1).get("idempotency_key"), "eu orig coord");
            sink.stop();
        } finally {
            srv.stop(0);
        }
    }

    private static void testExcessiveNestingDepthRejectedCleanly() {
        Map<String, Object> nested = Map.of("leaf", 1);
        for (int i = 0; i < StrataConnectUtil.MAX_NESTING_DEPTH + 10; i++) {
            nested = Map.of("next", nested);
        }
        final Map<String, Object> deep = nested;
        assertThrowsIllegalArg(
                () -> StrataConnectUtil.connectValueToJson(deep),
                "deeply nested map must be rejected without StackOverflowError");
    }

    private static void assertThrowsIllegalArg(Runnable action, String msg) {
        try {
            action.run();
        } catch (IllegalArgumentException expected) {
            return;
        }
        throw new AssertionError("expected IllegalArgumentException: " + msg);
    }
}
