package io.stratadb.connect;

import static io.stratadb.connect.TestHttpSupport.assertEq;
import static io.stratadb.connect.TestHttpSupport.baseUrl;
import static io.stratadb.connect.TestHttpSupport.readJson;
import static io.stratadb.connect.TestHttpSupport.startServer;
import static io.stratadb.connect.TestHttpSupport.writeJson;

import com.sun.net.httpserver.HttpServer;
import io.stratadb.client.MiniJson;
import io.stratadb.client.StrataClient;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.source.SourceRecord;

/** Offline mock-HTTP and live strata-node verification suite for StrataDB Kafka Connect plugins. */
public final class StrataKafkaConnectTest {
    public static void main(String[] args) throws Exception {
        testSourceConnectorPartitionDistribution();
        testSourceTaskMultiPageSnapshotHandoffAndCheckpoint();
        testSourceTaskExplicitEmptySafeCursors();
        testSourceTaskLatestAnchorsOnce();
        testSourceDeleteReasonNumericEnum();
        testSinkTaskBatchPutDeleteStructAndKeyFields();
        StrataKafkaConnectSourceRegressionTest.runAll();
        StrataKafkaConnectSinkRegressionTest.runAll();
        String liveUrl = System.getenv("STRATA_LIVE_TEST_URL");
        if (liveUrl != null && !liveUrl.isBlank()) {
            testLiveStrataNodeRoundTrip(liveUrl);
        }
        System.out.println("ALL KAFKA CONNECT TESTS PASSED");
    }

    private static void testSourceConnectorPartitionDistribution() throws Exception {
        HttpServer srv = startServer(ex -> {
            if ("/strata.v1.StrataAdmin/GetRouting".equals(ex.getRequestURI().getPath())) {
                writeJson(
                        ex,
                        Map.of(
                                "routing_version", 2,
                                "partitions",
                                        List.of(
                                                Map.of("partition_id", "p3", "sealed", false),
                                                Map.of("partition_id", "p1", "sealed", false),
                                                Map.of("partition_id", "p0", "sealed", true),
                                                Map.of("partition_id", "p2", "sealed", false),
                                                Map.of("partition_id", "p4", "sealed", false))));
            } else {
                writeJson(ex, Map.of());
            }
        });
        try {
            StrataSourceConnector conn = new StrataSourceConnector();
            conn.start(
                    Map.of(
                            "strata.endpoint", baseUrl(srv),
                            "strata.namespace", "storefront",
                            "strata.keyspace", "orders"));
            List<Map<String, String>> tasks = conn.taskConfigs(2);
            assertEq(2, tasks.size(), "expected 2 task configs");
            assertEq("p1,p2", tasks.get(0).get("strata.assigned.partitions"), "task 0 partitions");
            assertEq("p3,p4", tasks.get(1).get("strata.assigned.partitions"), "task 1 partitions");
            conn.stop();
        } finally {
            srv.stop(0);
        }
    }

    @SuppressWarnings("unchecked")
    private static void testSourceTaskMultiPageSnapshotHandoffAndCheckpoint() throws Exception {
        List<Map<String, Object>> checkpoints = new CopyOnWriteArrayList<>();
        List<Map<String, Object>> subscribeReqs = new CopyOnWriteArrayList<>();
        AtomicInteger subCalls = new AtomicInteger();

        HttpServer srv = startServer(ex -> {
            Map<String, Object> body = readJson(ex);
            switch (ex.getRequestURI().getPath()) {
                case "/strata.v1.StrataAdmin/EnsureConsumer" -> writeJson(ex, Map.of("created", true));
                case "/strata.v1.StrataFeed/GetCheckpoints" -> writeJson(ex, Map.of("cursors", List.of()));
                case "/strata.v1.StrataData/Snapshot" -> {
                    String resume = StrataConnectUtil.asString(body.get("resume_after"));
                    if (resume.isEmpty()) {
                        writeJson(
                                ex,
                                Map.of(
                                        "documents",
                                                List.of(
                                                        Map.of(
                                                                "key", List.of("acme", "ord-1"),
                                                                "json", Map.of("total", 10),
                                                                "version", Map.of("epoch", 1, "position", 2),
                                                                "updated_at_micros", 1_000_000L)),
                                        "snapshot_position", Map.of("epoch", 1, "position", 2),
                                        "resume_after", "aabb",
                                        "done", false));
                    } else {
                        writeJson(
                                ex,
                                Map.of(
                                        "documents",
                                                List.of(
                                                        Map.of(
                                                                "key", List.of("acme", "ord-2"),
                                                                "json", Map.of("total", 20),
                                                                "version", Map.of("epoch", 1, "position", 5),
                                                                "updated_at_micros", 2_000_000L)),
                                        "snapshot_position", Map.of("epoch", 1, "position", 5),
                                        "done", true));
                    }
                }
                case "/strata.v1.StrataFeed/Subscribe" -> {
                    subscribeReqs.add(body);
                    if (subCalls.incrementAndGet() == 1) {
                        writeJson(
                                ex,
                                Map.of(
                                        "items",
                                                List.of(
                                                        Map.of(
                                                                "type", "change",
                                                                "cursor",
                                                                        Map.of(
                                                                                "partition_id", "p0",
                                                                                "epoch", 1,
                                                                                "position", 3),
                                                                "key", List.of("acme", "ord-3"),
                                                                "committed_at_micros", 3_000_000L,
                                                                "kind", "upsert",
                                                                "payload",
                                                                        Map.of(
                                                                                "new_json",
                                                                                Map.of("total", 30)))),
                                        "safe_cursors",
                                                List.of(Map.of("partition_id", "p0", "epoch", 1, "position", 3))));
                    } else {
                        writeJson(ex, Map.of("items", List.of()));
                    }
                }
                case "/strata.v1.StrataFeed/Checkpoint" -> {
                    checkpoints.add(body);
                    writeJson(ex, Map.of("updated", true));
                }
                default -> writeJson(ex, Map.of());
            }
        });

        try {
            StrataSourceTask task = new StrataSourceTask();
            task.start(
                    Map.of(
                            "strata.endpoint", baseUrl(srv),
                            "strata.namespace", "storefront",
                            "strata.keyspace", "orders",
                            "strata.consumer.group", "kc_multi_page",
                            "strata.assigned.partitions", "p0",
                            "strata.poll.interval.ms", "15"));

            // Page 1 (done=false): no checkpoint yet.
            List<SourceRecord> p1 = task.poll();
            assertEq(1, p1.size(), "page 1 size");
            assertEq("strata.storefront.orders", p1.get(0).topic(), "topic name");
            assertEq("[\"acme\",\"ord-1\"]", p1.get(0).key(), "page 1 key");
            task.commitRecord(p1.get(0), null);
            task.commit();
            assertEq(0, checkpoints.size(), "page 1 must not checkpoint before snapshot done");

            // Page 2 (done=true): must commit PAGE-1 snapshot cut position (2), NOT page-2 (5)!
            List<SourceRecord> p2 = task.poll();
            assertEq(1, p2.size(), "page 2 size");
            task.commitRecord(p2.get(0), null);
            task.commit();
            assertEq(1, checkpoints.size(), "snapshot completion checkpoint count");
            List<Map<String, Object>> cp1Cursors = (List<Map<String, Object>>) checkpoints.get(0).get("cursors");
            assertEq(2L, StrataConnectUtil.toLong(cp1Cursors.get(0).get("position")), "must commit page-1 cut pos=2");

            // Live Subscribe poll: must resume from cursor pos=2 and deliver ord-3 at pos=3.
            List<SourceRecord> live = task.poll();
            assertEq(1, live.size(), "live subscribe batch size");
            Map<String, Object> env = (Map<String, Object>) MiniJson.parse((String) live.get(0).value());
            assertEq("upsert", env.get("op"), "live op");
            Map<String, Object> subCursor = (Map<String, Object>) subscribeReqs.get(0).get("cursor");
            assertEq(2L, StrataConnectUtil.toLong(subCursor.get("position")), "subscribe starts from page-1 cut");

            task.commitRecord(live.get(0), null);
            task.commit();
            assertEq(2, checkpoints.size(), "live checkpoint count");
            List<Map<String, Object>> cp2Cursors = (List<Map<String, Object>>) checkpoints.get(1).get("cursors");
            assertEq(3L, StrataConnectUtil.toLong(cp2Cursors.get(0).get("position")), "live checkpoint pos=3");

            task.stop();
        } finally {
            srv.stop(0);
        }
    }

    private static void testSourceTaskExplicitEmptySafeCursors() throws Exception {
        List<Map<String, Object>> checkpoints = new CopyOnWriteArrayList<>();
        HttpServer srv = startServer(ex -> {
            switch (ex.getRequestURI().getPath()) {
                case "/strata.v1.StrataAdmin/EnsureConsumer" -> writeJson(ex, Map.of("created", true));
                case "/strata.v1.StrataFeed/GetCheckpoints" -> writeJson(ex, Map.of("cursors", List.of()));
                case "/strata.v1.StrataFeed/Subscribe" ->
                        writeJson(
                                ex,
                                Map.of(
                                        "items",
                                                List.of(
                                                        Map.of(
                                                                "type", "change",
                                                                "cursor",
                                                                        Map.of(
                                                                                "partition_id", "p0",
                                                                                "epoch", 1,
                                                                                "position", 7),
                                                                "key", List.of("k1"),
                                                                "kind", "upsert",
                                                                "payload", Map.of("new_json", Map.of("x", 1)))),
                                        "safe_cursors", List.of()));
                case "/strata.v1.StrataFeed/Checkpoint" -> {
                    checkpoints.add(readJson(ex));
                    writeJson(ex, Map.of("updated", true));
                }
                default -> writeJson(ex, Map.of());
            }
        });
        try {
            StrataSourceTask task = new StrataSourceTask();
            task.start(
                    Map.of(
                            "strata.endpoint", baseUrl(srv),
                            "strata.consumer.group", "kc_empty_safe",
                            "strata.start.mode", "earliest",
                            "strata.assigned.partitions", "p0",
                            "strata.poll.interval.ms", "15"));
            List<SourceRecord> batch = task.poll();
            assertEq(1, batch.size(), "emitted record count");
            task.commitRecord(batch.get(0), null);
            task.commit();
            assertEq(0, checkpoints.size(), "explicit empty safe_cursors must not advance checkpoint");
            task.stop();
        } finally {
            srv.stop(0);
        }
    }

    private static void testSourceTaskLatestAnchorsOnce() throws Exception {
        AtomicInteger snapCalls = new AtomicInteger();
        List<Map<String, Object>> subscribeReqs = new CopyOnWriteArrayList<>();
        HttpServer srv = startServer(ex -> {
            Map<String, Object> body = readJson(ex);
            switch (ex.getRequestURI().getPath()) {
                case "/strata.v1.StrataAdmin/EnsureConsumer" -> writeJson(ex, Map.of("created", true));
                case "/strata.v1.StrataFeed/GetCheckpoints" -> writeJson(ex, Map.of("cursors", List.of()));
                case "/strata.v1.StrataData/Snapshot" -> {
                    snapCalls.incrementAndGet();
                    writeJson(
                            ex,
                            Map.of(
                                    "documents", List.of(),
                                    "snapshot_position", Map.of("epoch", 1, "position", 10),
                                    "done", true));
                }
                case "/strata.v1.StrataFeed/Checkpoint" -> writeJson(ex, Map.of("updated", true));
                case "/strata.v1.StrataFeed/Subscribe" -> {
                    subscribeReqs.add(body);
                    writeJson(ex, Map.of("items", List.of()));
                }
                default -> writeJson(ex, Map.of());
            }
        });
        try {
            StrataSourceTask task = new StrataSourceTask();
            task.start(
                    Map.of(
                            "strata.endpoint", baseUrl(srv),
                            "strata.consumer.group", "kc_latest",
                            "strata.start.mode", "latest",
                            "strata.assigned.partitions", "p0",
                            "strata.poll.interval.ms", "15"));
            task.poll();
            task.poll();
            assertEq(1, snapCalls.get(), "latest must anchor exactly once");
            assertEq(2, subscribeReqs.size(), "two idle subscribe polls");
            for (Map<String, Object> req : subscribeReqs) {
                if (Boolean.TRUE.equals(req.get("from_latest"))) {
                    throw new AssertionError("subscribe must not re-issue from_latest after anchor");
                }
            }
            task.stop();
        } finally {
            srv.stop(0);
        }
    }

    @SuppressWarnings("unchecked")
    private static void testSourceDeleteReasonNumericEnum() {
        StrataConnectorConfig cfg = new StrataConnectorConfig(StrataConnectorConfig.sourceConfigDef(), Map.of());
        Map<String, Object> offset = Map.of("snapshot_done", true, "epoch", 1L, "position", 9L);
        for (Object[] c : new Object[][] {{1L, "explicit"}, {2L, "expired"}, {3L, "evicted"}, {0L, ""}, {7L, "7"}, {"DELETE_REASON_EXPIRED", "expired"}}) {
            Map<String, Object> change = Map.of(
                    "type", "change",
                    "cursor", Map.of("partition_id", "p0", "epoch", 1L, "position", 9L),
                    "key", List.of("k1"),
                    "committed_at_micros", 1_000_000L,
                    "kind", "delete",
                    "payload", Map.of("old_json", Map.of("v", 1), "reason", c[0]));
            SourceRecord rec = StrataSourceRecordBuilder.fromSubscribeChange(cfg, "p0", change, offset);
            Map<String, Object> env = (Map<String, Object>) MiniJson.parse((String) rec.value());
            String expected = (String) c[1];
            assertEq(expected, env.get("delete_reason"), "envelope delete_reason for " + c[0]);
            var hdr = rec.headers().lastWithName("strata.delete_reason");
            assertEq(expected.isEmpty() ? null : expected, hdr == null ? null : hdr.value(), "header delete_reason for " + c[0]);
        }
    }

    @SuppressWarnings("unchecked")
    private static void testSinkTaskBatchPutDeleteStructAndKeyFields() throws Exception {
        List<Map<String, Object>> batchReqs = new CopyOnWriteArrayList<>();
        HttpServer srv = startServer(ex -> {
            Map<String, Object> body = readJson(ex);
            if ("/strata.v1.StrataData/Batch".equals(ex.getRequestURI().getPath())) {
                batchReqs.add(body);
                writeJson(ex, Map.of("results", List.of()));
            } else {
                writeJson(ex, Map.of());
            }
        });
        try {
            StrataSinkTask sink = new StrataSinkTask();
            sink.start(
                    Map.of(
                            "strata.endpoint", baseUrl(srv),
                            "strata.namespace", "storefront",
                            "strata.keyspace", "orders",
                            "strata.key.fields", "tenant,meta.id",
                            "strata.delete.on.null", "true",
                            "strata.ttl.seconds", "3600"));

            Schema metaSchema = SchemaBuilder.struct().field("id", Schema.STRING_SCHEMA).build();
            Schema valSchema =
                    SchemaBuilder.struct()
                            .field("tenant", Schema.STRING_SCHEMA)
                            .field("meta", metaSchema)
                            .field("amount", Schema.INT64_SCHEMA)
                            .build();
            Struct meta = new Struct(metaSchema).put("id", "ord-2");
            Struct structVal =
                    new Struct(valSchema).put("tenant", "acme").put("meta", meta).put("amount", 88L);

            SinkRecord r1 =
                    new SinkRecord(
                            "orders",
                            0,
                            Schema.STRING_SCHEMA,
                            "ignored",
                            Schema.STRING_SCHEMA,
                            "{\"tenant\":\"acme\",\"meta\":{\"id\":\"ord-1\"},\"amount\":42}",
                            10L);
            SinkRecord r2 =
                    new SinkRecord("orders", 0, Schema.STRING_SCHEMA, "ignored", valSchema, structVal, 11L);
            SinkRecord r3 =
                    new SinkRecord(
                            "orders", 0, Schema.STRING_SCHEMA, "[\"acme\",\"ord-0\"]", null, null, 12L);

            sink.put(List.of(r1, r2, r3));
            assertEq(1, batchReqs.size(), "expected 1 Batch request");
            Map<String, Object> req = batchReqs.get(0);
            List<Map<String, Object>> ops = (List<Map<String, Object>>) req.get("ops");
            assertEq(3, ops.size(), "expected 3 batch ops");
            assertEq("put", ops.get(0).get("op"), "op0");
            assertEq(List.of("acme", "ord-1"), ops.get(0).get("key"), "op0 key");
            assertEq(3600L, StrataConnectUtil.toLong(ops.get(0).get("ttl_seconds")), "op0 ttl");
            assertEq("put", ops.get(1).get("op"), "op1 struct");
            assertEq(List.of("acme", "ord-2"), ops.get(1).get("key"), "op1 struct key");
            assertEq("delete", ops.get(2).get("op"), "op2 tombstone delete");
            assertEq(List.of("acme", "ord-0"), ops.get(2).get("key"), "op2 key");

            // Distinct offsets with identical payload must yield distinct batch idempotency keys.
            SinkRecord r4 =
                    new SinkRecord(
                            "orders",
                            0,
                            Schema.STRING_SCHEMA,
                            "ignored",
                            Schema.STRING_SCHEMA,
                            "{\"tenant\":\"acme\",\"meta\":{\"id\":\"ord-1\"},\"amount\":42}",
                            13L);
            SinkRecord r5 =
                    new SinkRecord("orders", 0, Schema.STRING_SCHEMA, "ignored", valSchema, structVal, 14L);
            sink.put(List.of(r4, r5));
            String idem1 = StrataConnectUtil.asString(batchReqs.get(0).get("idempotency_key"));
            String idem2 = StrataConnectUtil.asString(batchReqs.get(1).get("idempotency_key"));
            if (idem1.isEmpty() || idem1.equals(idem2)) {
                throw new AssertionError("expected distinct offset-scoped idempotency keys: " + idem1 + " vs " + idem2);
            }
            sink.stop();
        } finally {
            srv.stop(0);
        }
    }

    @SuppressWarnings("unchecked")
    private static void testLiveStrataNodeRoundTrip(String url) throws Exception {
        try (StrataClient client = new StrataClient(StrataClient.ClientOptions.of(url))) {
            client.put(
                    Map.of(
                            "key", List.of("kc-src", "order-42"),
                            "json", Map.of("order_id", "order-42", "total", 777)));

            StrataSourceTask source = new StrataSourceTask();
            source.start(
                    Map.of(
                            "strata.endpoint", url,
                            "strata.namespace", "default",
                            "strata.keyspace", "default",
                            "strata.consumer.group", "kc_live_test",
                            "strata.start.mode", "snapshot_handoff",
                            "strata.emit.envelope", "false",
                            "strata.poll.interval.ms", "25"));

            List<SourceRecord> emitted = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 5_000L;
            while (System.currentTimeMillis() < deadline && emitted.isEmpty()) {
                List<SourceRecord> batch = source.poll();
                if (batch != null) {
                    emitted.addAll(batch);
                }
            }
            if (emitted.isEmpty()) {
                throw new AssertionError("StrataSourceTask emitted no records from live strata-node");
            }
            for (SourceRecord rec : emitted) {
                source.commitRecord(rec, null);
            }
            source.commit();
            source.stop();

            StrataSinkTask sink = new StrataSinkTask();
            sink.start(
                    Map.of(
                            "strata.endpoint", url,
                            "strata.namespace", "default",
                            "strata.keyspace", "default"));
            List<SinkRecord> toSink = new ArrayList<>();
            long off = 0L;
            for (SourceRecord sr : emitted) {
                toSink.add(
                        new SinkRecord(
                                sr.topic(),
                                0,
                                Schema.STRING_SCHEMA,
                                "[\"kc-sink\",\"order-42\"]",
                                Schema.OPTIONAL_STRING_SCHEMA,
                                sr.value(),
                                off++));
            }
            sink.put(toSink);
            sink.stop();

            StrataClient.CallResult got = client.get(Map.of("key", List.of("kc-sink", "order-42")));
            Map<String, Object> doc = (Map<String, Object>) got.value().get("document");
            if (doc == null) {
                throw new AssertionError("expected kc-sink/order-42 document after SinkTask round-trip");
            }
            Map<String, Object> body = (Map<String, Object>) doc.get("json");
            assertEq(777L, StrataConnectUtil.toLong(body.get("total")), "live sink document total");
        }
    }
}
