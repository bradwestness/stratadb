package io.stratadb.connect;

import static io.stratadb.connect.TestHttpSupport.assertEq;
import static io.stratadb.connect.TestHttpSupport.baseUrl;
import static io.stratadb.connect.TestHttpSupport.readJson;
import static io.stratadb.connect.TestHttpSupport.startServer;
import static io.stratadb.connect.TestHttpSupport.writeJson;
import static io.stratadb.connect.TestHttpSupport.writeJsonStatus;

import com.sun.net.httpserver.HttpServer;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTaskContext;
import org.apache.kafka.connect.storage.OffsetStorageReader;

/** Regression tests for SourceTask ack ordering, snapshot offsets, shutdown safety, and errors. */
final class StrataKafkaConnectSourceRegressionTest {
    private StrataKafkaConnectSourceRegressionTest() {}

    static void runAll() throws Exception {
        testOutOfOrderCommitRecordHoldsCheckpointUntilAllPriorAcked();
        testMidPageSnapshotResumeUsesPerDocumentEncodedKeyAndFallback();
        testEmptyFinalSnapshotPageWaitsForPriorInFlightRecords();
        testGracefulStopDuringPollAndCommitDoesNotFailTask();
        testSourceTaskTransientVsPermanentExceptionWrapping();
        testConfigBoundsMatchServerLimits();
    }

    @SuppressWarnings("unchecked")
    private static void testOutOfOrderCommitRecordHoldsCheckpointUntilAllPriorAcked()
            throws Exception {
        List<Map<String, Object>> checkpoints = new CopyOnWriteArrayList<>();
        AtomicInteger subCalls = new AtomicInteger();
        HttpServer srv = startServer(ex -> {
            switch (ex.getRequestURI().getPath()) {
                case "/strata.v1.StrataAdmin/EnsureConsumer" -> writeJson(ex, Map.of("created", true));
                case "/strata.v1.StrataFeed/GetCheckpoints" -> writeJson(ex, Map.of("cursors", List.of()));
                case "/strata.v1.StrataFeed/Subscribe" -> {
                    int call = subCalls.incrementAndGet();
                    if (call == 1) {
                        writeJson(
                                ex,
                                Map.of(
                                        "items",
                                                List.of(
                                                        changeItem("p0", 11L, "k1"),
                                                        changeItem("p0", 12L, "k2")),
                                        "safe_cursors",
                                                List.of(Map.of("partition_id", "p0", "epoch", 1, "position", 12))));
                    } else if (call == 2) {
                        writeJson(
                                ex,
                                Map.of(
                                        "items", List.of(changeItem("p0", 13L, "k3")),
                                        "safe_cursors",
                                                List.of(Map.of("partition_id", "p0", "epoch", 1, "position", 13))));
                    } else {
                        writeJson(ex, Map.of("items", List.of()));
                    }
                }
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
                            "strata.consumer.group", "kc_ooo",
                            "strata.start.mode", "earliest",
                            "strata.assigned.partitions", "p0",
                            "strata.poll.interval.ms", "10"));
            List<SourceRecord> b1 = task.poll();
            assertEq(2, b1.size(), "batch 1 size");
            List<SourceRecord> b2 = task.poll();
            assertEq(1, b2.size(), "batch 2 size");

            // Ack last record of batch 1 AND batch 2 before batch 1's first record.
            task.commitRecord(b1.get(1), null);
            task.commitRecord(b2.get(0), null);
            task.commit();
            assertEq(0, checkpoints.size(), "must not checkpoint while b1[0] is unacknowledged");

            // Now ack b1[0]; FIFO drain should advance ready checkpoint all the way to pos=13.
            task.commitRecord(b1.get(0), null);
            task.commit();
            assertEq(1, checkpoints.size(), "checkpoint committed once head acked");
            List<Map<String, Object>> cursors =
                    (List<Map<String, Object>>) checkpoints.get(0).get("cursors");
            assertEq(13L, StrataConnectUtil.toLong(cursors.get(0).get("position")), "drained to pos=13");
            task.stop();
        } finally {
            srv.stop(0);
        }
    }

    private static void testMidPageSnapshotResumeUsesPerDocumentEncodedKeyAndFallback()
            throws Exception {
        List<String> requestedResumes = new CopyOnWriteArrayList<>();
        HttpServer srv = startServer(ex -> {
            Map<String, Object> body = readJson(ex);
            switch (ex.getRequestURI().getPath()) {
                case "/strata.v1.StrataAdmin/EnsureConsumer" -> writeJson(ex, Map.of("created", true));
                case "/strata.v1.StrataFeed/GetCheckpoints" -> writeJson(ex, Map.of("cursors", List.of()));
                case "/strata.v1.StrataData/Snapshot" -> {
                    String resume = StrataConnectUtil.asString(body.get("resume_after"));
                    requestedResumes.add(resume);
                    if (resume.isEmpty()) {
                        writeJson(
                                ex,
                                Map.of(
                                        "documents",
                                                List.of(
                                                        snapDoc("k1", "01", 2L),
                                                        snapDoc("k2", "02", 2L),
                                                        snapDoc("k3", "03", 2L)),
                                        "snapshot_position", Map.of("epoch", 1, "position", 10),
                                        "resume_after", "03",
                                        "done", false));
                    } else if ("01".equals(resume)) {
                        // Missing encoded_key on doc 0 to verify fallback to prevResume ("01"), not "99".
                        writeJson(
                                ex,
                                Map.of(
                                        "documents",
                                                List.of(
                                                        Map.of(
                                                                "key", List.of("k2"),
                                                                "json", Map.of("v", 2),
                                                                "version", Map.of("epoch", 1, "position", 2)),
                                                        Map.of(
                                                                "key", List.of("k3"),
                                                                "json", Map.of("v", 3),
                                                                "version", Map.of("epoch", 1, "position", 2))),
                                        "snapshot_position", Map.of("epoch", 1, "position", 15),
                                        "resume_after", "99",
                                        "done", true));
                    } else {
                        writeJson(
                                ex,
                                Map.of(
                                        "documents", List.of(),
                                        "snapshot_position", Map.of("epoch", 1, "position", 15),
                                        "done", true));
                    }
                }
                default -> writeJson(ex, Map.of());
            }
        });
        try {
            Map<String, String> props =
                    Map.of(
                            "strata.endpoint", baseUrl(srv),
                            "strata.namespace", "ns",
                            "strata.keyspace", "ks",
                            "strata.consumer.group", "kc_midpage",
                            "strata.assigned.partitions", "p0",
                            "strata.poll.interval.ms", "10");

            StrataSourceTask task1 = new StrataSourceTask();
            task1.start(props);
            List<SourceRecord> page1 = task1.poll();
            assertEq(3, page1.size(), "page 1 doc count");
            assertEq("01", page1.get(0).sourceOffset().get("resume_after"), "doc 0 offset uses own encoded_key");
            assertEq("02", page1.get(1).sourceOffset().get("resume_after"), "doc 1 offset uses own encoded_key");
            assertEq("03", page1.get(2).sourceOffset().get("resume_after"), "doc 2 offset uses page resume_after");
            assertEq(Boolean.FALSE, page1.get(0).sourceOffset().get("snapshot_done"), "doc 0 snapshot_done=false");

            // Simulate crash right after committing doc 0's offset to Kafka Connect offset store.
            Map<String, Object> committedKafkaOffset = new LinkedHashMap<>(page1.get(0).sourceOffset());
            Map<String, String> sp = new LinkedHashMap<>();
            sp.put("namespace", "ns");
            sp.put("keyspace", "ks");
            sp.put("partition_id", "p0");
            task1.stop();

            StrataSourceTask task2 = new StrataSourceTask();
            task2.initialize(contextWithOffset(sp, committedKafkaOffset));
            task2.start(props);
            List<SourceRecord> resumedPage = task2.poll();
            assertEq(2, resumedPage.size(), "resumed page emits k2 and k3 without skipping");
            assertEq("01", requestedResumes.get(1), "restarted snapshot resumed strictly after k1 (01)");
            assertEq(
                    "01",
                    resumedPage.get(0).sourceOffset().get("resume_after"),
                    "doc without encoded_key falls back to prevResume, never page-end nextResume");
            assertEq(Boolean.TRUE, resumedPage.get(1).sourceOffset().get("snapshot_done"), "final doc marks done");
            assertEq(
                    10L,
                    StrataConnectUtil.toLong(resumedPage.get(1).sourceOffset().get("commit_position")),
                    "preserved page-1 cut across restart");
            task2.stop();
        } finally {
            srv.stop(0);
        }
    }

    @SuppressWarnings("unchecked")
    private static void testEmptyFinalSnapshotPageWaitsForPriorInFlightRecords() throws Exception {
        List<Map<String, Object>> checkpoints = new CopyOnWriteArrayList<>();
        AtomicInteger snapCalls = new AtomicInteger();
        HttpServer srv = startServer(ex -> {
            switch (ex.getRequestURI().getPath()) {
                case "/strata.v1.StrataAdmin/EnsureConsumer" -> writeJson(ex, Map.of("created", true));
                case "/strata.v1.StrataFeed/GetCheckpoints" -> writeJson(ex, Map.of("cursors", List.of()));
                case "/strata.v1.StrataData/Snapshot" -> {
                    int n = snapCalls.incrementAndGet();
                    if (n == 1) {
                        writeJson(
                                ex,
                                Map.of(
                                        "documents", List.of(snapDoc("k1", "01", 10L)),
                                        "snapshot_position", Map.of("epoch", 1, "position", 10),
                                        "resume_after", "01",
                                        "done", false));
                    } else if (n == 2) {
                        writeJson(
                                ex,
                                Map.of(
                                        "documents", List.of(),
                                        "snapshot_position", Map.of("epoch", 1, "position", 12),
                                        "done", true));
                    } else {
                        // Partition p1 is empty on page 1 (zero in-flight records).
                        writeJson(
                                ex,
                                Map.of(
                                        "documents", List.of(),
                                        "snapshot_position", Map.of("epoch", 1, "position", 5),
                                        "done", true));
                    }
                }
                case "/strata.v1.StrataFeed/Subscribe" -> writeJson(ex, Map.of("items", List.of()));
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
                            "strata.consumer.group", "kc_empty_final",
                            "strata.assigned.partitions", "p0",
                            "strata.poll.interval.ms", "10"));
            List<SourceRecord> page1 = task.poll();
            assertEq(1, page1.size(), "page 1 has 1 in-flight doc");

            // Page 2 is empty & done while page 1 is STILL unacknowledged.
            List<SourceRecord> page2 = task.poll();
            assertEq(null, page2, "empty final page yields null poll");
            task.commit();
            assertEq(
                    0,
                    checkpoints.size(),
                    "empty final page MUST NOT commit checkpoint while page 1 is unacked");

            // Once page 1 is acknowledged, checkpoint advances to page-1 cut (pos=10).
            task.commitRecord(page1.get(0), null);
            task.commit();
            assertEq(1, checkpoints.size(), "checkpoint committed once page 1 acked");
            List<Map<String, Object>> cursors =
                    (List<Map<String, Object>>) checkpoints.get(0).get("cursors");
            assertEq(10L, StrataConnectUtil.toLong(cursors.get(0).get("position")), "cut pos=10");
            task.stop();

            // Verify empty partition on page 1 (zero in-flight) commits immediately.
            checkpoints.clear();
            StrataSourceTask emptyTask = new StrataSourceTask();
            emptyTask.start(
                    Map.of(
                            "strata.endpoint", baseUrl(srv),
                            "strata.consumer.group", "kc_empty_p1",
                            "strata.assigned.partitions", "p1",
                            "strata.poll.interval.ms", "10"));
            emptyTask.poll();
            assertEq(1, checkpoints.size(), "empty partition on page 1 commits immediately");
            emptyTask.stop();
        } finally {
            srv.stop(0);
        }
    }

    private static void testGracefulStopDuringPollAndCommitDoesNotFailTask() throws Exception {
        CountDownLatch inPoll = new CountDownLatch(1);
        CountDownLatch releasePoll = new CountDownLatch(1);
        HttpServer srv = startServer(ex -> {
            switch (ex.getRequestURI().getPath()) {
                case "/strata.v1.StrataAdmin/EnsureConsumer" -> writeJson(ex, Map.of("created", true));
                case "/strata.v1.StrataFeed/GetCheckpoints" -> writeJson(ex, Map.of("cursors", List.of()));
                case "/strata.v1.StrataFeed/Subscribe" -> {
                    inPoll.countDown();
                    try {
                        releasePoll.await(3, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                    writeJsonStatus(ex, 503, Map.of("message", "shutting down", "reason", "UNAVAILABLE"));
                }
                default -> writeJson(ex, Map.of());
            }
        });
        try {
            StrataSourceTask task = new StrataSourceTask();
            task.start(
                    Map.of(
                            "strata.endpoint", baseUrl(srv),
                            "strata.consumer.group", "kc_stop",
                            "strata.start.mode", "earliest",
                            "strata.assigned.partitions", "p0",
                            "strata.max.retries", "2",
                            "strata.timeout.ms", "2000",
                            "strata.poll.interval.ms", "10"));
            AtomicReference<Throwable> pollErr = new AtomicReference<>();
            AtomicReference<List<SourceRecord>> pollResult = new AtomicReference<>();
            Thread poller =
                    new Thread(
                            () -> {
                                try {
                                    pollResult.set(task.poll());
                                } catch (Throwable t) {
                                    pollErr.set(t);
                                }
                            });
            poller.start();
            if (!inPoll.await(3, TimeUnit.SECONDS)) {
                throw new AssertionError("poll never reached Subscribe RPC");
            }
            task.stop();
            task.commit(); // Concurrent/post-stop commit must not throw CLIENT_CLOSED.
            releasePoll.countDown();
            poller.join(3_000L);
            if (poller.isAlive()) {
                throw new AssertionError("poller thread did not terminate after stop()");
            }
            if (pollErr.get() != null) {
                throw new AssertionError("poll() threw during graceful stop()", pollErr.get());
            }
            assertEq(null, pollResult.get(), "poll() returns null on graceful stop()");
        } finally {
            releasePoll.countDown();
            srv.stop(0);
        }
    }

    private static void testSourceTaskTransientVsPermanentExceptionWrapping() throws Exception {
        AtomicInteger mode = new AtomicInteger(503);
        HttpServer srv = startServer(ex -> {
            switch (ex.getRequestURI().getPath()) {
                case "/strata.v1.StrataAdmin/EnsureConsumer" -> writeJson(ex, Map.of("created", true));
                case "/strata.v1.StrataFeed/GetCheckpoints" -> writeJson(ex, Map.of("cursors", List.of()));
                case "/strata.v1.StrataFeed/Subscribe" -> {
                    int status = mode.get();
                    if (status == 503) {
                        writeJsonStatus(ex, 503, Map.of("message", "cluster election", "reason", "UNAVAILABLE"));
                    } else {
                        writeJsonStatus(ex, 401, Map.of("message", "bad token", "reason", "UNAUTHENTICATED"));
                    }
                }
                default -> writeJson(ex, Map.of());
            }
        });
        try {
            StrataSourceTask task = new StrataSourceTask();
            task.start(
                    Map.of(
                            "strata.endpoint", baseUrl(srv),
                            "strata.consumer.group", "kc_err",
                            "strata.start.mode", "earliest",
                            "strata.assigned.partitions", "p0",
                            "strata.max.retries", "0",
                            "strata.timeout.ms", "1000"));
            boolean sawRetriable = false;
            try {
                task.poll();
            } catch (RetriableException expected) {
                sawRetriable = true;
            }
            if (!sawRetriable) {
                throw new AssertionError("expected RetriableException on 503 Unavailable");
            }

            mode.set(401);
            boolean sawPermanent = false;
            try {
                task.poll();
            } catch (RetriableException unexpected) {
                throw new AssertionError("401 Unauthenticated must NOT be RetriableException", unexpected);
            } catch (ConnectException expected) {
                sawPermanent = true;
            }
            if (!sawPermanent) {
                throw new AssertionError("expected non-retriable ConnectException on 401");
            }
            task.stop();
        } finally {
            srv.stop(0);
        }
    }

    private static void testConfigBoundsMatchServerLimits() {
        new StrataConnectorConfig(StrataConnectorConfig.sourceConfigDef(), Map.of("strata.batch.size", "1000"));
        new StrataConnectorConfig(StrataConnectorConfig.sinkConfigDef(), Map.of("strata.ttl.seconds", "4294967295"));
        for (var entry : List.of(
                Map.entry(StrataConnectorConfig.sourceConfigDef(), Map.of("strata.batch.size", "1001")),
                Map.entry(StrataConnectorConfig.sinkConfigDef(), Map.of("strata.ttl.seconds", "4294967296")))) {
            try {
                new StrataConnectorConfig(entry.getKey(), entry.getValue());
                throw new AssertionError("expected ConfigException for " + entry.getValue());
            } catch (ConfigException expected) {
                // Expected out-of-range rejection.
            }
        }
    }

    private static Map<String, Object> changeItem(String pid, long pos, String key) {
        return Map.of(
                "type", "change",
                "cursor", Map.of("partition_id", pid, "epoch", 1, "position", pos),
                "key", List.of(key),
                "kind", "upsert",
                "payload", Map.of("new_json", Map.of("k", key)));
    }

    private static Map<String, Object> snapDoc(String key, String encodedKey, long pos) {
        return Map.of(
                "key", List.of(key),
                "encoded_key", encodedKey,
                "json", Map.of("k", key),
                "version", Map.of("epoch", 1, "position", pos),
                "updated_at_micros", 1_000_000L);
    }

    private static SourceTaskContext contextWithOffset(
            Map<String, String> sp, Map<String, Object> offset) {
        OffsetStorageReader reader =
                new OffsetStorageReader() {
                    @Override
                    public <T> Map<String, Object> offset(Map<String, T> partition) {
                        return sp.equals(partition) ? offset : null;
                    }

                    @Override
                    public <T> Map<Map<String, T>, Map<String, Object>> offsets(
                            Collection<Map<String, T>> partitions) {
                        Map<Map<String, T>, Map<String, Object>> res = new LinkedHashMap<>();
                        for (Map<String, T> p : partitions) {
                            if (sp.equals(p)) {
                                res.put(p, offset);
                            }
                        }
                        return res;
                    }
                };
        return new SourceTaskContext() {
            @Override
            public Map<String, String> configs() {
                return Map.of();
            }

            @Override
            public OffsetStorageReader offsetStorageReader() {
                return reader;
            }
        };
    }
}
