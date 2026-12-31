package io.stratadb.client;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/** Full specs/client-behavior.md parity tests for the StrataDB JVM SDK. */
public final class StrataParityTest {
    public record Item(String name) {}

    public static void runAll() throws Exception {
        verifyDefaultsValidationAndAdvisor();
        verifyRedirectsBatchScanIndexAndLiveFeed();
    }

    private static void verifyDefaultsValidationAndAdvisor() {
        var opts = StrataClient.ClientOptions.of("http://127.0.0.1:8080");
        try (var client = new StrataClient(opts)) {
            if (!client.operationTimeout().equals(Duration.ofSeconds(30))
                    || !client.attemptTimeout().equals(Duration.ofSeconds(5))
                    || !client.writeRetryWindow().equals(Duration.ofMinutes(4))
                    || client.maxRetries() != 49) {
                throw new AssertionError("defaults did not match client-behavior.md §2");
            }
        }

        boolean rejectedTtl = false;
        try {
            StrataRouting.validateTtl(Duration.ofMillis(500));
        } catch (StrataException ex) {
            rejectedTtl = "InvalidArgument".equals(ex.kind());
        }
        if (!rejectedTtl) throw new AssertionError("expected sub-second TTL to be rejected");
        if (StrataRouting.validateTtl(Duration.ofSeconds(5)) != 5L) {
            throw new AssertionError("expected 5s TTL");
        }

        boolean rejectedNaive = false;
        try {
            StrataKeyspace.StrataKey.of(LocalDateTime.of(2026, 1, 1, 0, 0));
        } catch (StrataException ex) {
            rejectedNaive = "NAIVE_DATETIME".equals(ex.reason());
        }
        if (!rejectedNaive) throw new AssertionError("expected naive LocalDateTime to be rejected");

        var utcKey = StrataKeyspace.StrataKey.of(Instant.ofEpochSecond(42));
        if (!(utcKey.components().get(0) instanceof Map<?, ?> m) || !Long.valueOf(42_000_000L).equals(m.get("$ts"))) {
            throw new AssertionError("expected $ts=42000000 for Instant");
        }

        if (!"dl:p0:42:0".equals(ChangeFeedProcessor.canonicalDeadLetterKey("p0", 42, 0))) {
            throw new AssertionError("unexpected canonical DLQ key");
        }

        var recs = StrataRouting.analyzeQuery(new StrataKeyspace.QueryMetrics(500, 2, 20), true);
        if (recs.size() != 2) throw new AssertionError("expected 2 query advisor recommendations");
    }

    private static void verifyRedirectsBatchScanIndexAndLiveFeed() throws Exception {
        AtomicInteger checkpoints = new AtomicInteger(0);
        AtomicInteger deadLetters = new AtomicInteger(0);

        var exec = Executors.newFixedThreadPool(4);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(exec);
        server.createContext(
                "/",
                exchange -> {
                    String path = exchange.getRequestURI().getPath();
                    String auth = exchange.getRequestHeaders().getFirst("Authorization");
                    String bodyStr =
                            new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                    int status = 200;
                    String contentType = "application/json";
                    String resp;
                    if (!"Bearer jwt-v2".equals(auth)) {
                        status = 401;
                        contentType = "text/plain";
                        resp = "non-json expired";
                    } else if (path.endsWith("/Health")) {
                        resp = "{\"node_id\":\"n1\",\"ready\":true}";
                    } else if (path.endsWith("/DescribeKeyspace")) {
                        resp =
                                "{\"spec\":{\"indexes\":[{\"name\":\"by_cat\",\"state\":2},{\"name\":\"building_idx\",\"state\":1}]}}";
                    } else if (path.endsWith("/Batch")) {
                        resp = "{\"results\":[{\"version\":{\"epoch\":1,\"position\":10}}]}";
                    } else if (path.endsWith("/Scan")) {
                        if (bodyStr.contains("products.by_cat")) {
                            resp =
                                    "{\"documents\":[{\"key\":[\"cat\",\"a\"],\"json\":{\"sourceKey\":[\"a\"],\"sourceVersion\":10},\"version\":{\"epoch\":1,\"position\":1}},{\"key\":[\"cat\",\"stale\"],\"json\":{\"sourceKey\":[\"stale\"],\"sourceVersion\":9},\"version\":{\"epoch\":1,\"position\":2}}]}";
                        } else if (bodyStr.contains("\"p2\"")) {
                            resp =
                                    "{\"documents\":[{\"key\":[\"b\"],\"json\":{\"name\":\"B\"},\"version\":{\"epoch\":1,\"position\":11}}]}";
                        } else {
                            resp =
                                    "{\"documents\":[{\"key\":[\"a\"],\"json\":{\"name\":\"A\"},\"version\":{\"epoch\":1,\"position\":10}}],\"next_page_token\":\"p2\",\"metrics\":{\"keys_examined\":200,\"docs_returned\":1,\"seeks\":2}}";
                        }
                    } else if (path.endsWith("/GetMany")) {
                        resp =
                                "{\"items\":[{\"request_index\":0,\"document\":{\"key\":[\"a\"],\"json\":{\"name\":\"A\"},\"version\":{\"epoch\":1,\"position\":10}}},{\"request_index\":1,\"document\":{\"key\":[\"stale\"],\"json\":{\"name\":\"Stale\"},\"version\":{\"epoch\":1,\"position\":12}}}]}";
                    } else if (path.endsWith("/EnsureConsumer")) {
                        resp = "{\"deadletter_keyspace\":\"products.deadletter.cg_jvm\"}";
                    } else if (path.endsWith("/Subscribe")) {
                        resp =
                                "{\"items\":[{\"type\":\"change\",\"cursor\":{\"partition_id\":\"p0\",\"epoch\":1,\"position\":1},\"key\":[\"ok\"],\"payload\":{}},{\"type\":\"change\",\"cursor\":{\"partition_id\":\"p0\",\"epoch\":1,\"position\":2},\"key\":[\"poison\"],\"payload\":{}}]}";
                    } else if (path.endsWith("/Put")) {
                        deadLetters.incrementAndGet();
                        resp = "{\"version\":{\"epoch\":1,\"position\":99}}";
                    } else if (path.endsWith("/Checkpoint")) {
                        checkpoints.incrementAndGet();
                        resp = "{\"ok\":true}";
                    } else {
                        status = 404;
                        resp = "{\"code\":\"NotFound\",\"message\":\"unknown\"}";
                    }
                    byte[] bytes = resp.getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", contentType);
                    exchange.sendResponseHeaders(status, bytes.length);
                    try (var os = exchange.getResponseBody()) {
                        os.write(bytes);
                    } catch (IOException ignored) {
                    }
                });
        server.start();
        try {
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
            AtomicInteger tokenCalls = new AtomicInteger(0);
            var opts =
                    new StrataClient.ClientOptions(
                            baseUrl,
                            List.of(),
                            "us-east-1a",
                            "default",
                            "products",
                            49,
                            Duration.ofSeconds(30),
                            Duration.ofSeconds(5),
                            Duration.ofMinutes(4),
                            true,
                            List.of("products"),
                            null,
                            force -> {
                                int n = tokenCalls.incrementAndGet();
                                String tok = (n == 1 && !force) ? "jwt-v1-stale" : "jwt-v2";
                                return TokenProvider.AccessToken.of(tok, Instant.now().plusSeconds(3600));
                            },
                            Duration.ofMinutes(5));
            try (var client = new StrataClient(opts)) {
                client.start();
                if (tokenCalls.get() != 2) {
                    throw new AssertionError("expected 2 token calls, got " + tokenCalls.get());
                }

                var ks = client.keyspace("products", Item.class);
                ks.batch(List.of(Map.of("op", "put", "key", List.of("a"), "json", Map.of("name", "A"))));

                var allDocs = ks.scanAll("*", "true", 10, true);
                if (allDocs.size() != 2 || !"A".equals(allDocs.get(0).value().name()) || !"B".equals(allDocs.get(1).value().name())) {
                    throw new AssertionError("expected 2 paginated docs, got " + allDocs);
                }

                var idxDocs = ks.indexScan("by_cat", "cat:*", 10, false, true);
                if (idxDocs.size() != 1 || !"A".equals(idxDocs.get(0).value().name())) {
                    throw new AssertionError("indexScan failed");
                }

                boolean blocked = false;
                try {
                    ks.indexScan("building_idx", "*", 10, false, true);
                } catch (StrataException ex) {
                    blocked = "IndexNotQueryable".equals(ex.kind());
                }
                if (!blocked) throw new AssertionError("expected BUILDING index to be blocked");

                var proc =
                        new LiveChangeFeedProcessor(
                                client, "cg_jvm", "default", "products", "DeadLetter", 2, null);
                proc.start("jvm-test");
                var outcome =
                        proc.pollAndProcess(
                                rec -> {
                                    if (rec.position() == 2) {
                                        throw new RuntimeException("boom");
                                    }
                                },
                                false,
                                100);
                if (outcome.processed() != 1
                        || outcome.deadLettered().size() != 1
                        || deadLetters.get() != 1
                        || checkpoints.get() != 1) {
                    throw new AssertionError("live feed processor verification failed");
                }
            }
        } finally {
            server.stop(0);
            exec.shutdownNow();
        }
    }
}
