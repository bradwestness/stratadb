package io.stratadb.client;

import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Standalone unit tests for the Java/Kotlin StrataDB SDK. */
public final class StrataSdkTest {
    enum Tier {
        FREE,
        PRO
    }

    record Address(String city, int zip) {}

    record ComplexUser(
            String name,
            boolean active,
            Tier tier,
            Address address,
            List<Address> history,
            UUID id) {
        ComplexUser {
            if (name != null && name.isBlank()) {
                throw new IllegalArgumentException("name must not be blank");
            }
        }
    }

    record TestProduct(String title, int price) {}

    private static void assertEq(Object actual, Object expected, String label) {
        if (actual == null ? expected != null : !actual.equals(expected)) {
            throw new AssertionError("FAIL [" + label + "]: expected=" + expected + ", got=" + actual);
        }
    }

    @SuppressWarnings("unchecked")
    public static void main(String[] args) throws Exception {
        // 1. Canonical FoundationDB binary key tuple vectors.
        assertEq(
                StrataKeyCodec.toHex(
                        StrataKeyCodec.encodeTuple(
                                List.of(
                                        StrataKeyCodec.KeyElement.ofString("audio"),
                                        StrataKeyCodec.KeyElement.ofInt64(42)))),
                "02617564696f00152a",
                "string+int64");
        assertEq(
                StrataKeyCodec.toHex(
                        StrataKeyCodec.encodeTuple(
                                List.of(
                                        StrataKeyCodec.KeyElement.ofNull(),
                                        StrataKeyCodec.KeyElement.ofBool(false),
                                        StrataKeyCodec.KeyElement.ofBool(true)))),
                "002627",
                "null+bools");
        assertEq(
                StrataKeyCodec.toHex(
                        StrataKeyCodec.encodeTuple(
                                List.of(StrataKeyCodec.KeyElement.ofBytes(new byte[] {1, 0, 2})))),
                "010100ff0200",
                "escaped bytes");
        assertEq(
                StrataKeyCodec.toHex(
                        StrataKeyCodec.encodeTuple(
                                List.of(
                                        StrataKeyCodec.KeyElement.ofInt64(-1),
                                        StrataKeyCodec.KeyElement.ofInt64(0),
                                        StrataKeyCodec.KeyElement.ofUint64(
                                                new BigInteger("18446744073709551615"))))),
                "13fe141dffffffffffffffff",
                "int+uint64");
        assertEq(
                StrataKeyCodec.toHex(
                        StrataKeyCodec.encodeTuple(
                                List.of(StrataKeyCodec.KeyElement.ofFloat64(-0.0)))),
                "218000000000000000",
                "-0.0 normalized");
        assertEq(
                StrataKeyCodec.toHex(
                        StrataKeyCodec.encodeTuple(
                                List.of(
                                        StrataKeyCodec.KeyElement.ofUuid(
                                                UUID.fromString(
                                                        "01947c2a-3f5b-7a10-8000-010203040506"))))),
                "3001947c2a3f5b7a108000010203040506",
                "RFC 9562 UUID");

        boolean rejectedNan = false;
        try {
            StrataKeyCodec.encodeTuple(List.of(StrataKeyCodec.KeyElement.ofFloat64(Double.NaN)));
        } catch (StrataException ex) {
            rejectedNan = "InvalidArgument".equals(ex.kind());
        }
        assertEq(rejectedNan, true, "NaN rejected");

        // 2. Field naming, pattern parsing, and UUIDv7 ordering.
        assertEq(KeyPatternParser.translateFieldName("display_name", "camel_case"), "displayName", "camel");
        assertEq(KeyPatternParser.translateFieldName("displayName", "snake_case"), "display_name", "snake");
        assertEq(KeyPatternParser.translateFieldName("unit_price_cents", "pascal_case"), "UnitPriceCents", "pascal");
        assertEq(KeyPatternParser.translateFieldName("Raw_Key-1", "exact"), "Raw_Key-1", "exact");

        var pat = KeyPatternParser.parseKeyPattern("*:audio:my\\:brand:0x0102");
        assertEq(pat.size(), 4, "pattern length");
        assertEq(pat.get(0).any(), true, "wildcard");

        String u1 = StrataKeyCodec.generateUuidV7(1735387200000L);
        String u2 = StrataKeyCodec.generateUuidV7(1735387200500L);
        assertEq(u1.compareTo(u2) < 0, true, "UUIDv7 chronological order");

        // 3. AES-256-GCM FieldEncryptor + ChangeFeedProcessor DLQ replay.
        byte[] rawKey = new byte[32];
        Arrays.fill(rawKey, (byte) 7);
        FieldEncryptor enc = new FieldEncryptor("kms-jvm-1", rawKey);
        Map<String, Object> env = enc.encryptValue(Map.of("ssn", "555-00-1234"), "tenant-a");
        Map<String, Object> plain = (Map<String, Object>) enc.decryptValue(env, "tenant-a");
        assertEq(plain.get("ssn"), "555-00-1234", "AES-GCM decrypt");

        ChangeFeedProcessor proc = new ChangeFeedProcessor("orders", "DeadLetter", 2, null);
        boolean[] failSecond = {true};
        var outcome =
                proc.processBatch(
                        List.of(
                                new ChangeFeedProcessor.FeedRecord("p0", 1, List.of("a"), null),
                                new ChangeFeedProcessor.FeedRecord("p0", 2, List.of("b"), null)),
                        rec -> {
                            if (rec.position() == 2 && failSecond[0]) {
                                throw new RuntimeException("transient");
                            }
                        });
        assertEq(outcome.processed(), 1, "single record isolation");
        assertEq(outcome.deadLettered().size(), 1, "one dead letter");

        failSecond[0] = false;
        assertEq(proc.replayDeadLetters(rec -> {}), 1, "replayed dead letter");
        assertEq(proc.pendingDeadLetters().size(), 0, "empty DLQ");

        // 4. Typed record StrataKeyspace<T> + TokenProvider 401 refresh retry.
        verifyTypedKeyspaceAndTokenProvider();
        // 5. Auth concurrency, short-TTL reuse, non-JSON errors, close/interrupt, and token validation.
        verifyAuthCoalescingAndHttpEdgeCases();
        // 6. DocumentCodec strict record validation & StrataKeyspace scan pattern encoding.
        verifyRecordCodecAndScanPatterns();
        // 7. Full specs/client-behavior.md parity checks.
        StrataParityTest.runAll();
        StrataAdminTest.runAll();
        StrataQueryExtTest.runAll();
        StrataSecurityPolicyTest.runAll();

        System.out.println("StrataSdkTest (JVM): ALL PASSED");
    }

    private static void assertThrowsKind(Runnable fn, String expectedKind, String label) {
        try {
            fn.run();
        } catch (StrataException ex) {
            assertEq(ex.kind(), expectedKind, label + " kind");
            return;
        }
        throw new AssertionError("FAIL [" + label + "]: expected StrataException(" + expectedKind + ")");
    }

    @SuppressWarnings("unchecked")
    private static void verifyTypedKeyspaceAndTokenProvider() throws Exception {
        AtomicReference<Object> stored = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/",
                exchange -> {
                    String auth = exchange.getRequestHeaders().getFirst("Authorization");
                    byte[] reqBytes = exchange.getRequestBody().readAllBytes();
                    String reqText = new String(reqBytes, StandardCharsets.UTF_8);
                    Map<String, Object> reqBody =
                            reqText.isBlank() ? Map.of() : (Map<String, Object>) MiniJson.parse(reqText);

                    int code = 200;
                    Object respObj = Map.of();
                    if (!"Bearer fresh-jvm".equals(auth)) {
                        code = 401;
                        respObj = Map.of("code", "Unauthenticated", "reason", "EXPIRED", "message", "expired");
                    } else {
                        String path = exchange.getRequestURI().getPath();
                        if ("/strata.v1.StrataData/Put".equals(path)) {
                            stored.set(reqBody.get("json"));
                            respObj = Map.of("version", Map.of("epoch", 1, "position", 12), "deduplicated", false);
                        } else if ("/strata.v1.StrataData/Get".equals(path)) {
                            respObj =
                                    Map.of(
                                            "document",
                                            Map.of(
                                                    "key", List.of("audio", "sku-1"),
                                                    "json", stored.get(),
                                                    "version", Map.of("epoch", 1, "position", 12)));
                        } else if ("/strata.v1.StrataData/Patch".equals(path)) {
                            stored.set(Map.of("title", "Synth", "price", 349));
                            respObj =
                                    Map.of(
                                            "version", Map.of("epoch", 1, "position", 13),
                                            "document",
                                                    Map.of(
                                                            "key", List.of("audio", "sku-1"),
                                                            "json", stored.get(),
                                                            "version", Map.of("epoch", 1, "position", 13)),
                                            "deduplicated", false);
                        } else if ("/strata.v1.StrataData/Scan".equals(path)) {
                            respObj =
                                    Map.of(
                                            "documents",
                                            List.of(
                                                    Map.of(
                                                            "key", List.of("audio", "sku-1"),
                                                            "json", stored.get(),
                                                            "version", Map.of("epoch", 1, "position", 13))),
                                            "filter_errors", 0);
                        }
                    }
                    byte[] out = MiniJson.stringify(respObj).getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().set("Content-Type", "application/json");
                    exchange.sendResponseHeaders(code, out.length);
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(out);
                    }
                });
        server.start();
        try {
            AtomicInteger calls = new AtomicInteger();
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
            try (StrataClient client =
                    new StrataClient(
                            baseUrl,
                            "default",
                            "products",
                            3,
                            null,
                            forceRefresh -> {
                                calls.incrementAndGet();
                                String tok = forceRefresh ? "fresh-jvm" : "stale-jvm";
                                return TokenProvider.AccessToken.of(tok, Instant.now().plusSeconds(3600));
                            },
                            Duration.ofSeconds(60))) {
                var products = client.keyspace("products", TestProduct.class);
                var key = StrataKeyspace.StrataKey.of("audio", "sku-1");

                var putRes = products.put(key, new TestProduct("Synth", 299), StrataKeyspace.PutOptions.ifNotExistsOnly());
                assertEq(putRes.attempts(), 2, "401 triggered 1 forced refresh");
                assertEq(calls.get(), 2, "initial + forced refresh");

                var fetched = products.get(key).orElseThrow();
                assertEq(fetched.value().title(), "Synth", "record title");
                assertEq(fetched.value().price(), 299, "record price");
                assertEq(calls.get(), 2, "cached token reused");

                var patched = products.patch(key, List.of(StrataKeyspace.PatchOp.increment("/price", 50)));
                assertEq(patched.document().value().price(), 349, "patched record price");

                var page = products.scan("audio:*", null, 50);
                assertEq(page.documents().size(), 1, "scan count");
                assertEq(page.documents().get(0).value().price(), 349, "scan item");
            }
        } finally {
            server.stop(0);
        }
    }

    private static void verifyAuthCoalescingAndHttpEdgeCases() throws Exception {
        // 5a. Concurrent refreshIfMatches coalescing + eviction on failure + token validation.
        AtomicInteger providerCalls = new AtomicInteger();
        CountDownLatch entered = new CountDownLatch(1), release = new CountDownLatch(1);
        AtomicBoolean failNext = new AtomicBoolean(false);
        TokenProvider.TokenCache cache =
                new TokenProvider.TokenCache(
                        null,
                        force -> {
                            int n = providerCalls.incrementAndGet();
                            if (failNext.getAndSet(false)) throw new RuntimeException("idp down");
                            if (force && n == 2) {
                                entered.countDown();
                                release.await(5, TimeUnit.SECONDS);
                                return TokenProvider.AccessToken.of("fresh-2", Instant.now().plusSeconds(10));
                            }
                            return TokenProvider.AccessToken.of("tok-" + n, Instant.now().plusSeconds(3600));
                        },
                        Duration.ofSeconds(60));
        assertEq(cache.getToken(false), "tok-1", "initial cached token");

        int threads = 8;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads), start = new CountDownLatch(1);
        List<Future<String>> futures = new java.util.ArrayList<>();
        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await(5, TimeUnit.SECONDS);
                return cache.refreshIfMatches("tok-1");
            }));
        }
        ready.await(5, TimeUnit.SECONDS);
        start.countDown();
        entered.await(5, TimeUnit.SECONDS);
        release.countDown();
        for (Future<String> f : futures) assertEq(f.get(5, TimeUnit.SECONDS), "fresh-2", "coalesced");
        pool.shutdownNow();
        assertEq(providerCalls.get(), 2, "single forced refresh for 8 concurrent callers");

        failNext.set(true);
        assertThrowsKind(() -> cache.refreshIfMatches("fresh-2"), "Unauthenticated", "failed refresh");
        assertEq(cache.getToken(false), "tok-4", "evicted token refetched after error");

        // 5b. Invalid CR/LF/blank static tokens fail closed; InterruptedException restores flag.
        assertThrowsKind(
                () -> new TokenProvider.TokenCache("bad\r\n", null, Duration.ofSeconds(60)).getToken(false),
                "Unauthenticated", "crlf static token");
        assertThrowsKind(
                () -> new TokenProvider.TokenCache("   ", null, Duration.ofSeconds(60)).getToken(false),
                "Unauthenticated", "blank static token");
        TokenProvider.TokenCache intCache = new TokenProvider.TokenCache(
                null, force -> { throw new InterruptedException("cancelled"); }, Duration.ofSeconds(60));
        assertThrowsKind(() -> intCache.getToken(false), "Unauthenticated", "interrupted provider");
        assertEq(Thread.interrupted(), true, "provider interrupt flag restored");

        // 5c. Short-TTL reuse, non-JSON 401/503/200, close() guard, and http.send interrupt.
        AtomicInteger hits = new AtomicInteger();
        AtomicReference<String> mode = new AtomicReference<>("nonjson-401");
        CountDownLatch slowEntered = new CountDownLatch(1), slowRelease = new CountDownLatch(1);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            int n = hits.incrementAndGet();
            String auth = ex.getRequestHeaders().getFirst("Authorization"), m = mode.get();
            int code = 200;
            String body = "{}";
            if ("nonjson-401".equals(m) && !"Bearer short-fresh".equals(auth)) {
                code = 401; body = "token expired";
            } else if ("nonjson-503".equals(m) && n == 1) {
                code = 503; body = "<html>503 Service Unavailable</html>";
            } else if ("nonobject-200".equals(m)) {
                body = "[]";
            } else if ("slow".equals(m)) {
                slowEntered.countDown();
                try { slowRelease.await(5, TimeUnit.SECONDS); }
                catch (InterruptedException ignored) { Thread.currentThread().interrupt(); }
            }
            byte[] out = body.getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(code, out.length);
            try (OutputStream os = ex.getResponseBody()) { os.write(out); }
        });
        server.start();
        try {
            String url = "http://127.0.0.1:" + server.getAddress().getPort();
            AtomicInteger tokCalls = new AtomicInteger();
            try (StrataClient c = new StrataClient(url, "default", "default", 2, null, force -> {
                tokCalls.incrementAndGet();
                return force
                        ? TokenProvider.AccessToken.of("short-fresh", Instant.now().plusSeconds(10))
                        : TokenProvider.AccessToken.of("stale-tok", Instant.now().plusSeconds(3600));
            }, Duration.ofSeconds(60))) {
                assertEq(c.health().attempts(), 2, "non-JSON 401 refreshed");
                assertEq(tokCalls.get(), 2, "short-TTL refreshed token reused without refetch");

                hits.set(0); mode.set("nonjson-503");
                assertEq(c.health().attempts(), 2, "non-JSON 503 retried");

                hits.set(0); mode.set("nonobject-200");
                assertThrowsKind(c::health, "Deserialization", "non-object 200");
                assertEq(hits.get(), 1, "non-object 200 not retried");

                hits.set(0); mode.set("slow");
                AtomicBoolean intPreserved = new AtomicBoolean(false);
                AtomicReference<String> errKind = new AtomicReference<>();
                Thread worker = new Thread(() -> {
                    try { c.health(); }
                    catch (StrataException se) {
                        errKind.set(se.kind());
                        intPreserved.set(Thread.currentThread().isInterrupted());
                    }
                });
                worker.start();
                slowEntered.await(5, TimeUnit.SECONDS);
                worker.interrupt();
                worker.join(5000);
                slowRelease.countDown();
                assertEq(errKind.get(), "Unavailable", "interrupted http kind");
                assertEq(intPreserved.get(), true, "http interrupt flag restored");
                assertEq(hits.get(), 1, "interrupted request not retried");

                int beforeClose = tokCalls.get();
                c.close();
                try { c.health(); throw new AssertionError("expected closed exception"); }
                catch (StrataException se) {
                    assertEq(se.reason(), "CLIENT_CLOSED", "closed guard reason");
                    assertEq(se.outcomeUnknown(), false, "closed outcomeUnknown");
                }
                assertEq(tokCalls.get(), beforeClose, "closed client skips token provider");
            }
        } finally {
            server.stop(0);
        }
    }

    @SuppressWarnings("unchecked")
    private static void verifyRecordCodecAndScanPatterns() throws Exception {
        DocumentCodec<ComplexUser> codec = DocumentCodec.forRecord(ComplexUser.class);
        UUID uid = UUID.fromString("01947c2a-3f5b-7a10-8000-010203040506");
        ComplexUser orig = new ComplexUser(
                "Alice", true, Tier.PRO, new Address("NYC", 10001), List.of(new Address("BOS", 2108)), uid);
        assertEq(codec.fromJson(MiniJson.parse(MiniJson.stringify(codec.toJson(orig)))), orig, "nested round-trip");

        assertThrowsKind(() -> codec.toJson(null), "InvalidArgument", "null record");
        record FloatRec(double v) {}
        DocumentCodec<FloatRec> floatCodec = DocumentCodec.forRecord(FloatRec.class);
        assertThrowsKind(() -> floatCodec.toJson(new FloatRec(Double.NaN)), "InvalidArgument", "NaN");
        assertThrowsKind(() -> floatCodec.toJson(new FloatRec(Double.POSITIVE_INFINITY)), "InvalidArgument", "Inf");

        DocumentCodec<TestProduct> prodCodec = DocumentCodec.forRecord(TestProduct.class);
        assertThrowsKind(() -> prodCodec.fromJson(Map.of("title", "X")), "Deserialization", "missing int");
        assertThrowsKind(() -> prodCodec.fromJson(Map.of("title", "X", "price", "299")), "Deserialization", "str int");
        assertThrowsKind(() -> prodCodec.fromJson(Map.of("title", "X", "price", 3_000_000_000L)), "Deserialization", "int overflow");
        assertThrowsKind(() -> prodCodec.fromJson(Map.of("title", "X", "price", 12.5)), "Deserialization", "frac int");
        assertThrowsKind(() -> prodCodec.fromJson(Map.of("title", 123, "price", 10)), "Deserialization", "num str");
        assertThrowsKind(() -> codec.fromJson(Map.of("name", "A", "active", "true", "tier", "PRO")), "Deserialization", "str bool");
        try {
            codec.fromJson(Map.of("name", "   ", "active", true, "tier", "PRO", "address", Map.of("city", "A", "zip", 1)));
            throw new AssertionError("expected compact ctor failure");
        } catch (StrataException se) {
            assertEq(se.kind(), "Deserialization", "compact ctor kind");
            assertEq(se.getMessage().contains("name must not be blank"), true, "compact ctor unwrapped");
        }

        // Scan encodes UUID and 0x hex pattern segments cleanly (never null) and rejects malformed docs.
        AtomicReference<List<Object>> seenPattern = new AtomicReference<>();
        AtomicBoolean malformedDocs = new AtomicBoolean(false);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            Map<String, Object> body = (Map<String, Object>) MiniJson.parse(
                    new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            seenPattern.set((List<Object>) body.get("pattern"));
            Object resp = malformedDocs.get()
                    ? Map.of("documents", List.of("not-an-object"))
                    : Map.of("documents", List.of(), "filter_errors", 0);
            byte[] out = MiniJson.stringify(resp).getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, out.length);
            try (OutputStream os = ex.getResponseBody()) { os.write(out); }
        });
        server.start();
        try (StrataClient c = new StrataClient("http://127.0.0.1:" + server.getAddress().getPort(), "default", "p", 0, null)) {
            var ks = c.keyspace("p", TestProduct.class);
            ks.scan("orders:01947c2a-3f5b-7a10-8000-010203040506:0x0102:*", null, 10);
            assertEq(seenPattern.get(),
                    List.of("orders", "01947c2a-3f5b-7a10-8000-010203040506", "0x0102", "*"),
                    "UUID and hex pattern segments");
            malformedDocs.set(true);
            assertThrowsKind(() -> ks.scan("orders:*", null, 10), "Deserialization", "malformed scan doc");
        } finally {
            server.stop(0);
        }
    }
}
