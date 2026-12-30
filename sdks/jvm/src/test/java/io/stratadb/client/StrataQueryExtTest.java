package io.stratadb.client;

import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Unit tests for {@link StrataQueryClient} covering GetAsOf, History, Aggregate, and WatchBatch. */
final class StrataQueryExtTest {
    private StrataQueryExtTest() {}

    static void runAll() throws Exception {
        List<String> paths = new ArrayList<>();
        List<Map<String, Object>> bodies = new ArrayList<>();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            paths.add(ex.getRequestURI().getPath());
            String raw = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            @SuppressWarnings("unchecked")
            Map<String, Object> parsed = (Map<String, Object>) MiniJson.parse(raw);
            bodies.add(parsed);
            byte[] out = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(200, out.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(out);
            }
        });
        server.start();
        try (StrataClient client = new StrataClient(
                "http://127.0.0.1:" + server.getAddress().getPort(),
                "retail",
                "products",
                0,
                null)) {
            StrataQueryClient q = client.query();
            q.getAsOf(List.of("electronics", "sku-1"), 123456L, null, null, null);
            q.history(List.of("electronics", "sku-1"), 200L, 10L, 25, true, null, null);
            q.aggregate(
                    List.of("electronics", "*"),
                    List.of(Map.of("alias", "n", "op", "COUNT")),
                    List.of("doc.brand"),
                    "doc.stock > 0",
                    true,
                    null,
                    null);
            q.watchBatch(
                    List.of("electronics", "*"),
                    "doc.stock <= 5",
                    true,
                    "p0",
                    20,
                    50,
                    null,
                    null);

            List<String> expected = List.of(
                    "/strata.v1.StrataData/Get",
                    "/strata.v1.StrataData/History",
                    "/strata.v1.StrataData/Aggregate",
                    "/strata.v1.StrataFeed/Watch");
            if (!paths.equals(expected)) {
                throw new AssertionError("Expected " + expected + " but got " + paths);
            }
            if (!Long.valueOf(123456L).equals(((Number) bodies.get(0).get("as_of_micros")).longValue())
                    || !Boolean.TRUE.equals(bodies.get(1).get("reverse"))
                    || !Boolean.TRUE.equals(bodies.get(3).get("include_initial"))) {
                throw new AssertionError("Unexpected query ext payloads: " + bodies);
            }
        } finally {
            server.stop(0);
        }
    }
}
