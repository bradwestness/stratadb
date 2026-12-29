package io.stratadb.client;

import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Unit tests for {@link StrataAdminClient} covering all 8 schema, consumer, and advice RPCs. */
final class StrataAdminTest {
    private StrataAdminTest() {}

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
            StrataAdminClient admin = client.admin();
            admin.createKeyspace(Map.of("keyspace", "products"), true);
            admin.applySchema(Map.of("keyspaces", List.of()));
            admin.listKeyspaces(null);
            admin.dropKeyspace(null, null, 60L);
            admin.undropKeyspace(null, null);
            admin.listConsumers(null, null);
            admin.dropConsumer("cg-1", true, null, null);
            admin.getIndexAdvice(null, null);

            List<String> expected = List.of(
                    "/strata.v1.StrataAdmin/CreateKeyspace",
                    "/strata.v1.StrataAdmin/ApplySchema",
                    "/strata.v1.StrataAdmin/ListKeyspaces",
                    "/strata.v1.StrataAdmin/DropKeyspace",
                    "/strata.v1.StrataAdmin/UndropKeyspace",
                    "/strata.v1.StrataAdmin/ListConsumers",
                    "/strata.v1.StrataAdmin/DropConsumer",
                    "/strata.v1.StrataAdmin/GetIndexAdvice");
            if (!paths.equals(expected)) {
                throw new AssertionError("Expected " + expected + " but got " + paths);
            }
            if (!"retail".equals(bodies.get(1).get("namespace"))
                    || !"cg-1".equals(bodies.get(6).get("consumer_group"))
                    || !Boolean.TRUE.equals(bodies.get(6).get("force"))) {
                throw new AssertionError("Unexpected admin payloads: " + bodies);
            }
        } finally {
            server.stop(0);
        }
    }
}
