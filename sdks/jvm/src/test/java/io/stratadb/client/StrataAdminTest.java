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

            admin.setUpgradeGate(true, "1.0.0-rc.1", "rollout");
            admin.getUpgradeGate();
            DocumentCodec<Map<String, Object>> mapCodec = new DocumentCodec<>() {
                @Override
                public Object toJson(Map<String, Object> v) {
                    return v;
                }

                @Override
                @SuppressWarnings("unchecked")
                public Map<String, Object> fromJson(Object raw) {
                    return raw instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
                }
            };
            var ks = client.keyspace("products", mapCodec);
            ks.deleteRange(StrataKeyspace.StrataKey.of("a"), StrataKeyspace.StrataKey.of("z"), 50, null);
            List<String> tail = paths.subList(paths.size() - 3, paths.size());
            if (!tail.equals(List.of(
                    "/strata.v1.StrataAdmin/SetUpgradeGate",
                    "/strata.v1.StrataAdmin/GetUpgradeGate",
                    "/strata.v1.StrataData/DeleteRange"))) {
                throw new AssertionError("Unexpected tail paths: " + tail);
            }

            boolean unconfirmed = false;
            try {
                ks.put(
                        StrataKeyspace.StrataKey.of("k"),
                        Map.of("v", 1),
                        new StrataKeyspace.PutOptions(null, false, "legacy", null, false, false, "archived"));
            } catch (StrataException ex) {
                unconfirmed = "ARCHIVE_DURABILITY_UNCONFIRMED".equals(ex.reason()) && ex.outcomeUnknown();
            }
            if (!unconfirmed) {
                throw new AssertionError("expected ARCHIVE_DURABILITY_UNCONFIRMED rejection");
            }
        } finally {
            server.stop(0);
        }
    }
}
