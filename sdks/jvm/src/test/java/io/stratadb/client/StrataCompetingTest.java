package io.stratadb.client;

import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

public final class StrataCompetingTest {
    public static void main(String[] args) throws Exception {
        HttpServer srv = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        srv.createContext(
                "/",
                exchange -> {
                    String path = exchange.getRequestURI().getPath();
                    String bodyStr =
                            new String(
                                    exchange.getRequestBody().readAllBytes(),
                                    StandardCharsets.UTF_8);
                    @SuppressWarnings("unchecked")
                    Map<String, Object> body =
                            (Map<String, Object>) MiniJson.parse(bodyStr);
                    String pid = body.get("partition_id") == null
                            ? ""
                            : body.get("partition_id").toString();

                    String resp;
                    if ("/strata.v1.StrataAdmin/GetRouting".equals(path)) {
                        resp = "{\"routing_version\":1,\"partitions\":[{\"partition_id\":\"p0\"}]}";
                    } else if ("/strata.v1.StrataFeed/ConsumePull".equals(path)) {
                        if ("p0".equals(pid)) {
                            resp =
                                    "{\"records\":[{\"delivery_id\":1,\"op_index\":0,\"attempt\":1,"
                                            + "\"lease_expires_at_ms\":9000,\"change\":{\"key\":[\"ok\"]}},"
                                            + "{\"delivery_id\":2,\"op_index\":0,\"attempt\":1,"
                                            + "\"lease_expires_at_ms\":9000,\"change\":{\"key\":[\"bad\"]}}],"
                                            + "\"sealed\":{\"partition_id\":\"p0\",\"split_at_position\":2,"
                                            + "\"child_partition_ids\":[\"p1\"]},"
                                            + "\"acked_floor\":0,\"lag_entries\":2,\"in_flight\":2}";
                        } else {
                            resp =
                                    "{\"records\":[{\"delivery_id\":3,\"op_index\":0,\"attempt\":1,"
                                            + "\"lease_expires_at_ms\":9000,\"change\":{\"key\":[\"child\"]}}],"
                                            + "\"acked_floor\":0,\"lag_entries\":1,\"in_flight\":1}";
                        }
                    } else if ("/strata.v1.StrataFeed/ConsumeAck".equals(path)) {
                        resp = "{\"acked_count\":1,\"acked_floor\":1,\"lag_entries\":0}";
                    } else if ("/strata.v1.StrataFeed/ConsumeNack".equals(path)) {
                        resp = "{\"outcome\":\"requeued\",\"attempts\":1}";
                    } else if ("/strata.v1.StrataFeed/ConsumeExtendLease".equals(path)) {
                        resp = "{\"extended_count\":1}";
                    } else if ("/strata.v1.StrataFeed/ConsumeRelease".equals(path)) {
                        resp = "p1".equals(pid) ? "{\"released_count\":1}" : "{\"released_count\":0}";
                    } else {
                        exchange.sendResponseHeaders(404, -1);
                        exchange.close();
                        return;
                    }
                    byte[] raw = resp.getBytes(StandardCharsets.UTF_8);
                    exchange.getResponseHeaders().add("Content-Type", "application/json");
                    exchange.sendResponseHeaders(200, raw.length);
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(raw);
                    }
                });
        srv.start();
        String url = "http://127.0.0.1:" + srv.getAddress().getPort();
        try (StrataClient client = new StrataClient(url, "default", "default", 0, null)) {
            CompetingFeedConsumer consumer =
                    new CompetingFeedConsumer(client, "orders", "pod-1");
            CompetingFeedConsumer.BatchOutcome out =
                    consumer.pollAndProcess(
                            rec -> {
                                if (rec.deliveryId() == 2) {
                                    throw new RuntimeException("boom");
                                }
                            },
                            4);
            if (out.processed() != 1 || out.nacked() != 1) {
                throw new AssertionError("unexpected outcome: " + out);
            }
            List<CompetingFeedConsumer.LeasedFeedRecord> childRecs = consumer.pull(4);
            if (childRecs.size() != 1 || !"p1".equals(childRecs.get(0).partitionId())) {
                throw new AssertionError("expected split child p1: " + childRecs);
            }
            if (consumer.extendLease("p1", List.of(3L)) != 1) {
                throw new AssertionError("extendLease failed");
            }
            if (consumer.drain(true) != 1) {
                throw new AssertionError("drain failed");
            }
            System.out.println("StrataCompetingTest: PASS");
        } finally {
            srv.stop(0);
        }
    }
}
