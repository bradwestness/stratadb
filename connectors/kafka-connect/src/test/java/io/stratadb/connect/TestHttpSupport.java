package io.stratadb.connect;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.stratadb.client.MiniJson;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;

/** Shared loopback mock-HTTP server and assertion utilities for Kafka Connect tests. */
final class TestHttpSupport {
    private TestHttpSupport() {}

    @FunctionalInterface
    interface Handler {
        void handle(HttpExchange ex) throws IOException;
    }

    static HttpServer startServer(Handler handler) throws IOException {
        HttpServer srv = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        srv.createContext(
                "/",
                ex -> {
                    try {
                        handler.handle(ex);
                    } catch (Throwable t) {
                        byte[] err = t.toString().getBytes(StandardCharsets.UTF_8);
                        ex.sendResponseHeaders(500, err.length);
                        ex.getResponseBody().write(err);
                        ex.close();
                    }
                });
        srv.start();
        return srv;
    }

    static String baseUrl(HttpServer srv) {
        return "http://127.0.0.1:" + srv.getAddress().getPort();
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> readJson(HttpExchange ex) throws IOException {
        String raw = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
        return raw.isBlank() ? Map.of() : (Map<String, Object>) MiniJson.parse(raw);
    }

    static void writeJson(HttpExchange ex, Map<String, Object> body) throws IOException {
        writeJsonStatus(ex, 200, body);
    }

    static void writeJsonStatus(HttpExchange ex, int status, Map<String, Object> body)
            throws IOException {
        byte[] bytes = MiniJson.stringify(body).getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        ex.getResponseBody().write(bytes);
        ex.close();
    }

    static void assertEq(Object expected, Object actual, String msg) {
        if (!Objects.equals(expected, actual)) {
            throw new AssertionError(msg + ": expected=" + expected + " actual=" + actual);
        }
    }
}
