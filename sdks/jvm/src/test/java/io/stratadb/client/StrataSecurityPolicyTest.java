package io.stratadb.client;

import com.sun.net.httpserver.HttpServer;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/** Regression tests for endpoint/redirect security policy in the JVM SDK. */
final class StrataSecurityPolicyTest {
    private StrataSecurityPolicyTest() {}

    static void runAll() throws Exception {
        expectInvalid(() -> EndpointPolicy.normalizeSeedUrl("file:///etc/passwd"), "file scheme");
        expectInvalid(() -> EndpointPolicy.normalizeSeedUrl("http://user:pass@127.0.0.1:8080"), "userinfo");
        expectInvalid(() -> EndpointPolicy.normalizeSeedUrl("https://db.internal:8080/api"), "path");

        EndpointPolicy policy = new EndpointPolicy(List.of("https://db.internal:8080"));
        assertEq(
                policy.validateRouteEndpoint("https://db.internal:8081"),
                "https://db.internal:8081",
                "same host different port");
        assertEq(policy.validateRouteEndpoint("http://db.internal:8081"), null, "TLS downgrade blocked");
        assertEq(policy.validateRouteEndpoint("https://evil.example:8080"), null, "untrusted host blocked");
        assertEq(policy.validateRouteEndpoint("https://169.254.169.254"), null, "metadata IP blocked");
        assertEq(policy.validateRouteEndpoint("https://user@db.internal:8080"), null, "userinfo blocked");

        // Verify HttpClient does NOT follow HTTP 307 redirects with Bearer credentials.
        AtomicInteger targetHits = new AtomicInteger();
        HttpServer target = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        target.createContext("/", ex -> {
            targetHits.incrementAndGet();
            byte[] out = "{}".getBytes(StandardCharsets.UTF_8);
            ex.sendResponseHeaders(200, out.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(out);
            }
        });
        target.start();

        HttpServer redirector = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        redirector.createContext("/", ex -> {
            ex.getResponseHeaders().add("Location", "http://127.0.0.1:" + target.getAddress().getPort() + "/leak");
            ex.sendResponseHeaders(307, -1);
            ex.close();
        });
        redirector.start();

        try (StrataClient client = new StrataClient(
                "http://127.0.0.1:" + redirector.getAddress().getPort(),
                "default",
                "default",
                0,
                "secret-token")) {
            try {
                client.health();
                throw new AssertionError("FAIL [307 redirect]: expected StrataException");
            } catch (StrataException expected) {
                // Expected: 3xx is not followed.
            }
            assertEq(targetHits.get(), 0, "redirect target must never receive request");
        } finally {
            redirector.stop(0);
            target.stop(0);
        }

        // Verify MiniJson rejects excessive nesting depth without StackOverflowError.
        StringBuilder deep = new StringBuilder();
        for (int i = 0; i < 200; i++) {
            deep.append('[');
        }
        for (int i = 0; i < 200; i++) {
            deep.append(']');
        }
        expectInvalid(() -> MiniJson.parse(deep.toString()), "deep JSON parse");
        expectInvalid(() -> MiniJson.parse("\"\\u12\""), "truncated unicode escape");

        List<Object> deepList = List.of("leaf");
        for (int i = 0; i < 200; i++) {
            deepList = List.of(deepList);
        }
        final List<Object> nestedToSerialize = deepList;
        expectInvalid(() -> MiniJson.stringify(nestedToSerialize), "deep JSON stringify");

        // Verify AccessToken and ClientOptions toString() redact bearer tokens.
        String secret = "jvm-super-secret-jwt-999";
        TokenProvider.AccessToken at = TokenProvider.AccessToken.of(secret);
        if (at.toString().contains(secret)) {
            throw new AssertionError("AccessToken.toString leaked bearer token");
        }
        StrataClient.ClientOptions opts = new StrataClient.ClientOptions(
                "https://db.internal:8080", List.of(), null, "default", "default", 0,
                java.time.Duration.ofSeconds(5), java.time.Duration.ofSeconds(5),
                java.time.Duration.ofSeconds(5), false, List.of(), secret, null, java.time.Duration.ofMinutes(5));
        if (opts.toString().contains(secret)) {
            throw new AssertionError("ClientOptions.toString leaked bearer token");
        }
    }

    private static void expectInvalid(Runnable fn, String label) {
        try {
            fn.run();
        } catch (StrataException ex) {
            assertEq(ex.kind(), "InvalidArgument", label);
            return;
        }
        throw new AssertionError("FAIL [" + label + "]: expected InvalidArgument StrataException");
    }

    private static void assertEq(Object actual, Object expected, String label) {
        if (actual == null ? expected != null : !actual.equals(expected)) {
            throw new AssertionError("FAIL [" + label + "]: expected=" + expected + ", got=" + actual);
        }
    }
}
