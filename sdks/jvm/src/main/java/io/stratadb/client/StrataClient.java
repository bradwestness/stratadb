package io.stratadb.client;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/** Connect / HTTP-JSON StrataDB JVM client using standard {@link HttpClient}. */
public final class StrataClient implements AutoCloseable {
    public static final int MAX_CLIENT_DOC_BYTES = 2 * 1024 * 1024;

    public record CallResult(Map<String, Object> value, int attempts) {}

    private final String baseUrl;
    private final String defaultNamespace;
    private final String defaultKeyspaceName;
    private final Map<String, Object> defaultKeyspace;
    private final int maxRetries;
    private final TokenProvider.TokenCache tokens;
    private final HttpClient http;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public StrataClient(
            String baseUrl,
            String namespace,
            String keyspace,
            int maxRetries,
            String bearerToken) {
        this(baseUrl, namespace, keyspace, maxRetries, bearerToken, null, Duration.ofSeconds(60));
    }

    public StrataClient(
            String baseUrl,
            String namespace,
            String keyspace,
            int maxRetries,
            String bearerToken,
            TokenProvider tokenProvider,
            Duration tokenRefreshAhead) {
        this.baseUrl = baseUrl.replaceAll("/+$", "");
        this.defaultNamespace = namespace == null || namespace.isEmpty() ? "default" : namespace;
        this.defaultKeyspaceName = keyspace == null || keyspace.isEmpty() ? "default" : keyspace;
        Map<String, Object> ks = new LinkedHashMap<>();
        ks.put("namespace", this.defaultNamespace);
        ks.put("keyspace", this.defaultKeyspaceName);
        this.defaultKeyspace = ks;
        this.maxRetries = Math.max(0, maxRetries);
        this.tokens = new TokenProvider.TokenCache(bearerToken, tokenProvider, tokenRefreshAhead);
        this.http =
                HttpClient.newBuilder()
                        .version(HttpClient.Version.HTTP_1_1)
                        .connectTimeout(Duration.ofSeconds(10))
                        .build();
    }

    /** Returns a typed keyspace handle using the built-in Java 21 {@code record} codec. */
    public <T extends Record> StrataKeyspace<T> keyspace(String keyspace, Class<T> recordClass) {
        return keyspace(keyspace, DocumentCodec.forRecord(recordClass));
    }

    /** Returns a typed keyspace handle using a custom {@link DocumentCodec}. */
    public <T> StrataKeyspace<T> keyspace(String keyspace, DocumentCodec<T> codec) {
        String ks = keyspace == null || keyspace.isEmpty() ? defaultKeyspaceName : keyspace;
        return new StrataKeyspace<>(this, defaultNamespace, ks, codec);
    }

    public CallResult health() {
        return postRpc("/strata.v1.StrataAdmin/Health", Map.of(), false);
    }

    public CallResult getRouting() {
        return postRpc("/strata.v1.StrataAdmin/GetRouting", withDefaults(Map.of(), false), false);
    }

    public CallResult put(Map<String, Object> args) {
        byte[] encoded = MiniJson.stringify(args.get("json")).getBytes(StandardCharsets.UTF_8);
        if (encoded.length > MAX_CLIENT_DOC_BYTES) {
            throw new StrataException(
                    "LimitExceeded",
                    "document size " + encoded.length + " exceeds 2 MiB limit",
                    "DOCUMENT_TOO_LARGE",
                    false,
                    1,
                    null);
        }
        return postRpc("/strata.v1.StrataData/Put", withDefaults(args, true), true);
    }

    public CallResult get(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/Get", withDefaults(args, false), false);
    }

    public CallResult getMany(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/GetMany", withDefaults(args, false), false);
    }

    public CallResult patch(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/Patch", withDefaults(args, true), true);
    }

    public CallResult delete(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/Delete", withDefaults(args, true), true);
    }

    public CallResult scan(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/Scan", withDefaults(args, false), false);
    }

    public CallResult explain(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/Explain", withDefaults(args, false), false);
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            http.close();
        }
    }

    private Map<String, Object> withDefaults(Map<String, Object> args, boolean addIdempotency) {
        Map<String, Object> out = new LinkedHashMap<>(args);
        out.putIfAbsent("keyspace", defaultKeyspace);
        if (addIdempotency) {
            out.putIfAbsent(
                    "idempotency_key", StrataKeyCodec.generateUuidV7(System.currentTimeMillis()));
        }
        return out;
    }

    private CallResult postRpc(String path, Map<String, Object> payload, boolean isWrite) {
        String bodyText = MiniJson.stringify(payload);
        int attempts = 0;
        boolean authRefreshed = false;
        boolean ambiguousWrite = false;
        String pendingToken = null;
        while (true) {
            if (closed.get()) {
                throw new StrataException(
                        "Unavailable",
                        "client is closed",
                        "CLIENT_CLOSED",
                        isWrite && ambiguousWrite,
                        attempts,
                        null);
            }
            attempts++;
            String token = pendingToken != null ? pendingToken : tokens.getToken(false);
            pendingToken = null;
            HttpRequest request = buildHttpRequest(path, bodyText, token, attempts);
            HttpResponse<String> resp;
            try {
                resp = http.send(request, HttpResponse.BodyHandlers.ofString());
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new StrataException(
                        "Unavailable",
                        ex.getMessage() == null ? "request interrupted" : ex.getMessage(),
                        "INTERRUPTED",
                        isWrite,
                        attempts,
                        null);
            } catch (IOException ex) {
                if (isWrite) {
                    ambiguousWrite = true;
                }
                if (attempts <= maxRetries && !closed.get()) {
                    sleepOrThrow(10, attempts, isWrite && ambiguousWrite);
                    continue;
                }
                throw new StrataException(
                        "Unavailable",
                        ex.getMessage() == null ? ex.toString() : ex.getMessage(),
                        "CONNECTION_ERROR",
                        isWrite && ambiguousWrite,
                        attempts,
                        null);
            }

            int status = resp.statusCode();
            String raw = resp.body();
            if (status == 401 && tokens.canRefresh() && !authRefreshed) {
                authRefreshed = true;
                pendingToken = tokens.refreshIfMatches(token);
                continue;
            }
            if (status == 200) {
                Map<String, Object> parsed = parseJsonObjectStrict(raw, attempts);
                if ("UNSPECIFIED".equals(parsed.get("mode"))) {
                    throw new StrataException(
                            "Internal",
                            "server returned UNSPECIFIED enum value",
                            "UNSPECIFIED_ENUM",
                            false,
                            attempts,
                            null);
                }
                return new CallResult(parsed, attempts);
            }
            Map<String, Object> parsed = parseJsonObjectBestEffort(raw);
            StrataException err = StrataException.fromHttpStatus(status, parsed, attempts);
            if ((status == 429 || status == 503) && attempts <= maxRetries && !closed.get()) {
                int waitMs = err.retryAfterMs() == null ? 10 : err.retryAfterMs();
                sleepOrThrow(Math.max(1, Math.min(waitMs, 200)), attempts, isWrite && ambiguousWrite);
                continue;
            }
            throw err;
        }
    }

    private HttpRequest buildHttpRequest(
            String path, String bodyText, String token, int attempts) {
        try {
            HttpRequest.Builder builder =
                    HttpRequest.newBuilder()
                            .uri(URI.create(baseUrl + path))
                            .timeout(Duration.ofSeconds(10))
                            .header("Content-Type", "application/json")
                            .POST(HttpRequest.BodyPublishers.ofString(bodyText));
            if (token != null) {
                TokenProvider.TokenCache.validateToken(token);
                builder.header("Authorization", "Bearer " + token);
            }
            return builder.build();
        } catch (IllegalArgumentException ex) {
            throw new StrataException(
                    "InvalidArgument",
                    ex.getMessage() == null ? ex.toString() : ex.getMessage(),
                    "INVALID_REQUEST",
                    false,
                    attempts,
                    null);
        }
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> parseJsonObjectStrict(String raw, int attempts) {
        if (raw == null || raw.isBlank()) {
            return Map.of();
        }
        Object parsed;
        try {
            parsed = MiniJson.parse(raw);
        } catch (RuntimeException ex) {
            throw new StrataException(
                    "Deserialization",
                    "invalid JSON response body: "
                            + (ex.getMessage() == null ? ex.toString() : ex.getMessage()),
                    "INVALID_JSON",
                    false,
                    attempts,
                    null);
        }
        if (!(parsed instanceof Map<?, ?>)) {
            throw new StrataException(
                    "Deserialization",
                    "expected JSON object response body",
                    "INVALID_JSON",
                    false,
                    attempts,
                    null);
        }
        return (Map<String, Object>) parsed;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> parseJsonObjectBestEffort(String raw) {
        if (raw == null || raw.isBlank()) {
            return Map.of();
        }
        try {
            Object parsed = MiniJson.parse(raw);
            if (parsed instanceof Map<?, ?>) {
                return (Map<String, Object>) parsed;
            }
        } catch (RuntimeException ignored) {
            // Preserve non-JSON proxy/gateway response body for status classification.
        }
        return Map.of("message", raw);
    }

    private static void sleepOrThrow(int ms, int attempts, boolean outcomeUnknown) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new StrataException(
                    "Unavailable",
                    "retry wait interrupted",
                    "INTERRUPTED",
                    outcomeUnknown,
                    attempts,
                    null);
        }
    }
}
