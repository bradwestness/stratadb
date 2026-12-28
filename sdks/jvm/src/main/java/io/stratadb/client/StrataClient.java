package io.stratadb.client;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/** Connect / HTTP-JSON StrataDB JVM client using standard {@link HttpClient}. */
public final class StrataClient {
    public static final int MAX_CLIENT_DOC_BYTES = 2 * 1024 * 1024;

    public record CallResult(Map<String, Object> value, int attempts) {}

    private final String baseUrl;
    private final Map<String, Object> defaultKeyspace;
    private final int maxRetries;
    private final String bearerToken;
    private final HttpClient http;

    public StrataClient(
            String baseUrl,
            String namespace,
            String keyspace,
            int maxRetries,
            String bearerToken) {
        this.baseUrl = baseUrl.replaceAll("/+$", "");
        Map<String, Object> ks = new LinkedHashMap<>();
        ks.put("namespace", namespace == null || namespace.isEmpty() ? "default" : namespace);
        ks.put("keyspace", keyspace == null || keyspace.isEmpty() ? "default" : keyspace);
        this.defaultKeyspace = ks;
        this.maxRetries = Math.max(0, maxRetries);
        this.bearerToken = bearerToken;
        this.http =
                HttpClient.newBuilder()
                        .version(HttpClient.Version.HTTP_1_1)
                        .connectTimeout(Duration.ofSeconds(10))
                        .build();
    }

    public CallResult health() {
        return postRpc("/strata.v1.StrataAdmin/Health", Map.of());
    }

    public CallResult getRouting() {
        return postRpc("/strata.v1.StrataAdmin/GetRouting", withDefaults(Map.of(), false));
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
        return postRpc("/strata.v1.StrataData/Put", withDefaults(args, true));
    }

    public CallResult get(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/Get", withDefaults(args, false));
    }

    public CallResult getMany(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/GetMany", withDefaults(args, false));
    }

    public CallResult patch(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/Patch", withDefaults(args, true));
    }

    public CallResult delete(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/Delete", withDefaults(args, true));
    }

    public CallResult scan(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/Scan", withDefaults(args, false));
    }

    public CallResult explain(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/Explain", withDefaults(args, false));
    }

    private Map<String, Object> withDefaults(Map<String, Object> args, boolean addIdempotency) {
        Map<String, Object> out = new LinkedHashMap<>(args);
        out.putIfAbsent("keyspace", defaultKeyspace);
        if (addIdempotency) {
            out.putIfAbsent("idempotency_key", StrataKeyCodec.generateUuidV7(System.currentTimeMillis()));
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private CallResult postRpc(String path, Map<String, Object> payload) {
        String bodyText = MiniJson.stringify(payload);
        int attempts = 0;
        while (true) {
            attempts++;
            try {
                HttpRequest.Builder builder =
                        HttpRequest.newBuilder()
                                .uri(URI.create(baseUrl + path))
                                .timeout(Duration.ofSeconds(10))
                                .header("Content-Type", "application/json")
                                .POST(HttpRequest.BodyPublishers.ofString(bodyText));
                if (bearerToken != null && !bearerToken.isEmpty()) {
                    builder.header("Authorization", "Bearer " + bearerToken);
                }
                HttpResponse<String> resp =
                        http.send(builder.build(), HttpResponse.BodyHandlers.ofString());
                String raw = resp.body();
                Map<String, Object> parsed =
                        raw == null || raw.isBlank()
                                ? Map.of()
                                : (Map<String, Object>) MiniJson.parse(raw);

                int status = resp.statusCode();
                if (status == 200) {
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
                StrataException err = StrataException.fromHttpStatus(status, parsed, attempts);
                if ((status == 429 || status == 503) && attempts <= maxRetries) {
                    int waitMs = err.retryAfterMs() == null ? 10 : err.retryAfterMs();
                    sleepMs(Math.max(1, Math.min(waitMs, 200)));
                    continue;
                }
                throw err;
            } catch (StrataException se) {
                throw se;
            } catch (Exception ex) {
                if (attempts <= maxRetries) {
                    sleepMs(10);
                    continue;
                }
                throw new StrataException(
                        "Unavailable",
                        ex.getMessage() == null ? ex.toString() : ex.getMessage(),
                        "CONNECTION_ERROR",
                        true,
                        attempts,
                        null);
            }
        }
    }

    private static void sleepMs(int ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
