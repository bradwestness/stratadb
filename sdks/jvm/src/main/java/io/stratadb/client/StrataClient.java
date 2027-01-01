package io.stratadb.client;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/** Connect / HTTP-JSON StrataDB JVM client using standard {@link HttpClient}. */
public final class StrataClient implements AutoCloseable {
    public static final int MAX_CLIENT_DOC_BYTES = 2 * 1024 * 1024;

    public record CallResult(Map<String, Object> value, int attempts) {}

    public record ClientOptions(
            String baseUrl,
            List<String> additionalEndpoints,
            String zone,
            String namespace,
            String keyspace,
            int maxRetries,
            Duration operationTimeout,
            Duration attemptTimeout,
            Duration writeRetryWindow,
            boolean validateOnStart,
            List<String> preRegisteredKeyspaces,
            String bearerToken,
            TokenProvider tokenProvider,
            Duration tokenRefreshAhead) {
        public static ClientOptions of(String baseUrl) {
            return new ClientOptions(
                    baseUrl, List.of(), null, "default", "default", 49,
                    Duration.ofSeconds(30), Duration.ofSeconds(5), Duration.ofMinutes(4),
                    false, List.of(), null, null, Duration.ofMinutes(5));
        }

        @Override
        public String toString() { return "ClientOptions[baseUrl=" + baseUrl + ", bearerToken=" + (bearerToken == null ? "null" : "<redacted>") + "]"; }
    }

    private final String baseUrl;
    private final String zone;
    private final String defaultNamespace;
    private final String defaultKeyspaceName;
    private final Map<String, Object> defaultKeyspace;
    private final int maxRetries;
    private final Duration operationTimeout;
    private final Duration attemptTimeout;
    private final Duration writeRetryWindow;
    private final boolean validateOnStart;
    private final List<String> preRegisteredKeyspaces;
    private final TokenProvider.TokenCache tokens;
    private final StrataRouting routing;
    private final HttpClient http;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public StrataClient(ClientOptions opts) {
        this.baseUrl = StrataRouting.normalizeUrl(opts.baseUrl());
        this.zone = opts.zone();
        this.defaultNamespace =
                opts.namespace() == null || opts.namespace().isEmpty() ? "default" : opts.namespace();
        this.defaultKeyspaceName =
                opts.keyspace() == null || opts.keyspace().isEmpty() ? "default" : opts.keyspace();
        Map<String, Object> ks = new LinkedHashMap<>();
        ks.put("namespace", this.defaultNamespace);
        ks.put("keyspace", this.defaultKeyspaceName);
        this.defaultKeyspace = ks;
        this.maxRetries = Math.max(0, opts.maxRetries());
        this.operationTimeout =
                opts.operationTimeout() != null && !opts.operationTimeout().isNegative() && !opts.operationTimeout().isZero()
                        ? opts.operationTimeout()
                        : Duration.ofSeconds(30);
        this.attemptTimeout =
                opts.attemptTimeout() != null && !opts.attemptTimeout().isNegative() && !opts.attemptTimeout().isZero()
                        ? opts.attemptTimeout()
                        : Duration.ofSeconds(5);
        this.writeRetryWindow =
                opts.writeRetryWindow() != null && !opts.writeRetryWindow().isNegative() && !opts.writeRetryWindow().isZero()
                        ? opts.writeRetryWindow()
                        : Duration.ofMinutes(4);
        this.validateOnStart = opts.validateOnStart();
        this.preRegisteredKeyspaces =
                opts.preRegisteredKeyspaces() == null ? List.of() : List.copyOf(opts.preRegisteredKeyspaces());
        this.tokens =
                new TokenProvider.TokenCache(
                        opts.bearerToken(),
                        opts.tokenProvider(),
                        opts.tokenRefreshAhead() != null ? opts.tokenRefreshAhead() : Duration.ofMinutes(5));
        this.routing = new StrataRouting(this.baseUrl, opts.additionalEndpoints(), opts.zone());
        this.http =
                HttpClient.newBuilder()
                        .version(HttpClient.Version.HTTP_1_1)
                        .followRedirects(HttpClient.Redirect.NEVER)
                        .connectTimeout(this.attemptTimeout)
                        .build();
    }

    public StrataClient(
            String baseUrl, String namespace, String keyspace, int maxRetries, String bearerToken) {
        this(baseUrl, namespace, keyspace, maxRetries, bearerToken, null, Duration.ofMinutes(5));
    }

    public StrataClient(
            String baseUrl,
            String namespace,
            String keyspace,
            int maxRetries,
            String bearerToken,
            TokenProvider tokenProvider,
            Duration tokenRefreshAhead) {
        this(
                new ClientOptions(
                        baseUrl,
                        List.of(),
                        null,
                        namespace,
                        keyspace,
                        maxRetries,
                        Duration.ofSeconds(30),
                        Duration.ofSeconds(5),
                        Duration.ofMinutes(4),
                        false,
                        List.of(),
                        bearerToken,
                        tokenProvider,
                        tokenRefreshAhead));
    }

    public String zone() {
        return zone;
    }

    public Duration operationTimeout() {
        return operationTimeout;
    }

    public Duration attemptTimeout() {
        return attemptTimeout;
    }

    public Duration writeRetryWindow() {
        return writeRetryWindow;
    }

    public int maxRetries() {
        return maxRetries;
    }

    /** Validates pre-registered keyspaces at startup when {@code validateOnStart} is enabled. */
    public void start() {
        if (!validateOnStart) return;
        for (String raw : preRegisteredKeyspaces) {
            int slash = raw.indexOf('/');
            String ns = slash > 0 ? raw.substring(0, slash) : defaultNamespace;
            String ks = slash > 0 ? raw.substring(slash + 1) : raw;
            describeKeyspace(ns, ks);
        }
    }

    public <T extends Record> StrataKeyspace<T> keyspace(String keyspace, Class<T> recordClass) {
        return keyspace(keyspace, DocumentCodec.forRecord(recordClass));
    }

    public <T> StrataKeyspace<T> keyspace(String keyspace, DocumentCodec<T> codec) {
        String ks = keyspace == null || keyspace.isEmpty() ? defaultKeyspaceName : keyspace;
        return new StrataKeyspace<>(this, defaultNamespace, ks, codec);
    }

    public StrataAdminClient admin() {
        return new StrataAdminClient(this);
    }

    String defaultNamespace() {
        return defaultNamespace;
    }

    String defaultKeyspaceName() {
        return defaultKeyspaceName;
    }

    public CallResult health() {
        return postRpc("/strata.v1.StrataAdmin/Health", Map.of(), false);
    }

    public CallResult getRouting() {
        CallResult res =
                postRpc("/strata.v1.StrataAdmin/GetRouting", withDefaults(Map.of(), false), false);
        routing.updateRoutes(defaultNamespace + "/" + defaultKeyspaceName, res.value());
        return res;
    }

    public CallResult describeKeyspace(String namespace, String keyspace) {
        String ns = namespace == null || namespace.isEmpty() ? defaultNamespace : namespace;
        String ks = keyspace == null || keyspace.isEmpty() ? defaultKeyspaceName : keyspace;
        return postRpc(
                "/strata.v1.StrataAdmin/DescribeKeyspace",
                Map.of("keyspace", Map.of("namespace", ns, "keyspace", ks)),
                false);
    }

    /** Validates index queryability via 10 s cached {@code DescribeKeyspace} ({@code IX-01}..{@code IX-06}). */
    public void checkIndexQueryable(
            String namespace, String keyspace, String indexName, boolean allowPartial) {
        resolveIndexScope(namespace, keyspace, indexName, allowPartial);
    }

    @SuppressWarnings("unchecked")
    String resolveIndexScope(
            String namespace, String keyspace, String indexName, boolean allowPartial) {
        String ns = namespace == null || namespace.isEmpty() ? defaultNamespace : namespace;
        String ks = keyspace == null || keyspace.isEmpty() ? defaultKeyspaceName : keyspace;
        String cacheKey = ns + "/" + ks;
        Map<String, Object> spec = routing.getCachedSchema(cacheKey);
        if (spec == null) {
            CallResult res = describeKeyspace(ns, ks);
            Object rawSpec = res.value().get("spec");
            if (!(rawSpec instanceof Map<?, ?> m)) {
                throw new StrataException(
                        "IndexNotQueryable", "index " + indexName + " missing", "MISSING", false, 1, null);
            }
            spec = (Map<String, Object>) m;
            routing.putCachedSchema(cacheKey, spec);
        }
        return StrataRouting.validateIndexSpec(spec, indexName, allowPartial);
    }

    public CallResult put(Map<String, Object> args) {
        validateRawTtl(args);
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
        validateRawTtl(args);
        return postRpc("/strata.v1.StrataData/Patch", withDefaults(args, true), true);
    }

    public CallResult delete(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/Delete", withDefaults(args, true), true);
    }

    public CallResult deleteRange(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/DeleteRange", withDefaults(args, false), true, false);
    }

    public CallResult batch(Map<String, Object> args) {
        StrataRouting.validateBatchTtls(args);
        return postRpc("/strata.v1.StrataData/Batch", withDefaults(args, true), true);
    }

    public CallResult scan(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/Scan", withDefaults(args, false), false);
    }

    public CallResult explain(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/Explain", withDefaults(args, false), false);
    }

    public CallResult snapshot(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataData/Snapshot", withDefaults(args, false), false);
    }

    public StrataQueryClient query() {
        return new StrataQueryClient(this);
    }

    public CallResult ensureConsumer(
            String consumerGroup, String principal, String namespace, String keyspace) {
        String ns = namespace == null || namespace.isEmpty() ? defaultNamespace : namespace;
        String ks = keyspace == null || keyspace.isEmpty() ? defaultKeyspaceName : keyspace;
        String p = principal == null || principal.isEmpty() ? "jvm-sdk" : principal;
        return postRpc(
                "/strata.v1.StrataAdmin/EnsureConsumer",
                Map.of(
                        "keyspace", Map.of("namespace", ns, "keyspace", ks),
                        "consumer_group", consumerGroup,
                        "principal", p),
                false);
    }

    public CallResult subscribeBatch(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataFeed/Subscribe", withDefaults(args, false), false);
    }

    public CallResult checkpoint(Map<String, Object> args) {
        return postRpc("/strata.v1.StrataFeed/Checkpoint", withDefaults(args, false), false);
    }

    public CallResult getCheckpoints(String consumerGroup, String namespace, String keyspace) {
        String ns = namespace == null || namespace.isEmpty() ? defaultNamespace : namespace;
        String ks = keyspace == null || keyspace.isEmpty() ? defaultKeyspaceName : keyspace;
        return postRpc(
                "/strata.v1.StrataFeed/GetCheckpoints",
                Map.of(
                        "keyspace", Map.of("namespace", ns, "keyspace", ks),
                        "consumer_group", consumerGroup),
                false);
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            http.close();
        }
    }

    private static void validateRawTtl(Map<String, Object> args) {
        if (args.get("ttl_seconds") instanceof Number n) {
            StrataRouting.validateTtlSeconds(n.longValue());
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

    void updateRoutesFor(String ksKey, Map<String, Object> routingResp) {
        routing.updateRoutes(ksKey, routingResp);
    }

    CallResult postRpc(String path, Map<String, Object> payload, boolean isWrite) {
        return postRpc(path, payload, isWrite, true);
    }

    CallResult postRpc(String path, Map<String, Object> payload, boolean isWrite, boolean idempotent) {
        String bodyText = MiniJson.stringify(payload);
        String ksKey = extractKsKey(payload);
        String partitionId = payload.get("partition_id") instanceof String s && !s.isEmpty() ? s : null;
        boolean eventual =
                !isWrite
                        && payload.get("consistency") instanceof String cs
                        && "eventual".equalsIgnoreCase(cs);
        String endpoint = routing.selectEndpoint(ksKey, partitionId, eventual);
        int maxAttempts = maxRetries + 1;
        long deadlineNanos =
                isWrite && writeRetryWindow.compareTo(operationTimeout) < 0
                        ? writeRetryWindow.toNanos()
                        : operationTimeout.toNanos();
        long started = System.nanoTime();
        int attempts = 0;
        int immediateRedirects = 0;
        boolean authRefreshed = false;
        boolean ambiguousWrite = false;
        String pendingToken = null;
        boolean hasPendingToken = false;
        String lastErr = "operation timed out";

        while ((attempts < maxAttempts || hasPendingToken)
                && (System.nanoTime() - started) < deadlineNanos) {
            if (closed.get()) {
                throw new StrataException(
                        "Unavailable", "client is closed", "CLIENT_CLOSED", isWrite && ambiguousWrite, attempts, null);
            }
            attempts++;
            String token = hasPendingToken ? pendingToken : tokens.getToken(false);
            hasPendingToken = false;
            pendingToken = null;
            HttpRequest request = StrataRouting.buildHttpRequest(endpoint, path, bodyText, token, attemptTimeout, attempts);
            int status;
            String raw;
            try {
                HttpResponse<InputStream> resp = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
                status = resp.statusCode();
                raw = EndpointPolicy.readBoundedBody(resp, attempts);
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
                ambiguousWrite |= isWrite;
                lastErr = ex.getMessage() == null ? ex.toString() : ex.getMessage();
                if (routing.recordFailure(endpoint)) {
                    endpoint = routing.nextAlternateSeed(endpoint);
                }
                if ((!isWrite || idempotent)
                        && attempts < maxAttempts
                        && !closed.get()
                        && (System.nanoTime() - started) < deadlineNanos) {
                    StrataRouting.sleepOrThrow(StrataRouting.computeBackoffMs(attempts, null), attempts, isWrite && ambiguousWrite);
                    continue;
                }
                throw new StrataException(
                        "Timeout", lastErr, "TIMEOUT", isWrite && ambiguousWrite, attempts, null);
            }

            if (status == 401 && tokens.canRefresh() && !authRefreshed) {
                authRefreshed = true;
                pendingToken = tokens.refreshIfMatches(token);
                hasPendingToken = true;
                continue;
            }
            if (status == 200) {
                routing.recordSuccess(endpoint);
                Map<String, Object> parsed = StrataRouting.parseJsonObjectStrict(raw, attempts);
                if ("UNSPECIFIED".equals(parsed.get("mode"))) {
                    throw new StrataException(
                            "Internal", "server returned UNSPECIFIED enum value", "UNSPECIFIED_ENUM", false, attempts, null);
                }
                if (isWrite) {
                    StrataException.verifyAchievedDurability(payload.get("durability"), parsed, attempts);
                }
                return new CallResult(parsed, attempts);
            }
            Map<String, Object> parsed = StrataRouting.parseJsonObjectBestEffort(raw);
            StrataException err = StrataException.fromHttpStatus(status, parsed, attempts);
            if ("Moved".equals(err.kind()) || "NotOwner".equals(err.kind())) {
                lastErr = err.getMessage();
                String prevEp = endpoint;
                String cand = routing.resolveRedirect(ksKey, partitionId, parsed, err.redirectEndpoint());
                if (StrataRouting.isHttpEndpoint(cand) && !cand.equals(prevEp)) {
                    endpoint = cand;
                } else {
                    if (!"/strata.v1.StrataAdmin/GetRouting".equals(path) && payload.get("keyspace") instanceof Map<?, ?> ksMap) {
                        try {
                            CallResult r = postRpc("/strata.v1.StrataAdmin/GetRouting", Map.of("keyspace", ksMap), false);
                            routing.updateRoutes(ksKey, r.value());
                        } catch (RuntimeException ignored) {}
                    }
                    String refreshed = routing.selectEndpoint(ksKey, partitionId, eventual);
                    endpoint = !refreshed.equals(prevEp)
                            ? refreshed
                            : routing.selectFallbackEndpoint(ksKey, partitionId, prevEp);
                }
                if (immediateRedirects < StrataRouting.MAX_IMMEDIATE_REDIRECTS) {
                    immediateRedirects++;
                } else {
                    StrataRouting.sleepOrThrow(StrataRouting.computeBackoffMs(attempts, err.retryAfterMs()), attempts, isWrite && ambiguousWrite);
                }
                continue;
            }
            if (status == 503 && isWrite && !idempotent) {
                throw new StrataException("Unavailable", err.getMessage(), err.reason(), true, attempts, null);
            }
            if ((status == 429 || status == 503) && attempts < maxAttempts && !closed.get()) {
                ambiguousWrite |= isWrite;
                lastErr = err.getMessage();
                if (routing.recordFailure(endpoint)) {
                    endpoint = routing.nextAlternateSeed(endpoint);
                }
                StrataRouting.sleepOrThrow(StrataRouting.computeBackoffMs(attempts, err.retryAfterMs()), attempts, isWrite && ambiguousWrite);
                continue;
            }
            throw err;
        }
        throw new StrataException("Timeout", lastErr, "TIMEOUT", isWrite && ambiguousWrite, attempts, null);
    }

    private String extractKsKey(Map<String, Object> payload) {
        if (payload.get("keyspace") instanceof Map<?, ?> m
                && m.get("namespace") instanceof String ns
                && m.get("keyspace") instanceof String ks) {
            return ns + "/" + ks;
        }
        return defaultNamespace + "/" + defaultKeyspaceName;
    }
}
