package io.stratadb.client;

import java.net.URI;
import java.net.http.HttpRequest;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Multi-endpoint routing state, full-jitter retry backoff, TTL &amp; key validation,
 * 10 s index schema cache, and local query advisor ({@code specs/client-behavior.md}).
 */
public final class StrataRouting {
    public static final int MAX_IMMEDIATE_REDIRECTS = 3;
    public static final long SCHEMA_CACHE_TTL_NANOS = Duration.ofSeconds(10).toNanos();

    public record QueryRecommendation(String code, String severity, String message) {}

    private record CachedSchema(Map<String, Object> spec, long fetchedAtNanos) {}

    private record ReplicaEndpoint(String addr, String zone) {}

    private record PartitionRouteEntry(
            String partitionId, String ownerAddr, String ownerZone, List<ReplicaEndpoint> replicas) {}

    private final List<String> seeds;
    private final EndpointPolicy policy;
    private final String zone;
    private final Map<String, Integer> failures = new HashMap<>();
    private final Map<String, List<PartitionRouteEntry>> routes = new HashMap<>();
    private final Map<String, CachedSchema> schemas = new HashMap<>();
    private int cursor = 0;

    public StrataRouting(String primaryUrl, List<String> additionalEndpoints) {
        this(primaryUrl, additionalEndpoints, null);
    }

    public StrataRouting(String primaryUrl, List<String> additionalEndpoints, String zone) {
        List<String> all = new ArrayList<>();
        all.add(EndpointPolicy.normalizeSeedUrl(primaryUrl));
        if (additionalEndpoints != null) {
            for (String ep : additionalEndpoints) {
                if (ep == null || ep.isBlank()) continue;
                String norm = EndpointPolicy.normalizeSeedUrl(ep);
                if (!all.contains(norm)) {
                    all.add(norm);
                }
            }
        }
        this.seeds = List.copyOf(all);
        this.policy = new EndpointPolicy(this.seeds);
        this.zone = zone != null && !zone.isBlank() ? zone.trim() : null;
    }

    public static String normalizeUrl(String raw) {
        return EndpointPolicy.normalizeSeedUrl(raw);
    }

    public static boolean isHttpEndpoint(String raw) {
        return EndpointPolicy.parseEndpoint(raw) != null;
    }

    /** Validates TTL is whole seconds >= 1 ({@code TT-05}). */
    public static long validateTtl(Duration ttl) {
        if (ttl == null || ttl.isNegative() || ttl.isZero() || ttl.getNano() != 0) {
            throw new StrataException(
                    "InvalidArgument",
                    "TTL must be whole seconds >= 1 s (got " + ttl + ")",
                    "INVALID_TTL",
                    false,
                    1,
                    null);
        }
        return ttl.getSeconds();
    }

    public static void validateTtlSeconds(Long ttlSeconds) {
        if (ttlSeconds != null && ttlSeconds < 1L) {
            throw new StrataException(
                    "InvalidArgument",
                    "ttl_seconds must be >= 1",
                    "INVALID_TTL",
                    false,
                    1,
                    null);
        }
    }

    /** Normalizes key components, converting UTC instants to {@code $ts} and rejecting naive {@link LocalDateTime} and {@code NaN}. */
    public static List<Object> normalizeKeyComponents(List<Object> components) {
        List<Object> out = new ArrayList<>(components.size());
        for (Object part : components) {
            if (part instanceof LocalDateTime) {
                throw new StrataException(
                        "InvalidArgument",
                        "naive LocalDateTime is rejected in tuple keys; pass Instant or OffsetDateTime",
                        "NAIVE_DATETIME",
                        false,
                        1,
                        null);
            } else if (part instanceof Instant inst) {
                long micros = inst.getEpochSecond() * 1_000_000L + (inst.getNano() / 1_000L);
                out.add(Map.of("$ts", micros));
            } else if (part instanceof OffsetDateTime odt) {
                Instant inst = odt.toInstant();
                long micros = inst.getEpochSecond() * 1_000_000L + (inst.getNano() / 1_000L);
                out.add(Map.of("$ts", micros));
            } else if (part instanceof ZonedDateTime zdt) {
                Instant inst = zdt.toInstant();
                long micros = inst.getEpochSecond() * 1_000_000L + (inst.getNano() / 1_000L);
                out.add(Map.of("$ts", micros));
            } else if (part instanceof Double d && d.isNaN()) {
                throw new StrataException("InvalidArgument", "NaN is rejected in tuple keys");
            } else if (part instanceof Float f && f.isNaN()) {
                throw new StrataException("InvalidArgument", "NaN is rejected in tuple keys");
            } else {
                out.add(part);
            }
        }
        return out;
    }

    /** Full-jitter retry backoff ({@code 50..2000 ms}, or {@code retryAfterMs * [1.0, 1.2]}). */
    public static int computeBackoffMs(int attempt, Integer retryAfterMs) {
        if (retryAfterMs != null && retryAfterMs > 0) {
            double jitter = 1.0 + ThreadLocalRandom.current().nextDouble() * 0.2;
            return Math.max(1, (int) Math.round(retryAfterMs * jitter));
        }
        int shift = Math.min(Math.max(0, attempt - 1), 6);
        int ceiling = Math.min(50 << shift, 2000);
        return ThreadLocalRandom.current().nextInt(1, ceiling + 1);
    }

    /** Local query-metrics advisor ({@code QM-03}..{@code QM-04}). */
    public static List<QueryRecommendation> analyzeQuery(
            StrataKeyspace.QueryMetrics metrics, boolean hasFilter) {
        if (metrics == null) {
            return List.of();
        }
        List<QueryRecommendation> recs = new ArrayList<>();
        long denom = Math.max(1L, metrics.docsReturned());
        if (hasFilter && metrics.keysExamined() >= 100L && metrics.keysExamined() >= denom * 10L) {
            recs.add(
                    new QueryRecommendation(
                            "LOW_SELECTIVITY_FILTER",
                            "warn",
                            "Filter examined "
                                    + metrics.keysExamined()
                                    + " keys for "
                                    + metrics.docsReturned()
                                    + " returned docs; consider a secondary index."));
        }
        if (metrics.seeks() > 16L) {
            recs.add(
                    new QueryRecommendation(
                            "HIGH_SEEK_COUNT",
                            "info",
                            "Scan performed "
                                    + metrics.seeks()
                                    + " seeks; consider narrowing wildcard positions."));
        }
        return recs;
    }

    public synchronized String selectEndpoint(String ksKey) {
        return selectEndpoint(ksKey, null, false);
    }

    public synchronized String selectEndpoint(String ksKey, String partitionId) {
        return selectEndpoint(ksKey, partitionId, false);
    }

    public synchronized String selectEndpoint(String ksKey, String partitionId, boolean eventual) {
        List<PartitionRouteEntry> parts = routes.get(ksKey);
        if (parts != null && !parts.isEmpty()) {
            PartitionRouteEntry chosen = parts.get(0);
            if (partitionId != null && !partitionId.isEmpty()) {
                for (PartitionRouteEntry p : parts) {
                    if (partitionId.equals(p.partitionId())) {
                        chosen = p;
                        break;
                    }
                }
            }
            if (eventual) {
                if (zone != null) {
                    for (ReplicaEndpoint rep : chosen.replicas()) {
                        if (zone.equals(rep.zone()) && !rep.addr().isEmpty()) {
                            return rep.addr();
                        }
                    }
                    if (zone.equals(chosen.ownerZone()) && !chosen.ownerAddr().isEmpty()) {
                        return chosen.ownerAddr();
                    }
                }
                for (ReplicaEndpoint rep : chosen.replicas()) {
                    if (!rep.addr().isEmpty()) {
                        return rep.addr();
                    }
                }
            }
            if (!chosen.ownerAddr().isEmpty()) {
                return chosen.ownerAddr();
            }
        }
        return seeds.get(cursor % seeds.size());
    }

    public synchronized String selectFallbackEndpoint(
            String ksKey, String partitionId, String prevEndpoint) {
        String owner = selectEndpoint(ksKey, partitionId, false);
        if (!owner.equals(prevEndpoint)) {
            return owner;
        }
        List<PartitionRouteEntry> parts = routes.get(ksKey);
        if (parts != null) {
            for (PartitionRouteEntry p : parts) {
                if (!p.ownerAddr().isEmpty() && !p.ownerAddr().equals(prevEndpoint)) {
                    return p.ownerAddr();
                }
            }
        }
        return nextAlternateSeed(prevEndpoint);
    }

    public synchronized void updateRoutes(String ksKey, Map<String, Object> routingResp) {
        Object parts = routingResp.get("partitions");
        if (!(parts instanceof List<?> list)) return;
        List<PartitionRouteEntry> parsed = new ArrayList<>();
        for (Object item : list) {
            if (!(item instanceof Map<?, ?> m)) continue;
            if (Boolean.TRUE.equals(m.get("sealed"))) continue;
            String pid = m.get("partition_id") instanceof String s ? s : "";
            String ownerRaw = m.get("owner_addr") instanceof String s ? s : "";
            String validOwner = policy.validateRouteEndpoint(ownerRaw);
            String ownerAddr = validOwner != null ? validOwner : "";
            String ownerZone = m.get("owner_zone") instanceof String s ? s : "";
            List<?> repAddrs = m.get("replica_addrs") instanceof List<?> l ? l : List.of();
            List<?> repZones = m.get("replica_zones") instanceof List<?> l ? l : List.of();
            List<ReplicaEndpoint> replicas = new ArrayList<>();
            for (int i = 0; i < repAddrs.size(); i++) {
                if (repAddrs.get(i) instanceof String ra) {
                    String validRep = policy.validateRouteEndpoint(ra);
                    if (validRep != null) {
                        String rz = i < repZones.size() && repZones.get(i) instanceof String s ? s : "";
                        replicas.add(new ReplicaEndpoint(validRep, rz));
                    }
                }
            }
            if (!ownerAddr.isEmpty() || !replicas.isEmpty()) {
                parsed.add(new PartitionRouteEntry(pid, ownerAddr, ownerZone, List.copyOf(replicas)));
            }
        }
        if (!parsed.isEmpty()) {
            routes.put(ksKey, List.copyOf(parsed));
        }
    }

    @SuppressWarnings("unchecked")
    public synchronized String resolveRedirect(
            String ksKey, String partitionId, Map<String, Object> parsed, String fallback) {
        if (parsed != null && parsed.get("moved") instanceof Map<?, ?> moved) {
            updateRoutes(ksKey, (Map<String, Object>) moved);
        }
        String validFb = policy.validateRouteEndpoint(fallback);
        if (validFb != null) {
            return validFb;
        }
        if (parsed != null && parsed.get("not_owner") instanceof Map<?, ?> no) {
            if (no.get("owner_node") instanceof String on) {
                String validOwner = policy.validateRouteEndpoint(on);
                if (validOwner != null) {
                    return validOwner;
                }
            }
            if (no.get("replica_hints") instanceof List<?> hints) {
                for (Object h : hints) {
                    if (h instanceof String hs) {
                        String validHint = policy.validateRouteEndpoint(hs);
                        if (validHint != null) {
                            return validHint;
                        }
                    }
                }
            }
        }
        return selectEndpoint(ksKey, partitionId);
    }

    public synchronized void recordSuccess(String endpoint) {
        failures.remove(endpoint);
    }

    public synchronized boolean recordFailure(String endpoint) {
        int count = failures.getOrDefault(endpoint, 0) + 1;
        failures.put(endpoint, count);
        if (count >= 2 && seeds.size() > 1) {
            failures.put(endpoint, 0);
            return true;
        }
        return false;
    }

    public synchronized String nextAlternateSeed(String current) {
        if (seeds.size() <= 1) return current;
        for (int i = 0; i < seeds.size(); i++) {
            cursor = (cursor + 1) % seeds.size();
            String cand = seeds.get(cursor);
            if (!cand.equals(current)) return cand;
        }
        return current;
    }

    public synchronized Map<String, Object> getCachedSchema(String ksKey) {
        CachedSchema entry = schemas.get(ksKey);
        if (entry == null) return null;
        if (System.nanoTime() - entry.fetchedAtNanos() > SCHEMA_CACHE_TTL_NANOS) {
            schemas.remove(ksKey);
            return null;
        }
        return entry.spec();
    }

    public synchronized void putCachedSchema(String ksKey, Map<String, Object> spec) {
        schemas.put(ksKey, new CachedSchema(spec, System.nanoTime()));
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> parseJsonObjectStrict(String raw, int attempts) {
        if (raw == null || raw.isBlank()) return Map.of();
        try {
            Object parsed = MiniJson.parse(raw);
            if (!(parsed instanceof Map<?, ?>)) {
                throw new StrataException("Deserialization", "expected JSON object response body", "INVALID_JSON", false, attempts, null);
            }
            return (Map<String, Object>) parsed;
        } catch (StrataException se) {
            throw se;
        } catch (RuntimeException ex) {
            throw new StrataException("Deserialization", "invalid JSON response body: " + ex.getMessage(), "INVALID_JSON", false, attempts, null);
        }
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> parseJsonObjectBestEffort(String raw) {
        if (raw == null || raw.isBlank()) return Map.of();
        try {
            Object parsed = MiniJson.parse(raw);
            if (parsed instanceof Map<?, ?>) return (Map<String, Object>) parsed;
        } catch (RuntimeException ignored) {
            // Preserve non-JSON proxy/gateway response body.
        }
        return Map.of("message", raw);
    }

    static void sleepOrThrow(int ms, int attempts, boolean outcomeUnknown) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new StrataException("Unavailable", "retry wait interrupted", "INTERRUPTED", outcomeUnknown, attempts, null);
        }
    }

    static HttpRequest buildHttpRequest(
            String endpoint,
            String path,
            String bodyText,
            String token,
            Duration attemptTimeout,
            int attempts) {
        try {
            HttpRequest.Builder builder =
                    HttpRequest.newBuilder()
                            .uri(URI.create(endpoint + path))
                            .timeout(attemptTimeout)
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

    static String validateIndexSpec(
            Map<String, Object> spec, String indexName, boolean allowPartial) {
        if (spec.get("indexes") instanceof List<?> idxs) {
            for (Object item : idxs) {
                if (item instanceof Map<?, ?> idx && indexName.equals(idx.get("name"))) {
                    int st = idx.get("state") instanceof Number n ? n.intValue() : 0;
                    if (st == 2 || (st == 1 && allowPartial)) {
                        Object sc = idx.get("scope");
                        if ((sc instanceof Number n && n.intValue() == 1)
                                || (sc instanceof String s && "local".equalsIgnoreCase(s))) {
                            return "local";
                        }
                        return "global";
                    }
                    String label = st == 1 ? "BUILDING" : (st == 3 ? "DROPPING" : "UNKNOWN");
                    throw new StrataException(
                            "IndexNotQueryable",
                            "index " + indexName + " is " + label,
                            label,
                            false,
                            1,
                            null);
                }
            }
        }
        throw new StrataException(
                "IndexNotQueryable", "index " + indexName + " not found", "MISSING", false, 1, null);
    }

    static boolean isInternalIndexEntry(Map<?, ?> doc) {
        if (doc.get("encoded_key") instanceof String enc) {
            String low = enc.toLowerCase(java.util.Locale.ROOT);
            if (low.startsWith("fe") || (low.length() >= 10 && "fe".equals(low.substring(8, 10)))) {
                return true;
            }
        }
        if (doc.get("key") instanceof List<?> key && !key.isEmpty()
                && key.get(0) instanceof String first) {
            return first.startsWith("\u0001idx:");
        }
        return false;
    }

    static Object extractIndexSourceKey(Map<?, ?> body, Object rawKey) {
        if (body != null) {
            if (body.get("source_key_hex") instanceof String hx && !hx.isEmpty()) {
                return Map.of("$encoded_key", hx);
            }
            if (body.get("sourceKeyHex") instanceof String hx && !hx.isEmpty()) {
                return Map.of("$encoded_key", hx);
            }
            if (body.get("sourceKey") instanceof List<?> sk && !sk.isEmpty()) {
                return sk;
            }
        }
        if (rawKey instanceof List<?> fk && !fk.isEmpty()) {
            Object last = fk.get(fk.size() - 1);
            if (last instanceof String s && (s.startsWith("0x") || s.startsWith("0X"))) {
                return Map.of("$encoded_key", s.substring(2));
            }
            return fk;
        }
        return null;
    }

    /** Returns {@code [hasEpoch(0|1), epoch, position]} or {@code null} if absent. */
    static long[] extractExpectedSourceVersion(Map<?, ?> body) {
        if (body == null) return null;
        if (body.get("sourcePosition") instanceof Number sp) {
            if (body.get("sourceEpoch") instanceof Number se) {
                return new long[] {1L, se.longValue(), sp.longValue()};
            }
            return new long[] {0L, 0L, sp.longValue()};
        }
        if (body.get("sourceVersion") instanceof Number sv) {
            return new long[] {0L, 0L, sv.longValue()};
        }
        if (body.get("source_version") instanceof Map<?, ?> svObj
                && svObj.get("position") instanceof Number pos) {
            if (svObj.get("epoch") instanceof Number ep) {
                return new long[] {1L, ep.longValue(), pos.longValue()};
            }
            return new long[] {0L, 0L, pos.longValue()};
        }
        return null;
    }

    static void validateBatchTtls(Map<String, Object> args) {
        if (args.get("ops") instanceof List<?> ops) {
            for (Object item : ops) {
                if (item instanceof Map<?, ?> m && m.get("ttl_seconds") instanceof Number n) {
                    validateTtlSeconds(n.longValue());
                }
            }
        }
    }
}
