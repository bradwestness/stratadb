package io.stratadb.client;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Strongly-typed generic StrataDB keyspace handle for Java 21+ and Kotlin. */
public final class StrataKeyspace<T> {
    public record StrataKey(List<Object> components) {
        public static StrataKey of(Object... components) {
            if (components == null || components.length == 0) {
                throw new StrataException("InvalidArgument", "key must contain at least one component");
            }
            return new StrataKey(List.of(components));
        }
    }

    public record DocVersion(long epoch, long position) {
        public Map<String, Object> toMap() {
            return Map.of("epoch", epoch, "position", position);
        }

        public static DocVersion fromMap(Object raw) {
            if (!(raw instanceof Map<?, ?> m)) {
                return new DocVersion(0L, 0L);
            }
            long ep = m.get("epoch") instanceof Number n ? n.longValue() : 0L;
            long pos = m.get("position") instanceof Number n ? n.longValue() : 0L;
            return new DocVersion(ep, pos);
        }
    }

    public record StrataDocument<T>(
            StrataKey key, T value, DocVersion version, long updatedAtMicros, Long expiresAtMicros) {}

    public record PutOptions(
            DocVersion ifVersion,
            boolean ifNotExists,
            String idempotencyKey,
            Long ttlSeconds,
            boolean neverExpire,
            boolean returnPrevious) {
        public static PutOptions defaults() {
            return new PutOptions(null, false, null, null, false, false);
        }

        public static PutOptions ifNotExistsOnly() {
            return new PutOptions(null, true, null, null, false, false);
        }
    }

    public record PutResult<T>(
            DocVersion version, StrataDocument<T> previous, boolean deduplicated, int attempts) {}

    public record PatchResult<T>(
            DocVersion version, StrataDocument<T> document, boolean deduplicated, int attempts) {}

    public record DeleteResult<T>(
            boolean deleted,
            DocVersion version,
            StrataDocument<T> previous,
            boolean deduplicated,
            int attempts) {}

    public record QueryMetrics(long keysExamined, long docsReturned, long seeks) {}

    public record ScanPage<T>(
            List<StrataDocument<T>> documents,
            long filterErrors,
            QueryMetrics metrics,
            int attempts) {}

    public static final class PatchOp {
        private PatchOp() {}

        public static Map<String, Object> set(String path, Object value) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("op", "set");
            m.put("path", path);
            m.put("value", value);
            return m;
        }

        public static Map<String, Object> add(String path, Object value) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("op", "add");
            m.put("path", path);
            m.put("value", value);
            return m;
        }

        public static Map<String, Object> replace(String path, Object value) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("op", "replace");
            m.put("path", path);
            m.put("value", value);
            return m;
        }

        public static Map<String, Object> remove(String path) {
            return Map.of("op", "remove", "path", path);
        }

        public static Map<String, Object> increment(String path, Number delta) {
            return Map.of("op", "increment", "path", path, "delta", delta);
        }

        public static Map<String, Object> move(String fromPath, String toPath) {
            return Map.of("op", "move", "from_path", fromPath, "path", toPath);
        }
    }

    private final StrataClient client;
    private final Map<String, Object> keyspaceRef;
    private final DocumentCodec<T> codec;

    StrataKeyspace(StrataClient client, String namespace, String keyspace, DocumentCodec<T> codec) {
        this.client = client;
        this.keyspaceRef = Map.of("namespace", namespace, "keyspace", keyspace);
        this.codec = codec;
    }

    public Optional<StrataDocument<T>> get(StrataKey key) {
        StrataClient.CallResult res =
                client.get(Map.of("keyspace", keyspaceRef, "key", key.components()));
        return Optional.ofNullable(parseOptionalDoc(res.value().get("document")));
    }

    public PutResult<T> put(StrataKey key, T document, PutOptions opts) {
        PutOptions o = opts == null ? PutOptions.defaults() : opts;
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("keyspace", keyspaceRef);
        req.put("key", key.components());
        req.put("json", codec.toJson(document));
        if (o.ifVersion() != null) req.put("if_version", o.ifVersion().toMap());
        if (o.ifNotExists()) req.put("if_not_exists", true);
        if (o.idempotencyKey() != null) req.put("idempotency_key", o.idempotencyKey());
        if (o.ttlSeconds() != null) req.put("ttl_seconds", o.ttlSeconds());
        if (o.neverExpire()) req.put("never_expire", true);
        if (o.returnPrevious()) req.put("return_previous", true);

        StrataClient.CallResult res = client.put(req);
        return new PutResult<>(
                DocVersion.fromMap(res.value().get("version")),
                parseOptionalDoc(res.value().get("previous")),
                Boolean.TRUE.equals(res.value().get("deduplicated")),
                res.attempts());
    }

    public PatchResult<T> patch(StrataKey key, List<Map<String, Object>> ops) {
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("keyspace", keyspaceRef);
        req.put("key", key.components());
        req.put("ops", ops);
        req.put("return_document", true);

        StrataClient.CallResult res = client.patch(req);
        return new PatchResult<>(
                DocVersion.fromMap(res.value().get("version")),
                parseOptionalDoc(res.value().get("document")),
                Boolean.TRUE.equals(res.value().get("deduplicated")),
                res.attempts());
    }

    public DeleteResult<T> delete(StrataKey key) {
        StrataClient.CallResult res =
                client.delete(Map.of("keyspace", keyspaceRef, "key", key.components()));
        Object verRaw = res.value().get("version");
        return new DeleteResult<>(
                Boolean.TRUE.equals(res.value().get("deleted")),
                verRaw instanceof Map<?, ?> ? DocVersion.fromMap(verRaw) : null,
                parseOptionalDoc(res.value().get("previous")),
                Boolean.TRUE.equals(res.value().get("deduplicated")),
                res.attempts());
    }

    public ScanPage<T> scan(String pattern, String filterCel, int limit) {
        List<KeyPatternParser.PatternElement> parsed = KeyPatternParser.parseKeyPattern(pattern);
        List<Object> segs = new ArrayList<>(parsed.size());
        for (KeyPatternParser.PatternElement el : parsed) {
            segs.add(patternElementToJson(el));
        }
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("keyspace", keyspaceRef);
        req.put("pattern", segs);
        req.put("limit", limit > 0 ? limit : 100);
        if (filterCel != null && !filterCel.isEmpty()) {
            req.put("filter_cel", filterCel);
        }
        StrataClient.CallResult res = client.scan(req);
        List<StrataDocument<T>> docs = new ArrayList<>();
        if (res.value().get("documents") instanceof List<?> arr) {
            for (Object item : arr) {
                docs.add(parseDoc(item));
            }
        }
        QueryMetrics metrics = null;
        if (res.value().get("metrics") instanceof Map<?, ?> m) {
            metrics =
                    new QueryMetrics(
                            toLong(m.get("keys_examined")),
                            toLong(m.get("docs_returned")),
                            toLong(m.get("seeks")));
        }
        return new ScanPage<>(docs, toLong(res.value().get("filter_errors")), metrics, res.attempts());
    }

    private static Object patternElementToJson(KeyPatternParser.PatternElement el) {
        if (el.any()) {
            return "*";
        }
        StrataKeyCodec.KeyElement elem = el.element();
        return switch (elem.type()) {
            case "string" -> elem.strValue();
            case "uuid" -> elem.uuidValue().toString();
            case "bytes" -> "0x" + StrataKeyCodec.toHex(elem.bytesValue());
            case "int64", "timestamp" -> elem.int64Value();
            case "bool" -> elem.boolValue();
            case "float64" -> elem.float64Value();
            default -> throw new StrataException(
                    "InvalidArgument", "unsupported key pattern element type: " + elem.type());
        };
    }

    private StrataDocument<T> parseOptionalDoc(Object raw) {
        return raw instanceof Map<?, ?> ? parseDoc(raw) : null;
    }

    @SuppressWarnings("unchecked")
    private StrataDocument<T> parseDoc(Object raw) {
        if (!(raw instanceof Map<?, ?> rawMap)) {
            throw new StrataException(
                    "Deserialization", "expected JSON object for document entry");
        }
        Map<String, Object> m = (Map<String, Object>) rawMap;
        List<Object> keyList = m.get("key") instanceof List<?> l ? (List<Object>) l : List.of();
        T val = codec.fromJson(m.get("json"));
        Long exp = m.get("expires_at_micros") instanceof Number n ? n.longValue() : null;
        return new StrataDocument<>(
                new StrataKey(keyList),
                val,
                DocVersion.fromMap(m.get("version")),
                toLong(m.get("updated_at_micros")),
                exp);
    }

    private static long toLong(Object raw) {
        return raw instanceof Number n ? n.longValue() : 0L;
    }
}
