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
            return new StrataKey(StrataRouting.normalizeKeyComponents(List.of(components)));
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
            boolean returnPrevious,
            String durability) {
        public PutOptions(
                DocVersion ifVersion,
                boolean ifNotExists,
                String idempotencyKey,
                Long ttlSeconds,
                boolean neverExpire,
                boolean returnPrevious) {
            this(ifVersion, ifNotExists, idempotencyKey, ttlSeconds, neverExpire, returnPrevious, null);
        }

        public static PutOptions defaults() {
            return new PutOptions(null, false, null, null, false, false, null);
        }

        public static PutOptions ifNotExistsOnly() {
            return new PutOptions(null, true, null, null, false, false, null);
        }
    }

    public record PutResult<T>(
            DocVersion version, StrataDocument<T> previous, boolean deduplicated, int attempts) {}

    public record PatchResult<T>(
            DocVersion version, StrataDocument<T> document, boolean deduplicated, int attempts) {}

    public record DeleteOptions(
            DocVersion ifVersion, String idempotencyKey, String durability) {
        public static DeleteOptions defaults() {
            return new DeleteOptions(null, null, null);
        }
    }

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
            int attempts,
            String nextPageToken,
            List<StrataRouting.QueryRecommendation> recommendations) {}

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
    private final String namespace;
    private final String keyspace;
    private final Map<String, Object> keyspaceRef;
    private final DocumentCodec<T> codec;

    StrataKeyspace(StrataClient client, String namespace, String keyspace, DocumentCodec<T> codec) {
        this.client = client;
        this.namespace = namespace;
        this.keyspace = keyspace;
        this.keyspaceRef = Map.of("namespace", namespace, "keyspace", keyspace);
        this.codec = codec;
    }

    public Optional<StrataDocument<T>> get(StrataKey key) {
        StrataClient.CallResult res =
                client.get(Map.of("keyspace", keyspaceRef, "key", key.components()));
        return Optional.ofNullable(parseOptionalDoc(res.value().get("document")));
    }

    public List<Optional<StrataDocument<T>>> getMany(List<StrataKey> keys) {
        return getMany(keys, null);
    }

    public List<Optional<StrataDocument<T>>> getMany(List<StrataKey> keys, String filterCel) {
        List<Object> wireKeys = new ArrayList<>(keys.size());
        for (StrataKey k : keys) {
            wireKeys.add(k.components());
        }
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("keyspace", keyspaceRef);
        req.put("keys", wireKeys);
        if (filterCel != null && !filterCel.isEmpty()) {
            req.put("filter_cel", filterCel);
        }
        StrataClient.CallResult res = client.getMany(req);
        List<Optional<StrataDocument<T>>> out = new ArrayList<>(keys.size());
        for (int i = 0; i < keys.size(); i++) {
            out.add(Optional.empty());
        }
        if (res.value().get("items") instanceof List<?> items) {
            for (int i = 0; i < items.size(); i++) {
                if (items.get(i) instanceof Map<?, ?> m) {
                    int idx = m.get("request_index") instanceof Number n ? n.intValue() : i;
                    if (idx >= 0 && idx < out.size()) {
                        out.set(idx, Optional.ofNullable(parseOptionalDoc(m.get("document"))));
                    }
                }
            }
        }
        return out;
    }

    public PutResult<T> put(StrataKey key, T document, PutOptions opts) {
        PutOptions o = opts == null ? PutOptions.defaults() : opts;
        StrataRouting.validateTtlSeconds(o.ttlSeconds());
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
        if (o.durability() != null) req.put("durability", o.durability());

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
        return delete(key, DeleteOptions.defaults());
    }

    public DeleteResult<T> delete(StrataKey key, DeleteOptions opts) {
        DeleteOptions o = opts == null ? DeleteOptions.defaults() : opts;
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("keyspace", keyspaceRef);
        req.put("key", key.components());
        if (o.ifVersion() != null) req.put("if_version", o.ifVersion().toMap());
        if (o.idempotencyKey() != null) req.put("idempotency_key", o.idempotencyKey());
        if (o.durability() != null) req.put("durability", o.durability());
        StrataClient.CallResult res = client.delete(req);
        Object verRaw = res.value().get("version");
        return new DeleteResult<>(
                Boolean.TRUE.equals(res.value().get("deleted")),
                verRaw instanceof Map<?, ?> ? DocVersion.fromMap(verRaw) : null,
                parseOptionalDoc(res.value().get("previous")),
                Boolean.TRUE.equals(res.value().get("deduplicated")),
                res.attempts());
    }

    public StrataClient.CallResult deleteRange(
            StrataKey startKey, StrataKey endKey, Integer maxDeletes, String durability) {
        return deleteRange(startKey, null, endKey, maxDeletes, durability);
    }

    public StrataClient.CallResult deleteRange(
            StrataKey startKey,
            String startKeyEncoded,
            StrataKey endKey,
            Integer maxDeletes,
            String durability) {
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("keyspace", keyspaceRef);
        if (startKey != null) req.put("start_key", startKey.components());
        if (startKeyEncoded != null && !startKeyEncoded.isEmpty()) req.put("start_key_encoded", startKeyEncoded);
        if (endKey != null) req.put("end_key", endKey.components());
        if (maxDeletes != null && maxDeletes > 0) req.put("max_deletes", maxDeletes);
        if (durability != null && !durability.isEmpty()) req.put("durability", durability);
        return client.deleteRange(req);
    }

    public StrataClient.CallResult batch(List<Map<String, Object>> ops) {
        return client.batch(Map.of("keyspace", keyspaceRef, "ops", ops));
    }

    public ScanPage<T> scan(String pattern, String filterCel, int limit) {
        return scan(pattern, filterCel, limit, null, false);
    }

    public ScanPage<T> scan(
            String pattern, String filterCel, int limit, String pageToken, boolean includeMetrics) {
        List<KeyPatternParser.PatternElement> parsed = KeyPatternParser.parseKeyPattern(pattern);
        List<Object> segs = new ArrayList<>(parsed.size());
        for (KeyPatternParser.PatternElement el : parsed) {
            segs.add(patternElementToJson(el));
        }
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("keyspace", keyspaceRef);
        req.put("pattern", segs);
        req.put("limit", limit > 0 ? limit : 100);
        if (includeMetrics) req.put("include_metrics", true);
        if (filterCel != null && !filterCel.isEmpty()) req.put("filter_cel", filterCel);
        if (pageToken != null && !pageToken.isEmpty()) req.put("page_token", pageToken);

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
        String nextTok =
                res.value().get("next_page_token") instanceof String s && !s.isEmpty() ? s : null;
        boolean hasFilter = filterCel != null && !filterCel.isEmpty();
        return new ScanPage<>(
                docs,
                toLong(res.value().get("filter_errors")),
                metrics,
                res.attempts(),
                nextTok,
                StrataRouting.analyzeQuery(metrics, hasFilter));
    }

    /** Follows {@code next_page_token} across all pages of a scan. */
    public List<StrataDocument<T>> scanAll(
            String pattern, String filterCel, int pageLimit, boolean includeMetrics) {
        List<StrataDocument<T>> all = new ArrayList<>();
        String token = null;
        while (true) {
            ScanPage<T> page = scan(pattern, filterCel, pageLimit, token, includeMetrics);
            all.addAll(page.documents());
            if (page.nextPageToken() == null) break;
            token = page.nextPageToken();
        }
        return all;
    }

    /** Executes an indexed scan with 10 s cached schema check and {@code sourceVersion} verify. */
    public List<StrataDocument<T>> indexScan(
            String indexName, String pattern, int limit, boolean allowPartial, boolean verifySourceVersion) {
        return indexScan(indexName, pattern, limit, allowPartial, verifySourceVersion, null);
    }

    /** Executes an indexed scan with optional {@code filterCel} pushdown and {@code (sourceEpoch, sourcePosition)} verify. */
    @SuppressWarnings("unchecked")
    public List<StrataDocument<T>> indexScan(
            String indexName,
            String pattern,
            int limit,
            boolean allowPartial,
            boolean verifySourceVersion,
            String filterCel) {
        String scope = client.resolveIndexScope(namespace, keyspace, indexName, allowPartial);
        List<KeyPatternParser.PatternElement> parsedPat = KeyPatternParser.parseKeyPattern(pattern);
        List<Object> segs = new ArrayList<>(parsedPat.size());
        for (KeyPatternParser.PatternElement el : parsedPat) {
            segs.add(patternElementToJson(el));
        }
        if ("local".equals(scope)) {
            Map<String, Object> req = new LinkedHashMap<>();
            req.put("keyspace", keyspaceRef);
            req.put("pattern", segs);
            req.put("limit", limit > 0 ? limit : 100);
            req.put("index_hint", indexName);
            if (filterCel != null && !filterCel.isEmpty()) req.put("filter_cel", filterCel);
            StrataClient.CallResult localRes = client.scan(req);
            List<StrataDocument<T>> localDocs = new ArrayList<>();
            if (localRes.value().get("documents") instanceof List<?> arr) {
                for (Object item : arr) localDocs.add(parseDoc(item));
            }
            return localDocs;
        }
        Map<String, Object> idxReq = new LinkedHashMap<>();
        idxReq.put("keyspace", Map.of("namespace", namespace, "keyspace", keyspace + ".index." + indexName));
        idxReq.put("pattern", segs);
        idxReq.put("limit", limit > 0 ? limit : 100);
        StrataClient.CallResult rawRes = client.scan(idxReq);
        if (!(rawRes.value().get("documents") instanceof List<?> rawDocs) || rawDocs.isEmpty()) {
            return List.of();
        }
        List<Object> wireKeys = new ArrayList<>(rawDocs.size());
        List<long[]> expVersions = new ArrayList<>(rawDocs.size());
        for (Object item : rawDocs) {
            if (!(item instanceof Map<?, ?> docMap) || StrataRouting.isInternalIndexEntry(docMap)) {
                continue;
            }
            Map<?, ?> body = docMap.get("json") instanceof Map<?, ?> b ? b : Map.of();
            if (Boolean.TRUE.equals(body.get("dead"))) {
                continue;
            }
            Object srcKey = StrataRouting.extractIndexSourceKey(body, docMap.get("key"));
            if (srcKey == null) {
                continue;
            }
            wireKeys.add(srcKey);
            expVersions.add(StrataRouting.extractExpectedSourceVersion(body));
        }
        if (wireKeys.isEmpty()) return List.of();
        Map<String, Object> gmReq = new LinkedHashMap<>();
        gmReq.put("keyspace", keyspaceRef);
        gmReq.put("keys", wireKeys);
        if (filterCel != null && !filterCel.isEmpty()) gmReq.put("filter_cel", filterCel);
        StrataClient.CallResult gmRes = client.getMany(gmReq);
        List<Optional<StrataDocument<T>>> fetched = new ArrayList<>(wireKeys.size());
        for (int i = 0; i < wireKeys.size(); i++) fetched.add(Optional.empty());
        if (gmRes.value().get("items") instanceof List<?> items) {
            for (int i = 0; i < items.size(); i++) {
                if (items.get(i) instanceof Map<?, ?> m) {
                    int idx = m.get("request_index") instanceof Number n ? n.intValue() : i;
                    if (idx >= 0 && idx < fetched.size()) {
                        fetched.set(idx, Optional.ofNullable(parseOptionalDoc(m.get("document"))));
                    }
                }
            }
        }
        List<StrataDocument<T>> out = new ArrayList<>();
        for (int i = 0; i < fetched.size(); i++) {
            Optional<StrataDocument<T>> opt = fetched.get(i);
            if (opt.isEmpty()) continue;
            StrataDocument<T> doc = opt.get();
            long[] exp = expVersions.get(i);
            if (verifySourceVersion && exp != null) {
                if (doc.version().position() != exp[2]) continue;
                if (exp[0] == 1L && doc.version().epoch() != exp[1]) continue;
            }
            out.add(doc);
        }
        return out;
    }

    private static Object patternElementToJson(KeyPatternParser.PatternElement el) {
        if (el.any()) return "*";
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
            throw new StrataException("Deserialization", "expected JSON object for document entry");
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
