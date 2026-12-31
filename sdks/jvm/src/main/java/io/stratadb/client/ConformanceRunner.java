package io.stratadb.client;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

/** Thin JVM stdio JSON-lines conformance runner ({@code specs/conformance.md} §1.3). */
public final class ConformanceRunner {
    private StrataClient client;

    public static void main(String[] args) throws Exception {
        new ConformanceRunner().run();
    }

    @SuppressWarnings("unchecked")
    private void run() throws Exception {
        BufferedReader reader =
                new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String line;
        while ((line = reader.readLine()) != null) {
            String trimmed = line.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            boolean shouldClose = false;
            String out;
            try {
                Map<String, Object> req = (Map<String, Object>) MiniJson.parse(trimmed);
                String op = String.valueOf(req.getOrDefault("op", ""));
                Map<String, Object> reqArgs =
                        req.get("args") instanceof Map<?, ?> m
                                ? (Map<String, Object>) m
                                : Map.of();
                if ("close".equals(op)) {
                    if (client != null) client.close();
                    shouldClose = true;
                    out = okJson(Map.of("closed", true), 1);
                } else {
                    out = handle(op, reqArgs);
                }
            } catch (Exception ex) {
                out = errJson(ex);
            }
            System.out.println(out);
            System.out.flush();
            if (shouldClose) {
                break;
            }
        }
    }

    private static TokenProvider buildTokenProvider(Object raw) {
        if (!(raw instanceof List<?> arr) || arr.isEmpty()) {
            return null;
        }
        List<String> tokens = new ArrayList<>(arr.size());
        for (Object item : arr) {
            tokens.add(String.valueOf(item));
        }
        AtomicInteger idx = new AtomicInteger(0);
        return forceRefresh -> {
            int i = forceRefresh ? idx.updateAndGet(cur -> Math.min(cur + 1, tokens.size() - 1)) : idx.get();
            return TokenProvider.AccessToken.of(tokens.get(i), Instant.now().plusSeconds(3600));
        };
    }

    private String handle(String op, Map<String, Object> args) {
        return switch (op) {
            case "configure" -> {
                if (this.client != null) this.client.close();
                String baseUrl = String.valueOf(args.getOrDefault("base_url", ""));
                String ns = String.valueOf(args.getOrDefault("namespace", "default"));
                String ks = String.valueOf(args.getOrDefault("keyspace", "default"));
                int maxRetries =
                        args.get("max_retries") instanceof Number n ? n.intValue() : 3;
                TokenProvider provider = buildTokenProvider(args.get("refresh_tokens"));
                String bearer =
                        provider == null && args.get("bearer_token") instanceof String s ? s : null;
                this.client =
                        new StrataClient(
                                baseUrl, ns, ks, maxRetries, bearer, provider, Duration.ofMinutes(5));
                yield okJson(Map.of("configured", true), 1);
            }
            case "encode_key" -> {
                List<StrataKeyCodec.KeyElement> elems = parseTypedElements(args.get("elements"));
                String hex = StrataKeyCodec.toHex(StrataKeyCodec.encodeTuple(elems));
                yield okJson(Map.of("hex", hex), 1);
            }
            case "field_name" -> {
                String name = String.valueOf(args.getOrDefault("name", ""));
                String policy = String.valueOf(args.getOrDefault("policy", "exact"));
                yield okJson(
                        Map.of("translated", KeyPatternParser.translateFieldName(name, policy)), 1);
            }
            case "parse_pattern" -> {
                String pat = String.valueOf(args.getOrDefault("pattern", ""));
                yield okJson(Map.of("count", KeyPatternParser.parseKeyPattern(pat).size()), 1);
            }
            case "encrypt_field" -> {
                String keyId = String.valueOf(args.getOrDefault("key_id", ""));
                byte[] rawKey = StrataKeyCodec.fromHex(String.valueOf(args.getOrDefault("key_hex", "")));
                String aad = String.valueOf(args.getOrDefault("aad", ""));
                FieldEncryptor fe = new FieldEncryptor(keyId, rawKey);
                Map<String, Object> env = fe.encryptValue(args.get("value"), aad);
                yield okJson(Map.of("envelope", env), 1);
            }
            case "decrypt_field" -> {
                String keyId = String.valueOf(args.getOrDefault("key_id", ""));
                byte[] rawKey = StrataKeyCodec.fromHex(String.valueOf(args.getOrDefault("key_hex", "")));
                String aad = String.valueOf(args.getOrDefault("aad", ""));
                FieldEncryptor fe = new FieldEncryptor(keyId, rawKey);
                @SuppressWarnings("unchecked")
                Map<String, Object> env =
                        args.get("envelope") instanceof Map<?, ?> m
                                ? (Map<String, Object>) m
                                : Map.of();
                Object plain = fe.decryptValue(env, aad);
                Map<String, Object> res = new LinkedHashMap<>();
                res.put("value", plain);
                yield okJson(res, 1);
            }
            default -> dispatchRpc(op, args);
        };
    }

    private String dispatchRpc(String op, Map<String, Object> args) {
        if (client == null) {
            throw new StrataException("InvalidArgument", "runner not configured");
        }
        String ns = null;
        String ks = null;
        if (args.get("keyspace") instanceof Map<?, ?> km) {
            if (km.get("namespace") instanceof String s) ns = s;
            if (km.get("keyspace") instanceof String s) ks = s;
        }
        StrataClient.CallResult res =
                switch (op) {
                    case "health" -> client.health();
                    case "get_routing" -> client.getRouting();
                    case "describe_keyspace" -> client.describeKeyspace(ns, ks);
                    case "create_keyspace" ->
                            client.admin()
                                    .createKeyspace(
                                            asMap(args.get("spec")),
                                            !Boolean.FALSE.equals(args.get("if_not_exists")));
                    case "list_keyspaces" ->
                            client.admin()
                                    .listKeyspaces(
                                            args.get("namespace") instanceof String s ? s : null);
                    case "drop_keyspace" ->
                            client.admin()
                                    .dropKeyspace(
                                            ns,
                                            ks,
                                            args.get("grace_period_seconds") instanceof Number n
                                                    ? n.longValue()
                                                    : null);
                    case "undrop_keyspace" -> client.admin().undropKeyspace(ns, ks);
                    case "list_consumers" -> client.admin().listConsumers(ns, ks);
                    case "drop_consumer" ->
                            client.admin()
                                    .dropConsumer(
                                            String.valueOf(args.getOrDefault("consumer_group", "")),
                                            Boolean.TRUE.equals(args.get("force")),
                                            ns,
                                            ks);
                    case "get_index_advice" -> client.admin().getIndexAdvice(ns, ks);
                    case "get_as_of" ->
                            client.query()
                                    .getAsOf(
                                            asList(args.get("key")),
                                            parseLong(args.get("as_of_micros")),
                                            args.get("consistency") instanceof String s ? s : null,
                                            ns,
                                            ks);
                    case "history" ->
                            client.query()
                                    .history(
                                            asList(args.get("key")),
                                            args.get("as_of_micros") instanceof Number n
                                                    ? n.longValue()
                                                    : null,
                                            args.get("since_micros") instanceof Number n
                                                    ? n.longValue()
                                                    : null,
                                            args.get("limit") instanceof Number n ? n.intValue() : 100,
                                            Boolean.TRUE.equals(args.get("reverse")),
                                            ns,
                                            ks);
                    case "aggregate" ->
                            client.query()
                                    .aggregate(
                                            asList(args.get("pattern")),
                                            asListOfMaps(args.get("metrics")),
                                            asStringList(args.get("group_by")),
                                            args.get("filter_cel") instanceof String s ? s : null,
                                            Boolean.TRUE.equals(args.get("include_metrics")),
                                            ns,
                                            ks);
                    case "watch" ->
                            client.query()
                                    .watchBatch(
                                            asList(args.get("pattern")),
                                            args.get("filter_cel") instanceof String s ? s : null,
                                            Boolean.TRUE.equals(args.get("include_initial")),
                                            args.get("partition_id") instanceof String s ? s : null,
                                            args.get("max_items") instanceof Number n
                                                    ? n.intValue()
                                                    : 100,
                                            args.get("wait_ms") instanceof Number n
                                                    ? n.intValue()
                                                    : 200,
                                            ns,
                                            ks);
                    case "put" -> client.put(args);
                    case "get" -> client.get(args);
                    case "get_many" -> client.getMany(args);
                    case "patch" -> client.patch(args);
                    case "delete" -> client.delete(args);
                    case "batch" -> client.batch(args);
                    case "scan" -> client.scan(args);
                    case "explain" -> client.explain(args);
                    case "snapshot" -> client.snapshot(args);
                    case "ensure_consumer" ->
                            client.ensureConsumer(
                                    String.valueOf(args.getOrDefault("consumer_group", "")),
                                    String.valueOf(args.getOrDefault("principal", "jvm-runner")),
                                    ns,
                                    ks);
                    case "subscribe" -> client.subscribeBatch(args);
                    case "checkpoint" -> client.checkpoint(args);
                    case "get_checkpoints" ->
                            client.getCheckpoints(
                                    String.valueOf(args.getOrDefault("consumer_group", "")), ns, ks);
                    default -> throw new StrataException("InvalidArgument", "unsupported op: " + op);
                };
        return okJson(res.value(), res.attempts());
    }

    @SuppressWarnings("unchecked")
    private static List<StrataKeyCodec.KeyElement> parseTypedElements(Object raw) {
        if (!(raw instanceof List<?> arr)) {
            throw new StrataException("InvalidArgument", "missing elements array");
        }
        List<StrataKeyCodec.KeyElement> out = new ArrayList<>(arr.size());
        for (Object item : arr) {
            Map<String, Object> obj = (Map<String, Object>) item;
            String ty = String.valueOf(obj.getOrDefault("type", ""));
            Object val = obj.get("value");
            out.add(
                    switch (ty) {
                        case "null" -> StrataKeyCodec.KeyElement.ofNull();
                        case "bool" -> StrataKeyCodec.KeyElement.ofBool(Boolean.TRUE.equals(val));
                        case "string" -> StrataKeyCodec.KeyElement.ofString(String.valueOf(val));
                        case "bytes" ->
                                StrataKeyCodec.KeyElement.ofBytes(
                                        StrataKeyCodec.fromHex(String.valueOf(val)));
                        case "int64" -> StrataKeyCodec.KeyElement.ofInt64(parseLong(val));
                        case "timestamp" -> StrataKeyCodec.KeyElement.ofTimestamp(parseLong(val));
                        case "uint64" ->
                                StrataKeyCodec.KeyElement.ofUint64(new BigInteger(String.valueOf(val)));
                        case "float64" ->
                                StrataKeyCodec.KeyElement.ofFloat64(
                                        "NaN".equalsIgnoreCase(String.valueOf(val))
                                                ? Double.NaN
                                                : ((Number) val).doubleValue());
                        case "uuid" ->
                                StrataKeyCodec.KeyElement.ofUuid(
                                        UUID.fromString(String.valueOf(val)));
                        default -> throw new StrataException("InvalidArgument", "unknown type: " + ty);
                    });
        }
        return out;
    }

    private static long parseLong(Object val) {
        if (val instanceof Number n) {
            return n.longValue();
        }
        return Long.parseLong(String.valueOf(val));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> asMap(Object raw) {
        return raw instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
    }

    @SuppressWarnings("unchecked")
    private static List<Object> asList(Object raw) {
        return raw instanceof List<?> l ? (List<Object>) l : List.of();
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> asListOfMaps(Object raw) {
        if (!(raw instanceof List<?> l)) return List.of();
        List<Map<String, Object>> out = new ArrayList<>(l.size());
        for (Object item : l) {
            if (item instanceof Map<?, ?> m) out.add((Map<String, Object>) m);
        }
        return out;
    }

    private static List<String> asStringList(Object raw) {
        if (!(raw instanceof List<?> l)) return null;
        List<String> out = new ArrayList<>(l.size());
        for (Object item : l) {
            out.add(String.valueOf(item));
        }
        return out;
    }

    private static String okJson(Object value, int attempts) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("ok", true);
        out.put("value", value);
        out.put("error", null);
        out.put("attempts", attempts);
        return MiniJson.stringify(out);
    }

    private static String errJson(Exception ex) {
        Map<String, Object> errObj = new LinkedHashMap<>();
        int attempts = 1;
        if (ex instanceof StrataException se) {
            errObj.put("kind", se.kind());
            errObj.put("reason", se.reason());
            errObj.put("message", se.getMessage());
            errObj.put("outcome_unknown", se.outcomeUnknown());
            attempts = se.attempts();
        } else {
            errObj.put("kind", "Internal");
            errObj.put("reason", "INTERNAL");
            errObj.put("message", ex.getMessage() == null ? ex.toString() : ex.getMessage());
            errObj.put("outcome_unknown", false);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("ok", false);
        out.put("value", null);
        out.put("error", errObj);
        out.put("attempts", attempts);
        return MiniJson.stringify(out);
    }
}
