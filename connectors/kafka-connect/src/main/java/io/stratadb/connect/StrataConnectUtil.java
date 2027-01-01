package io.stratadb.connect;

import io.stratadb.client.MiniJson;
import io.stratadb.client.StrataClient;
import io.stratadb.client.StrataException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Date;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;
import java.util.TreeMap;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;

/** Shared client, cursor, error-mapping, and Kafka Connect value/key conversion helpers. */
final class StrataConnectUtil {
    private StrataConnectUtil() {}

    record CursorPos(long epoch, long position) {
        boolean isAfter(CursorPos other) {
            if (other == null) {
                return position > 0;
            }
            if (epoch != other.epoch) {
                return Long.compareUnsigned(epoch, other.epoch) > 0;
            }
            return Long.compareUnsigned(position, other.position) > 0;
        }
    }

    record SafeCursorResult(Map<String, CursorPos> cursors, boolean explicitPresent) {}

    static StrataClient newClient(StrataConnectorConfig cfg) {
        Duration timeout = cfg.timeout();
        Duration attempt = timeout.compareTo(Duration.ofSeconds(5)) < 0 ? timeout : Duration.ofSeconds(5);
        StrataClient.ClientOptions opts =
                new StrataClient.ClientOptions(
                        cfg.endpoint(),
                        cfg.additionalEndpoints(),
                        null,
                        cfg.namespace(),
                        cfg.keyspace(),
                        cfg.maxRetries(),
                        timeout,
                        attempt,
                        Duration.ofMinutes(4),
                        false,
                        List.of(),
                        cfg.bearerToken(),
                        null,
                        Duration.ofMinutes(5));
        return new StrataClient(opts);
    }

    static boolean isTransientStrataException(StrataException e) {
        if (e == null) {
            return false;
        }
        return switch (e.kind()) {
            case "Timeout", "Unavailable", "RateLimited", "Moved", "NotOwner" -> true;
            default -> false;
        };
    }

    static RuntimeException wrapStrataException(StrataException e) {
        if (isTransientStrataException(e)) {
            return new RetriableException(e);
        }
        return new ConnectException(e);
    }

    static long normalizeEpoch(long epoch, long pos) {
        if (pos == 0L) {
            return 0L;
        }
        return epoch == 0L ? 1L : epoch;
    }

    static long toLong(Object val) {
        if (val instanceof Number n) {
            return n.longValue();
        }
        if (val instanceof String s && !s.isBlank()) {
            try {
                return Long.parseLong(s.trim());
            } catch (NumberFormatException ignored) {
                return 0L;
            }
        }
        return 0L;
    }

    static Map<String, CursorPos> parseCheckpoints(Map<String, Object> val) {
        Map<String, CursorPos> out = new LinkedHashMap<>();
        if (val == null || !(val.get("cursors") instanceof List<?> list)) {
            return out;
        }
        for (Object raw : list) {
            if (!(raw instanceof Map<?, ?> m)) {
                continue;
            }
            String pid = asString(m.get("partition_id"));
            long pos = toLong(m.get("position"));
            if (!pid.isEmpty() && pos > 0L) {
                CursorPos cp = new CursorPos(normalizeEpoch(toLong(m.get("epoch")), pos), pos);
                CursorPos prev = out.get(pid);
                if (prev == null || cp.isAfter(prev)) {
                    out.put(pid, cp);
                }
            }
        }
        return out;
    }

    static SafeCursorResult parseSafeCursors(Map<String, Object> val) {
        if (val == null || !val.containsKey("safe_cursors")) {
            return new SafeCursorResult(Map.of(), false);
        }
        Object rawSafe = val.get("safe_cursors");
        if (rawSafe == null) {
            return new SafeCursorResult(Map.of(), false);
        }
        Map<String, CursorPos> out = new LinkedHashMap<>();
        if (rawSafe instanceof List<?> list) {
            for (Object raw : list) {
                if (!(raw instanceof Map<?, ?> m)) {
                    continue;
                }
                String pid = asString(m.get("partition_id"));
                long pos = toLong(m.get("position"));
                if (!pid.isEmpty() && pos > 0L) {
                    CursorPos cp = new CursorPos(normalizeEpoch(toLong(m.get("epoch")), pos), pos);
                    CursorPos prev = out.get(pid);
                    if (prev == null || cp.isAfter(prev)) {
                        out.put(pid, cp);
                    }
                }
            }
        }
        return new SafeCursorResult(out, true);
    }

    static String asString(Object val) {
        return val instanceof String s ? s : "";
    }

    /**
     * Converts a top-level Kafka Connect {@code SinkRecord.value()} to a JSON-ready object.
     * Parses JSON only when the top-level value is a {@code String}, {@code byte[]}, or
     * {@link ByteBuffer}; nested fields inside {@link Struct}/{@link Map}/{@link Collection} are
     * never recursively re-parsed as JSON.
     */
    static Object topLevelValueToJson(Object raw) {
        if (raw == null) {
            return null;
        }
        if (raw instanceof String s) {
            return parseTopLevelJson(s);
        }
        if (raw instanceof byte[] bytes) {
            return parseTopLevelJsonBytes(bytes);
        }
        if (raw instanceof ByteBuffer buf) {
            return parseTopLevelJsonBytes(copyByteBuffer(buf));
        }
        return connectValueToJson(raw);
    }

    static final int MAX_NESTING_DEPTH = 128;

    /**
     * Converts a Kafka Connect value ({@link Struct}, {@link Map}, {@link Collection}, logical
     * {@link Date}, binary {@code byte[]}/{@link ByteBuffer}, primitives) to JSON-ready objects
     * while preserving nested {@link String} values verbatim.
     */
    static Object connectValueToJson(Object raw) {
        return connectValueToJson(raw, 0);
    }

    private static Object connectValueToJson(Object raw, int depth) {
        if (depth > MAX_NESTING_DEPTH) {
            throw new IllegalArgumentException(
                    "Kafka record value exceeds maximum nesting depth of " + MAX_NESTING_DEPTH);
        }
        if (raw == null) {
            return null;
        }
        if (raw instanceof Struct struct) {
            Map<String, Object> map = new LinkedHashMap<>();
            for (Field field : struct.schema().fields()) {
                map.put(field.name(), connectValueToJson(struct.get(field), depth + 1));
            }
            return map;
        }
        if (raw instanceof Map<?, ?> m) {
            Map<String, Object> out = new LinkedHashMap<>();
            for (Map.Entry<?, ?> e : m.entrySet()) {
                out.put(String.valueOf(e.getKey()), connectValueToJson(e.getValue(), depth + 1));
            }
            return out;
        }
        if (raw instanceof Collection<?> col) {
            List<Object> out = new ArrayList<>(col.size());
            for (Object item : col) {
                out.add(connectValueToJson(item, depth + 1));
            }
            return out;
        }
        if (raw instanceof String s) {
            return s;
        }
        if (raw instanceof byte[] bytes) {
            return Base64.getEncoder().encodeToString(bytes);
        }
        if (raw instanceof ByteBuffer buf) {
            return Base64.getEncoder().encodeToString(copyByteBuffer(buf));
        }
        if (raw instanceof Date date) {
            return date.toInstant().toString();
        }
        if (raw instanceof Double d) {
            if (!Double.isFinite(d)) {
                throw new IllegalArgumentException("non-finite double value cannot be encoded as JSON: " + d);
            }
            return d;
        }
        if (raw instanceof Float f) {
            if (!Float.isFinite(f)) {
                throw new IllegalArgumentException("non-finite float value cannot be encoded as JSON: " + f);
            }
            return f;
        }
        if (raw instanceof Number || raw instanceof Boolean) {
            return raw;
        }
        return raw.toString();
    }

    private static Object parseTopLevelJsonBytes(byte[] bytes) {
        try {
            return parseTopLevelJson(decodeStrictUtf8(bytes));
        } catch (CharacterCodingException e) {
            throw new IllegalArgumentException(
                    "Kafka record value is not valid UTF-8: " + e.getMessage(), e);
        }
    }

    private static String decodeStrictUtf8(byte[] bytes) throws CharacterCodingException {
        return StandardCharsets.UTF_8
                .newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(bytes))
                .toString();
    }

    private static Object parseTopLevelJson(String s) {
        String trimmed = s.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException(
                    "Kafka record value is blank; expected a JSON object (use null value for tombstones)");
        }
        try {
            return MiniJson.parse(trimmed);
        } catch (RuntimeException e) {
            throw new IllegalArgumentException(
                    "Kafka record value is not valid JSON: " + e.getMessage(), e);
        }
    }

    private static byte[] copyByteBuffer(ByteBuffer buf) {
        ByteBuffer dup = buf.duplicate();
        byte[] bytes = new byte[dup.remaining()];
        dup.get(bytes);
        return bytes;
    }

    /** Extracts a nested field path (e.g. {@code user.id}) from a JSON map. */
    static Object extractFieldPath(Object doc, String path) {
        Object cur = doc;
        for (String segment : path.split("\\.")) {
            if (cur instanceof Map<?, ?> m && m.containsKey(segment)) {
                cur = m.get(segment);
            } else {
                return null;
            }
        }
        return cur;
    }

    /** Resolves a StrataDB tuple key from configured key fields or the Kafka Connect record key. */
    static List<Object> resolveTupleKey(List<String> keyFields, Object recordKey, Object docValue) {
        if (!keyFields.isEmpty() && docValue instanceof Map<?, ?>) {
            return extractKeyFieldsFromMap(keyFields, docValue);
        }
        return keyFromKafkaKey(keyFields, recordKey);
    }

    static List<Object> keyFromKafkaKey(List<String> keyFields, Object recordKey) {
        if (recordKey == null) {
            throw new IllegalArgumentException(
                    "Kafka record key is null and strata.key.fields could not be extracted");
        }
        boolean orderedMap =
                recordKey instanceof Struct
                        || recordKey instanceof LinkedHashMap<?, ?>
                        || recordKey instanceof SortedMap<?, ?>
                        || recordKey instanceof String
                        || recordKey instanceof byte[]
                        || recordKey instanceof ByteBuffer;
        Object converted = decodeKafkaKey(recordKey);
        if (converted == null) {
            throw new IllegalArgumentException("Kafka record key evaluated to null");
        }
        if (converted instanceof List<?> list) {
            return validateTupleComponents(list, "Kafka tuple key array");
        }
        if (converted instanceof Map<?, ?> m) {
            return tupleFromKeyMap(keyFields, m, orderedMap);
        }
        if (converted instanceof String s && s.isBlank()) {
            throw new IllegalArgumentException("Kafka record key must not be empty or blank");
        }
        return List.of(converted);
    }

    private static Object decodeKafkaKey(Object recordKey) {
        if (recordKey instanceof String s) {
            return decodeStringKey(s);
        }
        if (recordKey instanceof byte[] bytes) {
            return decodeBytesKey(bytes, "Kafka record key byte[] must not be empty");
        }
        if (recordKey instanceof ByteBuffer buf) {
            return decodeBytesKey(copyByteBuffer(buf), "Kafka record key ByteBuffer must not be empty");
        }
        return connectValueToJson(recordKey);
    }

    private static Object decodeBytesKey(byte[] bytes, String emptyMsg) {
        if (bytes.length == 0) {
            throw new IllegalArgumentException(emptyMsg);
        }
        if (containsNul(bytes)) {
            return List.of(Map.of("$bytes", HexFormat.of().formatHex(bytes)));
        }
        try {
            return decodeStringKey(decodeStrictUtf8(bytes));
        } catch (CharacterCodingException e) {
            return List.of(Map.of("$bytes", HexFormat.of().formatHex(bytes)));
        }
    }

    private static boolean containsNul(byte[] bytes) {
        for (byte b : bytes) {
            if (b == 0) {
                return true;
            }
        }
        return false;
    }

    private static Object decodeStringKey(String s) {
        String trimmed = s.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("Kafka record key must not be empty or blank");
        }
        char first = trimmed.charAt(0);
        if (first == '[' || first == '{') {
            try {
                return MiniJson.parse(trimmed);
            } catch (RuntimeException ignored) {
                return s;
            }
        }
        return s;
    }

    private static List<Object> tupleFromKeyMap(
            List<String> keyFields, Map<?, ?> m, boolean orderedMap) {
        if (m.isEmpty()) {
            throw new IllegalArgumentException("Kafka struct/map key must be non-empty");
        }
        if (keyFields != null && !keyFields.isEmpty() && hasAnyKeyFieldRoot(m, keyFields)) {
            return extractKeyFieldsFromMap(keyFields, m);
        }
        if (orderedMap) {
            return validateTupleComponents(new ArrayList<>(m.values()), "Kafka struct/map key");
        }
        TreeMap<String, Object> sorted = new TreeMap<>();
        for (Map.Entry<?, ?> e : m.entrySet()) {
            sorted.put(String.valueOf(e.getKey()), e.getValue());
        }
        return validateTupleComponents(new ArrayList<>(sorted.values()), "Kafka map key");
    }

    private static boolean hasAnyKeyFieldRoot(Map<?, ?> m, List<String> keyFields) {
        for (String path : keyFields) {
            int dot = path.indexOf('.');
            String root = dot >= 0 ? path.substring(0, dot) : path;
            if (m.containsKey(root)) {
                return true;
            }
        }
        return false;
    }

    private static List<Object> extractKeyFieldsFromMap(List<String> keyFields, Object docValue) {
        List<Object> tuple = new ArrayList<>(keyFields.size());
        for (String path : keyFields) {
            Object part = extractFieldPath(docValue, path);
            if (part == null) {
                throw new IllegalArgumentException(
                        "configured strata.key.fields path '" + path + "' evaluated to null");
            }
            tuple.add(part);
        }
        return tuple;
    }

    private static List<Object> validateTupleComponents(Collection<?> components, String label) {
        if (components.isEmpty()) {
            throw new IllegalArgumentException(label + " must be non-empty");
        }
        List<Object> out = new ArrayList<>(components.size());
        int idx = 0;
        for (Object item : components) {
            if (item == null) {
                throw new IllegalArgumentException(
                        label + " component at index " + idx + " must not be null");
            }
            out.add(item);
            idx++;
        }
        return out;
    }
}
