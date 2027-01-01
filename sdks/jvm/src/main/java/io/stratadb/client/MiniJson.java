package io.stratadb.client;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Zero-dependency RFC 8259 JSON parser and serializer for the standalone JVM SDK. */
public final class MiniJson {
    static final int MAX_DEPTH = 128;
    static final int MAX_INPUT_CHARS = 16 * 1024 * 1024;

    private final String src;
    private int pos;

    private MiniJson(String src) {
        this.src = src;
    }

    public static Object parse(String json) {
        if (json == null) {
            throw new StrataException("InvalidArgument", "JSON input must not be null");
        }
        if (json.length() > MAX_INPUT_CHARS) {
            throw new StrataException(
                    "InvalidArgument",
                    "JSON input exceeds maximum size of " + MAX_INPUT_CHARS + " characters");
        }
        MiniJson p = new MiniJson(json);
        Object val = p.parseValue(0);
        p.skipWs();
        if (p.pos != p.src.length()) {
            throw new StrataException("InvalidArgument", "trailing characters in JSON");
        }
        return val;
    }

    public static String stringify(Object val) {
        StringBuilder sb = new StringBuilder();
        writeJson(sb, val, 0);
        return sb.toString();
    }

    private Object parseValue(int depth) {
        if (depth > MAX_DEPTH) {
            throw new StrataException(
                    "InvalidArgument", "JSON nesting depth exceeds maximum of " + MAX_DEPTH);
        }
        skipWs();
        if (pos >= src.length()) {
            throw new StrataException("InvalidArgument", "unexpected end of JSON");
        }
        char ch = src.charAt(pos);
        return switch (ch) {
            case '{' -> parseObject(depth + 1);
            case '[' -> parseArray(depth + 1);
            case '"' -> parseString();
            case 't' -> parseLiteral("true", Boolean.TRUE);
            case 'f' -> parseLiteral("false", Boolean.FALSE);
            case 'n' -> parseLiteral("null", null);
            default -> parseNumber();
        };
    }

    private Map<String, Object> parseObject(int depth) {
        if (depth > MAX_DEPTH) {
            throw new StrataException(
                    "InvalidArgument", "JSON nesting depth exceeds maximum of " + MAX_DEPTH);
        }
        pos++;
        Map<String, Object> map = new LinkedHashMap<>();
        skipWs();
        if (pos < src.length() && src.charAt(pos) == '}') {
            pos++;
            return map;
        }
        while (true) {
            skipWs();
            String key = parseString();
            skipWs();
            expect(':');
            Object val = parseValue(depth);
            map.put(key, val);
            skipWs();
            if (pos < src.length() && src.charAt(pos) == ',') {
                pos++;
                continue;
            }
            expect('}');
            return map;
        }
    }

    private List<Object> parseArray(int depth) {
        if (depth > MAX_DEPTH) {
            throw new StrataException(
                    "InvalidArgument", "JSON nesting depth exceeds maximum of " + MAX_DEPTH);
        }
        pos++;
        List<Object> list = new ArrayList<>();
        skipWs();
        if (pos < src.length() && src.charAt(pos) == ']') {
            pos++;
            return list;
        }
        while (true) {
            list.add(parseValue(depth));
            skipWs();
            if (pos < src.length() && src.charAt(pos) == ',') {
                pos++;
                continue;
            }
            expect(']');
            return list;
        }
    }

    private String parseString() {
        expect('"');
        StringBuilder sb = new StringBuilder();
        while (pos < src.length()) {
            char ch = src.charAt(pos++);
            if (ch == '"') {
                return sb.toString();
            }
            if (ch == '\\') {
                if (pos >= src.length()) {
                    throw new StrataException("InvalidArgument", "unterminated escape");
                }
                char esc = src.charAt(pos++);
                switch (esc) {
                    case '"', '\\', '/' -> sb.append(esc);
                    case 'b' -> sb.append('\b');
                    case 'f' -> sb.append('\f');
                    case 'n' -> sb.append('\n');
                    case 'r' -> sb.append('\r');
                    case 't' -> sb.append('\t');
                    case 'u' -> {
                        if (pos + 4 > src.length()) {
                            throw new StrataException("InvalidArgument", "truncated unicode escape");
                        }
                        String hex = src.substring(pos, pos + 4);
                        try {
                            sb.append((char) Integer.parseInt(hex, 16));
                        } catch (NumberFormatException ex) {
                            throw new StrataException("InvalidArgument", "invalid unicode escape \\u" + hex);
                        }
                        pos += 4;
                    }
                    default -> throw new StrataException("InvalidArgument", "bad escape \\" + esc);
                }
            } else {
                sb.append(ch);
            }
        }
        throw new StrataException("InvalidArgument", "unterminated string");
    }

    private Object parseLiteral(String lit, Object val) {
        if (!src.startsWith(lit, pos)) {
            throw new StrataException("InvalidArgument", "invalid JSON token");
        }
        pos += lit.length();
        return val;
    }

    private Number parseNumber() {
        int start = pos;
        if (pos < src.length() && src.charAt(pos) == '-') {
            pos++;
        }
        boolean isFloat = false;
        while (pos < src.length()) {
            char c = src.charAt(pos);
            if (c >= '0' && c <= '9') {
                pos++;
            } else if (c == '.' || c == 'e' || c == 'E' || c == '+' || c == '-') {
                if ((c == '+' || c == '-') && pos == start) {
                    break;
                }
                isFloat = true;
                pos++;
            } else {
                break;
            }
        }
        String raw = src.substring(start, pos);
        if (isFloat) {
            return Double.parseDouble(raw);
        }
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException ex) {
            return Double.parseDouble(raw);
        }
    }

    private void skipWs() {
        while (pos < src.length() && Character.isWhitespace(src.charAt(pos))) {
            pos++;
        }
    }

    private void expect(char expected) {
        if (pos >= src.length() || src.charAt(pos) != expected) {
            throw new StrataException("InvalidArgument", "expected '" + expected + "' in JSON");
        }
        pos++;
    }

    private static void writeJson(StringBuilder sb, Object val, int depth) {
        if (depth > MAX_DEPTH) {
            throw new StrataException(
                    "InvalidArgument", "JSON serialization depth exceeds maximum of " + MAX_DEPTH);
        }
        if (val == null) {
            sb.append("null");
        } else if (val instanceof Boolean b) {
            sb.append(b ? "true" : "false");
        } else if (val instanceof Number n) {
            sb.append(n);
        } else if (val instanceof String s) {
            writeString(sb, s);
        } else if (val instanceof List<?> list) {
            sb.append('[');
            for (int i = 0; i < list.size(); i++) {
                if (i > 0) sb.append(',');
                writeJson(sb, list.get(i), depth + 1);
            }
            sb.append(']');
        } else if (val instanceof Map<?, ?> map) {
            sb.append('{');
            boolean first = true;
            for (Map.Entry<?, ?> e : map.entrySet()) {
                if (!first) sb.append(',');
                first = false;
                writeString(sb, String.valueOf(e.getKey()));
                sb.append(':');
                writeJson(sb, e.getValue(), depth + 1);
            }
            sb.append('}');
        } else {
            writeString(sb, String.valueOf(val));
        }
    }

    private static void writeString(StringBuilder sb, String s) {
        sb.append('"');
        for (int i = 0; i < s.length(); i++) {
            char ch = s.charAt(i);
            switch (ch) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\b' -> sb.append("\\b");
                case '\f' -> sb.append("\\f");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> {
                    if (ch < 0x20) {
                        sb.append(String.format("\\u%04x", (int) ch));
                    } else {
                        sb.append(ch);
                    }
                }
            }
        }
        sb.append('"');
    }
}
