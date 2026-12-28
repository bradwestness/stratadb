package io.stratadb.client;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;

/** KeyPattern colon parser and canonical FieldNamingPolicy translator ({@code FN}, {@code QY-02}). */
public final class KeyPatternParser {
    public record PatternElement(boolean any, StrataKeyCodec.KeyElement element) {}

    private KeyPatternParser() {}

    public static String translateFieldName(String name, String policy) {
        if ("exact".equals(policy)) {
            return name;
        }
        List<String> words = splitIdentifierWords(name);
        if ("snake_case".equals(policy) || "snakeCase".equals(policy)) {
            List<String> lower = new ArrayList<>(words.size());
            for (String w : words) {
                lower.add(w.toLowerCase(Locale.ROOT));
            }
            return String.join("_", lower);
        }
        if ("pascal_case".equals(policy) || "PascalCase".equals(policy)) {
            StringBuilder sb = new StringBuilder();
            for (String w : words) {
                sb.append(capitalize(w));
            }
            return sb.toString();
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < words.size(); i++) {
            sb.append(i == 0 ? words.get(i).toLowerCase(Locale.ROOT) : capitalize(words.get(i)));
        }
        return sb.toString();
    }

    public static List<PatternElement> parseKeyPattern(String raw) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        List<String> segments = new ArrayList<>();
        StringBuilder cur = new StringBuilder();
        for (int i = 0; i < raw.length(); i++) {
            char ch = raw.charAt(i);
            if (ch == '\\') {
                if (i + 1 >= raw.length()) {
                    throw new StrataException("InvalidArgument", "trailing backslash in key pattern");
                }
                cur.append(raw.charAt(++i));
            } else if (ch == ':') {
                segments.add(cur.toString());
                cur.setLength(0);
            } else {
                cur.append(ch);
            }
        }
        segments.add(cur.toString());

        List<PatternElement> out = new ArrayList<>(segments.size());
        for (String seg : segments) {
            if ("*".equals(seg)) {
                out.add(new PatternElement(true, null));
            } else if (seg.startsWith("0x")) {
                out.add(new PatternElement(false, StrataKeyCodec.KeyElement.ofBytes(StrataKeyCodec.fromHex(seg.substring(2)))));
            } else {
                UUID parsed = tryParseUuid(seg);
                if (parsed != null) {
                    out.add(new PatternElement(false, StrataKeyCodec.KeyElement.ofUuid(parsed)));
                } else {
                    out.add(new PatternElement(false, StrataKeyCodec.KeyElement.ofString(seg)));
                }
            }
        }
        return out;
    }

    private static UUID tryParseUuid(String s) {
        if (s.length() != 36) {
            return null;
        }
        try {
            return UUID.fromString(s);
        } catch (IllegalArgumentException ignored) {
            return null;
        }
    }

    private static List<String> splitIdentifierWords(String name) {
        List<String> words = new ArrayList<>();
        StringBuilder cur = new StringBuilder();
        for (int i = 0; i < name.length(); i++) {
            char ch = name.charAt(i);
            if (ch == '_' || ch == '-') {
                if (!cur.isEmpty()) {
                    words.add(cur.toString());
                    cur.setLength(0);
                }
                continue;
            }
            if (ch >= 'A' && ch <= 'Z' && !cur.isEmpty()) {
                words.add(cur.toString());
                cur.setLength(0);
            }
            cur.append(ch);
        }
        if (!cur.isEmpty()) {
            words.add(cur.toString());
        }
        return words;
    }

    private static String capitalize(String word) {
        if (word.isEmpty()) {
            return "";
        }
        return Character.toUpperCase(word.charAt(0)) + word.substring(1).toLowerCase(Locale.ROOT);
    }
}
