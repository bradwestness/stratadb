using System.Text;

namespace StrataDb.Client;

public readonly record struct PatternElement(bool IsAny, KeyElement? Element = null);

/// <summary>KeyPattern colon parser and canonical FieldNamingPolicy translator (<c>FN</c>, <c>QY-02</c>).</summary>
public static class KeyPatternParser
{
    public static string TranslateFieldName(string name, string policy)
    {
        if (policy == "exact")
        {
            return name;
        }
        var words = SplitIdentifierWords(name);
        return policy switch
        {
            "snake_case" or "snakeCase" => string.Join("_", words.Select(w => w.ToLowerInvariant())),
            "pascal_case" or "PascalCase" => string.Concat(words.Select(Capitalize)),
            _ => string.Concat(words.Select((w, i) => i == 0 ? w.ToLowerInvariant() : Capitalize(w))),
        };
    }

    public static List<PatternElement> ParseKeyPattern(string raw)
    {
        if (string.IsNullOrEmpty(raw))
        {
            return [];
        }
        var segments = new List<string>();
        var cur = new StringBuilder();
        for (var i = 0; i < raw.Length; i++)
        {
            var ch = raw[i];
            if (ch == '\\')
            {
                if (i + 1 >= raw.Length)
                {
                    throw new StrataException("InvalidArgument", "trailing backslash in key pattern");
                }
                cur.Append(raw[++i]);
            }
            else if (ch == ':')
            {
                segments.Add(cur.ToString());
                cur.Clear();
            }
            else
            {
                cur.Append(ch);
            }
        }
        segments.Add(cur.ToString());

        var output = new List<PatternElement>(segments.Count);
        foreach (var seg in segments)
        {
            if (seg == "*")
            {
                output.Add(new PatternElement(true));
            }
            else if (seg.StartsWith("0x", StringComparison.Ordinal))
            {
                try
                {
                    output.Add(new PatternElement(false, KeyElement.Bytes(Convert.FromHexString(seg[2..]))));
                }
                catch (FormatException ex)
                {
                    throw new StrataException("InvalidArgument", ex.Message);
                }
            }
            else if (Guid.TryParse(seg, out var guid))
            {
                output.Add(new PatternElement(false, KeyElement.Uuid(guid)));
            }
            else
            {
                output.Add(new PatternElement(false, KeyElement.String(seg)));
            }
        }
        return output;
    }

    private static List<string> SplitIdentifierWords(string name)
    {
        var words = new List<string>();
        var cur = new StringBuilder();
        foreach (var ch in name)
        {
            if (ch == '_' || ch == '-')
            {
                if (cur.Length > 0)
                {
                    words.Add(cur.ToString());
                    cur.Clear();
                }
                continue;
            }
            if (ch >= 'A' && ch <= 'Z' && cur.Length > 0)
            {
                words.Add(cur.ToString());
                cur.Clear();
            }
            cur.Append(ch);
        }
        if (cur.Length > 0)
        {
            words.Add(cur.ToString());
        }
        return words;
    }

    private static string Capitalize(string word) =>
        word.Length == 0 ? "" : char.ToUpperInvariant(word[0]) + word[1..].ToLowerInvariant();
}
