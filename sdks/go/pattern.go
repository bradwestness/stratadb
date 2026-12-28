package stratadb

import (
	"encoding/hex"
	"strings"
)

// PatternElement is one matcher segment from ParseKeyPattern.
type PatternElement struct {
	Any     bool
	Element KeyElement
}

// TranslateFieldName translates a field identifier according to camel_case, snake_case,
// pascal_case, or exact policy (`FN-01`..`FN-04`).
func TranslateFieldName(name, policy string) string {
	if policy == "exact" {
		return name
	}
	words := splitIdentifierWords(name)
	switch policy {
	case "snake_case", "snakeCase":
		lower := make([]string, len(words))
		for i, w := range words {
			lower[i] = strings.ToLower(w)
		}
		return strings.Join(lower, "_")
	case "pascal_case", "PascalCase":
		var b strings.Builder
		for _, w := range words {
			b.WriteString(capitalizeWord(w))
		}
		return b.String()
	default:
		var b strings.Builder
		for i, w := range words {
			if i == 0 {
				b.WriteString(strings.ToLower(w))
			} else {
				b.WriteString(capitalizeWord(w))
			}
		}
		return b.String()
	}
}

func splitIdentifierWords(name string) []string {
	var words []string
	var cur strings.Builder
	for _, r := range name {
		if r == '_' || r == '-' {
			if cur.Len() > 0 {
				words = append(words, cur.String())
				cur.Reset()
			}
			continue
		}
		if r >= 'A' && r <= 'Z' && cur.Len() > 0 {
			words = append(words, cur.String())
			cur.Reset()
		}
		cur.WriteRune(r)
	}
	if cur.Len() > 0 {
		words = append(words, cur.String())
	}
	return words
}

func capitalizeWord(word string) string {
	if word == "" {
		return ""
	}
	return strings.ToUpper(word[:1]) + strings.ToLower(word[1:])
}

// ParseKeyPattern parses a colon-delimited wildcard pattern string (`QY-02`).
func ParseKeyPattern(raw string) ([]PatternElement, error) {
	if raw == "" {
		return nil, nil
	}
	var segments []string
	var cur strings.Builder
	for i := 0; i < len(raw); i++ {
		ch := raw[i]
		if ch == '\\' {
			if i+1 >= len(raw) {
				return nil, &StrataError{
					Kind:    "InvalidArgument",
					Reason:  "BAD_PATTERN",
					Message: "trailing backslash in key pattern",
				}
			}
			i++
			cur.WriteByte(raw[i])
		} else if ch == ':' {
			segments = append(segments, cur.String())
			cur.Reset()
		} else {
			cur.WriteByte(ch)
		}
	}
	segments = append(segments, cur.String())

	out := make([]PatternElement, 0, len(segments))
	for _, seg := range segments {
		if seg == "*" {
			out = append(out, PatternElement{Any: true})
			continue
		}
		if strings.HasPrefix(seg, "0x") {
			data, err := hex.DecodeString(seg[2:])
			if err != nil {
				return nil, &StrataError{Kind: "InvalidArgument", Reason: "BAD_HEX", Message: err.Error()}
			}
			out = append(out, PatternElement{Element: KeyElement{Type: "bytes", Bytes: data}})
			continue
		}
		if len(seg) == 36 {
			if _, err := ParseUUIDBytes(seg); err == nil {
				out = append(out, PatternElement{Element: KeyElement{Type: "uuid", Str: seg}})
				continue
			}
		}
		out = append(out, PatternElement{Element: KeyElement{Type: "string", Str: seg}})
	}
	return out, nil
}
