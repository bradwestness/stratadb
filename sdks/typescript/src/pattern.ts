/** KeyPattern colon parser and canonical FieldNamingPolicy translator (`FN-01`..`FN-04`, `QY-02`). */

import { StrataError } from "./errors.ts";
import { hexToBytes, type KeyElement } from "./keys.ts";

export type FieldNamingPolicy =
  | "camel_case"
  | "snake_case"
  | "pascal_case"
  | "exact";

export type PatternElement =
  | { kind: "any" }
  | { kind: "eq"; element: KeyElement };

const UUID_RE =
  /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;

export function translateFieldName(
  name: string,
  policy: FieldNamingPolicy,
): string {
  if (policy === "exact") {
    return name;
  }
  const words = splitIdentifierWords(name);
  if (policy === "snake_case") {
    return words.map((w) => w.toLowerCase()).join("_");
  }
  if (policy === "pascal_case") {
    return words.map(capitalize).join("");
  }
  return words
    .map((w, i) => (i === 0 ? w.toLowerCase() : capitalize(w)))
    .join("");
}

function splitIdentifierWords(name: string): string[] {
  const words: string[] = [];
  let cur = "";
  for (const ch of name) {
    if (ch === "_" || ch === "-") {
      if (cur.length > 0) {
        words.push(cur);
        cur = "";
      }
      continue;
    }
    if (ch >= "A" && ch <= "Z" && cur.length > 0) {
      words.push(cur);
      cur = "";
    }
    cur += ch;
  }
  if (cur.length > 0) {
    words.push(cur);
  }
  return words;
}

function capitalize(word: string): string {
  if (word.length === 0) return "";
  return word[0].toUpperCase() + word.slice(1).toLowerCase();
}

export function parseKeyPattern(raw: string): PatternElement[] {
  if (raw.length === 0) return [];
  const segments: string[] = [];
  let cur = "";
  for (let i = 0; i < raw.length; i++) {
    const ch = raw[i];
    if (ch === "\\") {
      if (i + 1 >= raw.length) {
        throw new StrataError(
          "InvalidArgument",
          "trailing backslash in key pattern",
        );
      }
      cur += raw[++i];
    } else if (ch === ":") {
      segments.push(cur);
      cur = "";
    } else {
      cur += ch;
    }
  }
  segments.push(cur);

  return segments.map((seg): PatternElement => {
    if (seg === "*") return { kind: "any" };
    if (seg.startsWith("0x")) {
      return {
        kind: "eq",
        element: { type: "bytes", value: hexToBytes(seg.slice(2)) },
      };
    }
    if (UUID_RE.test(seg)) {
      return { kind: "eq", element: { type: "uuid", value: seg } };
    }
    return { kind: "eq", element: { type: "string", value: seg } };
  });
}
