#!/usr/bin/env bash
# Source file line-count gate.
# Every Rust source file under crates/*/src/ must stay at or below MAX_LINES (default 500).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MAX_LINES="${MAX_LINES:-500}"

mapfile -t FILES < <(
  cd "$ROOT_DIR" && find crates/*/src -type f -name '*.rs' 2>/dev/null | sort
)

failures=0
for rel in "${FILES[@]}"; do
  lines=$(wc -l < "$ROOT_DIR/$rel")
  if (( lines > MAX_LINES )); then
    printf 'FAIL  %5d > %5d  %s\n' "$lines" "$MAX_LINES" "$rel"
    failures=$((failures + 1))
  fi
done

if (( failures > 0 )); then
  echo ""
  echo "File-size gate failed: $failures file(s) exceeded ${MAX_LINES} lines."
  echo "Decompose large modules into cohesive files by responsibility."
  exit 1
fi

echo "File-size gate passed (${#FILES[@]} source files checked; ceiling ${MAX_LINES} lines)."
