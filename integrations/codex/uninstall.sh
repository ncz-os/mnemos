#!/usr/bin/env bash
# Remove the MNEMOS hook entries from ~/.codex/hooks.json. Leaves the scripts
# and the config file in place. Idempotent.

set -euo pipefail

CODEX_DIR="${CODEX_HOME:-$HOME/.codex}"
HOOKS_JSON="$CODEX_DIR/hooks.json"

command -v jq >/dev/null 2>&1 || { echo "error: jq is required" >&2; exit 1; }

if [[ ! -f "$HOOKS_JSON" ]]; then
  echo "[skip] $HOOKS_JSON does not exist"
  exit 0
fi

cp "$HOOKS_JSON" "$HOOKS_JSON.bak.$(date +%Y%m%d%H%M%S)"
tmp=$(mktemp)
jq '
  if .hooks then
    .hooks |= (
      with_entries(
        .value |= (
          map(.hooks |= map(select((.command // "") | contains("mnemos-hooks/") | not)))
          | map(select((.hooks | length) > 0))
        )
      )
      | with_entries(select((.value | length) > 0))
    )
  else . end
' "$HOOKS_JSON" > "$tmp"
mv "$tmp" "$HOOKS_JSON"
echo "[ok] removed MNEMOS entries from $HOOKS_JSON"
