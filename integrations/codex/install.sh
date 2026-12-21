#!/usr/bin/env bash
# MNEMOS hook installer for Codex. Idempotent: re-running is safe.
#
# Copies the two retrieval hook scripts under ~/.codex/mnemos-hooks/ and merges
# matching entries into ~/.codex/hooks.json with jq. A config template is
# copied once to ~/.codex/mnemos-hooks.config and never overwritten.
#
# The scripts are the same ones the Claude Code integration uses: Codex hooks
# read the same JSON on stdin and accept the same additionalContext reply.
#
# Codex runs a new or changed hook only after you trust it. After installing,
# start Codex and run /hooks once to review and trust the two MNEMOS hooks.

set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
SRC_HOOKS="$SCRIPT_DIR/../claude-code/hooks"
CODEX_DIR="${CODEX_HOME:-$HOME/.codex}"
HOOKS_DIR="$CODEX_DIR/mnemos-hooks"
CONFIG_PATH="$CODEX_DIR/mnemos-hooks.config"
HOOKS_JSON="$CODEX_DIR/hooks.json"

if ! command -v jq >/dev/null 2>&1; then
  echo "error: jq is required. Install with: brew install jq  (macOS) or apt install jq  (Debian/Ubuntu)" >&2
  exit 1
fi

mkdir -p "$HOOKS_DIR"
for f in mnemos-session-start.sh mnemos-user-prompt-submit.sh; do
  cp "$SRC_HOOKS/$f" "$HOOKS_DIR/$f"
  chmod +x "$HOOKS_DIR/$f"
done
echo "[ok] copied hook scripts to $HOOKS_DIR"

if [[ ! -f "$CONFIG_PATH" ]]; then
  cp "$SCRIPT_DIR/hooks.config.example" "$CONFIG_PATH"
  chmod 600 "$CONFIG_PATH"
  echo "[new] created $CONFIG_PATH: edit it to set MNEMOS_BASE"
else
  echo "[keep] $CONFIG_PATH already exists, not overwritten"
fi

[[ -f "$HOOKS_JSON" ]] || echo '{}' > "$HOOKS_JSON"
cp "$HOOKS_JSON" "$HOOKS_JSON.bak.$(date +%Y%m%d%H%M%S)"

# Each command sources the config, then runs the script. ${CODEX_HOME:-$HOME/.codex}
# is expanded by the shell Codex starts, so the entries survive a moved home.
mk_cmd() {
  printf '%s' "bash -c '[ -f \"\${CODEX_HOME:-\$HOME/.codex}/mnemos-hooks.config\" ] && . \"\${CODEX_HOME:-\$HOME/.codex}/mnemos-hooks.config\"; exec \"\${CODEX_HOME:-\$HOME/.codex}/mnemos-hooks/$1\"'"
}

tmp=$(mktemp)
jq \
  --arg session "$(mk_cmd mnemos-session-start.sh)" \
  --arg prompt  "$(mk_cmd mnemos-user-prompt-submit.sh)" \
  '
  def merge_hook(event; matcher; cmd):
    .hooks //= {} | .hooks[event] //= [] |
    if (.hooks[event] | map(.hooks // []) | flatten | map(.command) | any(. == cmd)) then .
    else .hooks[event] += [ ({"hooks": [ { "type": "command", "command": cmd, "statusMessage": "Loading MNEMOS memory" } ]}
                            + (if matcher == "" then {} else {"matcher": matcher} end)) ]
    end;
  merge_hook("SessionStart"; "startup|resume"; $session)
  | merge_hook("UserPromptSubmit"; ""; $prompt)
  ' "$HOOKS_JSON" > "$tmp"
mv "$tmp" "$HOOKS_JSON"
echo "[ok] merged hook entries into $HOOKS_JSON"

cat <<MSG

MNEMOS hooks installed for Codex.

Next steps:
  1. Edit $CONFIG_PATH and set MNEMOS_BASE (and MNEMOS_API_KEY if auth is on).
  2. Start Codex and run /hooks. Review and trust the two MNEMOS hooks; Codex
     skips a hook it has not been told to trust.
  3. Check activity:  tail -n 20 /tmp/mnemos-hooks.log

To remove the hook entries (scripts and config stay in place):
  $SCRIPT_DIR/uninstall.sh
MSG
