# NCZ MNEMOS + Codex

Two parts: connect Codex to MNEMOS (MCP), then make it use memory (hooks and an
`AGENTS.md` block). Connecting alone gives Codex the tools. The second part is
what makes it search memory before it works and save what it learns.

## 1. Connect (MCP)

See [docs/connectors/codex-cli.md](../../docs/connectors/codex-cli.md) for the
local stdio setup. For a remote server, run `mnemos remote connect-info codex`
and follow the printed steps.

## 2. Memory hooks (recommended)

Codex hooks use the same events and JSON as the Claude Code hooks, so this
bundle reuses the Claude Code scripts in `../claude-code/hooks/`:

| Hook | Event | What it does |
|------|-------|--------------|
| `mnemos-session-start.sh` | SessionStart (`startup`, `resume`) | Injects the most recent memories |
| `mnemos-user-prompt-submit.sh` | UserPromptSubmit | Searches memory for the prompt and injects the top matches |

There is no Stop hook for Codex. Its transcript format is not a stable
interface for hooks, so session transcripts are not ingested.

Both hooks do nothing when `MNEMOS_BASE` is unset, and they send the
`Authorization` header only when `MNEMOS_API_KEY` is set. They use the REST
API, so they need the API URL and, when authentication is on, an API key. The
OAuth passphrase used by remote MCP clients does not apply here.

### Install

```bash
./install.sh
```

This copies the scripts to `~/.codex/mnemos-hooks/`, creates
`~/.codex/mnemos-hooks.config` once (never overwritten), and merges two entries
into `~/.codex/hooks.json` after backing it up. Set `CODEX_HOME` to use another
home. Re-running does not duplicate entries.

Then:

1. Edit `~/.codex/mnemos-hooks.config` and set `MNEMOS_BASE`.
2. Start Codex and run `/hooks`. Codex runs a new or changed hook only after you
   trust it, so review and trust the two MNEMOS hooks once.
3. Check activity: `tail -n 20 /tmp/mnemos-hooks.log`.

### Uninstall

```bash
./uninstall.sh
```

Removes the MNEMOS entries from `hooks.json`. The scripts and the config file stay.

## 3. Instructions (`AGENTS.md`)

Codex reads `AGENTS.md`. Append [AGENTS.md.snippet](AGENTS.md.snippet) to the
repository's `AGENTS.md`, or to `~/.codex/AGENTS.md` to apply it everywhere. It
tells Codex when to search memory and when to store a decision.

## Environment variables

| Var | Required? | Purpose |
|-----|-----------|---------|
| `MNEMOS_BASE` | yes | MNEMOS REST endpoint |
| `MNEMOS_API_KEY` | when auth is on | Bearer key |
| `MNEMOS_CONTEXT_LIMIT` | default 5 | Memories injected at session start |
| `MNEMOS_SEARCH_LIMIT` | default 3 | Results injected per prompt |
| `MNEMOS_SEARCH_MIN_CHARS` | default 20 | Shortest prompt that triggers a search |
| `MNEMOS_HOOK_LOG` | default `/tmp/mnemos-hooks.log` | Hook activity log |
