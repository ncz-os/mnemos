# Wiring an AI agent to NCZ MNEMOS (Claude Code · Cursor · Codex)

mnemos exposes its memory to agents over **MCP** via a small **stdio bridge** that talks to
the mnemos REST API (the compose stack publishes it on `http://localhost:5002`). Each agent
below spawns that bridge and gets two tools:

- **`create_memory`** — persist content and its embedding in the database
- **`search_memories`** — retrieve memories with semantic search

> The bridge runs with `mnemos serve mcp-stdio` on your machine or in the container.
> It reads `MNEMOS_BASE` (default `http://localhost:5002`) and `MNEMOS_API_KEY`.
> Export the key from the quickstart `.env` into the environment that launches
> your client. The bridge inherits it for the examples below.

Sanity-check the bridge on its own:
```bash
MNEMOS_BASE=http://localhost:5002 mnemos serve mcp-stdio
```

---

## Claude Code
Add an MCP server (project-scoped `.mcp.json`, or `claude mcp add`):

```jsonc
// .mcp.json  (project root)
{
  "mcpServers": {
    "mnemos": {
      "command": "mnemos",
      "args": ["serve", "mcp-stdio"],
      "env": { "MNEMOS_BASE": "http://localhost:5002" }
    }
  }
}
```
Or run `claude mcp add mnemos -- mnemos serve mcp-stdio` with `MNEMOS_BASE` in
your environment. Verify with `/mcp` in Claude Code and look for `mnemos`.

## Cursor
`~/.cursor/mcp.json` (global) or `.cursor/mcp.json` (project):
```jsonc
{
  "mcpServers": {
    "mnemos": {
      "command": "mnemos",
      "args": ["serve", "mcp-stdio"],
      "env": { "MNEMOS_BASE": "http://localhost:5002" }
    }
  }
}
```
Cursor → Settings → MCP shows the server + its tools once the file is saved.

## Codex
Codex reads MCP servers from `~/.codex/config.toml` (or `codex mcp add`):
```toml
# ~/.codex/config.toml
[mcp_servers.mnemos]
command = "mnemos"
args = ["serve", "mcp-stdio"]
env = { MNEMOS_BASE = "http://localhost:5002" }
```
Or run `codex mcp add mnemos -- mnemos serve mcp-stdio`. Confirm with `codex mcp list`.

---

## Usage pattern (all three)
Give the agent a standing instruction so it uses memory continuously, e.g.:

> Before starting non-trivial work, use `search_memories` for prior context. After solving something
> non-obvious, use `create_memory` (category `project`/`reference`/`feedback`) so the next session
> inherits it.

That turns Db2 CE into durable cross-session memory for your agent — the same pattern mnemos
runs in production, now free and local.

## No bridge on your PATH?
Run it straight from the mnemos container (it's in the image):
```bash
docker exec -i mnemos mnemos serve mcp-stdio
```
and set the agent's `command` to a tiny wrapper that runs that `docker exec -i …` line.
