# NCZ MNEMOS: generic MCP config for your agent or app

Use this when your agent or app speaks MCP but has no bundle in this directory.

## 1. Pick a transport

| Situation | Use | Credential |
|-----------|-----|------------|
| The client and MNEMOS are on the same machine or LAN | stdio: [mcp.stdio.json](mcp.stdio.json) (or [mcp.toml](mcp.toml)) | `MNEMOS_API_KEY` when auth is on |
| The client is elsewhere and sends a fixed header | HTTP with a header: [mcp.remote-http.json](mcp.remote-http.json) | the static token, `MNEMOS_MCP_TOKEN` |
| The client supports OAuth 2.1 and PKCE | HTTP with just the URL | the OAuth admin passphrase, typed once on the consent page |

The stdio bridge runs `mnemos serve mcp-stdio` as a child process of the
client. For the remote forms, run `mnemos remote connect-info generic` to get
the exact URL and steps for your server, and `mnemos remote status` to check the
setup first.

Do not mix the two remote credentials: the static token never goes on the
consent page, and the passphrase never goes in a header.

## 2. Make the agent use memory

The tools only help if the agent calls them. Add
[AGENTS.md.snippet](AGENTS.md.snippet) to whatever the agent reads as standing
instructions: an `AGENTS.md`, a system prompt, a rules file, or a project
instructions field. If the app lets you run a command at session start or before
each prompt, the hook scripts in `../claude-code/hooks/` take JSON on stdin and
print JSON with `additionalContext`, which works with any host that follows
that convention.

## 3. Check it

Ask the agent to store a short note, start a new session, and ask for it back.
