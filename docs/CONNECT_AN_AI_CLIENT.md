# Connect an AI client to a remote NCZ MNEMOS server

This is the start-here guide for connecting Claude Code, Claude AI, ChatGPT,
Cursor or another MCP client to a NCZ MNEMOS server over the internet. It
walks from nothing to a working connector: expose the MCP edge through a
tunnel, set the OAuth issuer and admin passphrase, run `mnemos remote status`,
then connect the client.

`docs/REMOTE_ACCESS.md` is the reference for the same material — every tunnel
mode, URL rotation, and OAuth endpoint. This guide is the shortest path
through it.

## What you need

- A running MNEMOS MCP edge: `mnemos serve mcp-http --port 5004`. Pass
  `--port 5004` explicitly when launching through the CLI (the CLI default is
  `5003`, whereas `MNEMOS_MCP_PORT` and `mnemos remote status` default to
  `5004`). Port **5004** serves both the MCP transport and the OAuth discovery,
  authorize and token endpoints. Port 5002 is the REST API; do not tunnel that
  for a connector.
- A tunnel or reverse proxy that terminates TLS in front of `127.0.0.1:5004`.
- Two credentials kept apart:
  - **OAuth admin passphrase** (`MNEMOS_OAUTH_ADMIN_PASSPHRASE`) — typed on
    the OAuth consent page by OAuth clients.
  - **Static bearer token** (`MNEMOS_MCP_TOKEN` or `MNEMOS_MCP_TOKENS`) — sent
    in an `Authorization` header by header-token clients only.

OAuth clients (Claude Code over HTTP, Claude AI, ChatGPT) never use the static
bearer token. Pasting the bearer token into the consent page is rejected; the
page says so. Header-token clients never see the consent page. The credential
each flow uses is stated in full under
[Connect each client](#4-connect-each-client) and by
`mnemos remote connect-info <client>`.

## 1. Expose the MCP edge

Pick one tunnel. Each example targets the MCP edge on **5004** and is a
systemd unit that carries `PartOf=mnemos.service` (or `PartOf=mnemos-api.service`
on Podman quadlet installs) so the tunnel follows the server through restarts
and upgrades. Do not use `BindsTo=`: a unit bound with `BindsTo=` stops with
the server and stays down after an image roll or restart.

### ngrok with a reserved domain

```ini
# /etc/systemd/system/mnemos-tunnel.service
[Unit]
Description=ngrok tunnel for the MNEMOS MCP edge
After=network-online.target mnemos.service
Wants=network-online.target
PartOf=mnemos.service

[Service]
ExecStart=/usr/local/bin/ngrok http 5004 --url=https://mnemos.example.com
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

### Cloudflare Tunnel

```yaml
# ~/.cloudflared/config.yml
tunnel: <tunnel-id>
credentials-file: /root/.cloudflared/<tunnel-id>.json
ingress:
  - hostname: mnemos.example.com
    service: http://localhost:5004
    httpHostHeader: "mnemos.example.com"
  - service: http_status:404
```

```ini
# /etc/systemd/system/mnemos-tunnel.service
[Unit]
Description=Cloudflare tunnel for the MNEMOS MCP edge
After=network-online.target mnemos.service
Wants=network-online.target
PartOf=mnemos.service

[Service]
ExecStart=/usr/local/bin/cloudflared tunnel run <tunnel-id>
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

### Tailscale Funnel

```ini
# /etc/systemd/system/mnemos-tunnel.service
[Unit]
Description=Tailscale Funnel for the MNEMOS MCP edge
After=network-online.target mnemos.service
Wants=network-online.target
PartOf=mnemos.service

[Service]
ExecStart=/usr/bin/tailscale funnel 5004
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

The Funnel host is the tailnet-specific form `https://<machine>.<tailnet>.ts.net`.

After writing a unit, reload and start it:

```bash
systemctl daemon-reload
systemctl enable --now mnemos-tunnel
systemctl status mnemos-tunnel
```

## 2. Set the issuer and the admin passphrase

The issuer must be the exact public HTTPS URL the tunnel serves. MNEMOS builds
its discovery documents from `MNEMOS_OAUTH_ISSUER`, not from the incoming
request host.

```bash
MNEMOS_OAUTH_ISSUER=https://mnemos.example.com
MNEMOS_OAUTH_ADMIN_PASSPHRASE=<admin passphrase>
MNEMOS_MCP_AUTH_ENABLED=true
```

The MCP edge itself requires `MNEMOS_OAUTH_ISSUER` to enable OAuth and fails
closed when it is unset; restart the MCP edge after changing it.
`MNEMOS_PUBLIC_URL` is only a fallback used by `mnemos remote status` and
`mnemos remote connect-info` when `MNEMOS_OAUTH_ISSUER` is unset (the issuer
wins when both are set).

Leave `MNEMOS_OAUTH_SIGNING_KEY` unset unless you have a reason to override
it: the first boot generates and persists one in the node database.

To publish the MCP endpoint under a shorter path in the tunnel route list, set
`MNEMOS_MCP_EXTRA_PATHS` to a comma-separated list such as `/connect`. Each
entry starts with `/`; the canonical `/mcp` path always answers.

## 3. Run `mnemos remote status`

```bash
mnemos remote status
```

The command is read-only. It probes the local MCP edge on loopback and the
configured public URL, and prints one line per check with an `ok`, `warn` or
`fail` verdict. Every `fail` prints its fix. It exits `0` only when every
check is `ok`.

What it reports:

- the local MCP edge reachable and its port;
- the configured public URL (`MNEMOS_OAUTH_ISSUER`, or `MNEMOS_PUBLIC_URL`
  when the issuer is unset) and which variable it came from;
- whether the public URL answers `/healthz`,
  `/.well-known/oauth-authorization-server` and
  `/.well-known/oauth-protected-resource`;
- issuer consistency with both discovery documents;
- whether an admin passphrase is configured and whether static bearer auth is
  enabled — never a secret value or its length;
- the exact connector URL to paste: `<public URL>/mcp`, with any
  `MNEMOS_MCP_EXTRA_PATHS` aliases.

Add `--json` for a machine-readable report.

## 4. Connect each client

Connecting only gives an agent the tools. To make it search memory before it
works and save what it learns, also install the memory prompts for that client:
see [integrations/README.md](../integrations/README.md) (Claude Code and Codex
hooks, ChatGPT instructions, a generic MCP config and instructions block).

For copy-ready steps, run:

```bash
mnemos remote connect-info claude-code
mnemos remote connect-info claude-ai
mnemos remote connect-info chatgpt
mnemos remote connect-info codex
mnemos remote connect-info cursor
mnemos remote connect-info generic
```

`connect-info` reads the public URL from `MNEMOS_OAUTH_ISSUER` (or
`MNEMOS_PUBLIC_URL` when the issuer is unset), or from `--public-url`. It
exits with an error when no public URL is configured rather than printing
steps for a placeholder host.

| Client | Connector URL | Credential used |
|---|---|---|
| Claude Code | `https://mnemos.example.com/mcp` | OAuth: admin passphrase at consent |
| Claude AI | `https://mnemos.example.com/mcp` | OAuth: admin passphrase at consent |
| ChatGPT | `https://mnemos.example.com/mcp` | OAuth: admin passphrase at consent |
| Codex | `https://mnemos.example.com/mcp` | OAuth: admin passphrase at consent |
| Cursor | `https://mnemos.example.com/mcp` | Static bearer token in a header |
| Generic | `https://mnemos.example.com/mcp` | OAuth passphrase, or static bearer token |

OAuth clients (Claude Code, Claude AI, ChatGPT, Codex) sign in on the consent page
with the admin passphrase and never use the static bearer token. Header-token
clients (Cursor) use the static bearer token in an `Authorization` header.

### Claude Code

```bash
claude mcp add --transport http mnemos https://mnemos.example.com/mcp
```

Claude Code opens the browser consent page. Enter the admin passphrase.

### Claude AI (custom connector)

In Claude, open Settings → Connectors → Add custom connector. Paste the
connector URL. Leave client ID and client secret empty. On the consent page,
enter the admin passphrase.

### ChatGPT (Developer Mode)

Enable Developer Mode: ChatGPT → Settings → Connectors → Advanced → Enable
Developer Mode. Add a custom connector with the URL. Leave client ID and
client secret empty. Approve the consent page with the admin passphrase.

### Cursor

Add the server to `~/.cursor/mcp.json`:

```json
{
  "mcpServers": {
    "mnemos": {
      "url": "https://mnemos.example.com/mcp",
      "headers": {
        "Authorization": "Bearer $MNEMOS_MCP_TOKEN"
      }
    }
  }
}
```

Restart Cursor after saving.

### Generic client

Point the client at the connector URL. A client that supports OAuth 2.1 + PKCE
discovers the authorization server and shows the consent page. A client that
sends a fixed header uses `Authorization: Bearer <token>` with the static
bearer token.

## What the consent page looks like

A single field labelled **Admin passphrase** with a submit button. The
authorization request's fields are carried as hidden inputs, so a mistyped
passphrase can be retried without restarting the client. A rejected value
re-renders the same page with the message that the passphrase was not
accepted. The page never echoes the value and never shows the bearer token.

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| Consent page says the passphrase was not accepted | The static bearer token or an access token was pasted instead of the admin passphrase | Enter `MNEMOS_OAUTH_ADMIN_PASSPHRASE` and press Retry |
| `404` on `/.well-known/oauth-protected-resource/<path>` | The server predates path-suffixed discovery | Upgrade the MCP edge; it serves the suffixed path its clients derive |
| Connector worked, then stopped after a restart | The tunnel unit used `BindsTo=` and stayed down | Change the unit to `PartOf=mnemos.service` (or `PartOf=mnemos-api.service` for Podman quadlets), then `systemctl daemon-reload` and restart the tunnel unit |
| `Invalid OAuth issuer` | `MNEMOS_OAUTH_ISSUER` does not match the public URL | Set it to the exact public HTTPS URL and restart the MCP edge |
| ngrok shows an interstitial page | The free tier shows a browser warning before forwarding | Use a reserved domain in ngrok, or a Cloudflare named tunnel or Tailscale Funnel, so the connector gets through without the warning |
| Connector URL returns `404` | The path is not `/mcp` and not a configured alias | Use `<public URL>/mcp` or add the alias to `MNEMOS_MCP_EXTRA_PATHS` |

Run `mnemos remote status` after any change. A `fail` names its fix.
