# Remote access — internet-facing clients and remote agents

> **Start here:** [Connect an AI client](CONNECT_AN_AI_CLIENT.md) is the
> step-by-step guide from nothing to a connected client. This page is the
> reference it builds on.

This page is the single entry point for reaching MNEMOS from outside the local
network: OAuth/OIDC login, MCP OAuth for connectors, tunnel services
(ngrok, Cloudflare Tunnel, Tailscale Funnel, generic reverse proxy), VPN /
Tailscale overlay access, and the `graeae-oauth-shim` service.

Related pages:

- [docs/connectors/README.md](connectors/README.md) — connector guide with tunnel setup (ngrok, Cloudflare named tunnel, Cloudflare quick tunnel) and VPN/Tailscale overlay access
- [docs/connectors/chatgpt-pro-developer-mode.md](connectors/chatgpt-pro-developer-mode.md) — full walkthrough for ChatGPT / Codex remote OAuth
- [docs/INSTALL.md](INSTALL.md) — installation, environment variables, and authentication setup

---

## Built-in OAuth / OIDC login

MNEMOS ships its own OpenID Connect provider. The core implementation lives in
`mnemos/core/oauth.py`; the login/callback endpoints are in
`mnemos/api/routes/oauth.py` (mounted under `/auth/oauth`) and the admin
provider endpoints live in `mnemos/api/routes/admin.py`.

Key endpoints:

| Endpoint | Purpose |
|---|---|
| `GET /auth/oauth/providers` | List enabled login providers (public) |
| `GET /auth/oauth/{provider}/login` | Start an authorization-code login, redirecting to the provider |
| `GET /auth/oauth/{provider}/callback` | Provider redirect target; exchanges code, provisions user, sets the `mnemos_session` cookie |
| `POST /auth/oauth/logout` | Invalidate the current session (or all sessions with `all_devices=true`) |
| `GET /auth/oauth/me` | Current-user profile |
| `GET /admin/oauth/providers` | List configured providers (admin) |
| `POST /admin/oauth/providers` | Create a provider (admin) |
| `PATCH /admin/oauth/providers/{name}` | Update a provider (admin) |
| `DELETE /admin/oauth/providers/{name}` | Delete a provider (admin) |
| `GET /admin/oauth/identities` | List linked identities (admin) |

Schema migrations: `0004_oauth_providers`, `0005_oauth_identities`,
`0006_oauth_sessions`, `0038_oauth_sessions_consultations`, `0053_mcp_oauth`.

**Environment variables** (`mnemos/core/config.py` `oauth` settings):

- `MNEMOS_OAUTH_ISSUER` — public issuer URL, used for discovery and redirects
- `MNEMOS_OAUTH_ADMIN_PASSPHRASE` — admin authentication for the OAuth admin routes
- `MNEMOS_OAUTH_SIGNING_KEY` — key the MCP-edge OAuth service signs tokens with
- `MNEMOS_OAUTH_REGISTRATION_SECRET` — dynamic client-registration secret

The OAuth discovery document and the authorization-code endpoints used by
connectors (`/.well-known/oauth-authorization-server`,
`/.well-known/oauth-protected-resource`, `/oauth/authorize`, `/oauth/token`,
`/oauth/register`) are served by the MCP edge (`mnemos serve mcp-http`; the
examples here start it on port 5004), not by the REST API on 5002 — see the next section.

---

## MCP OAuth for connectors

When `MNEMOS_MCP_AUTH_ENABLED` is `true`, the MCP endpoint requires OAuth 2.1.
This is covered by migration `0053_mcp_oauth.sql` and documented in
[docs/connectors/chatgpt-pro-developer-mode.md](connectors/chatgpt-pro-developer-mode.md).

To enable remote connectors (ChatGPT, Codex, etc.):

1. Enable Developer Mode on your OpenAI account (ChatGPT → Settings → Connectors → Advanced → Enable Developer Mode).
2. Set `MNEMOS_MCP_AUTH_ENABLED=true` and `MNEMOS_OAUTH_ISSUER` to your public HTTPS URL.
3. Set `MNEMOS_OAUTH_ADMIN_PASSPHRASE`.
4. Start the server with `mnemos serve mcp-http`.

`mnemos serve mcp-http` listens on port 5003 unless you pass `--port`; the
examples in this guide, the tunnel manager and the bare module use
**port 5004**, so start it with `mnemos serve mcp-http --port 5004`. That single
process serves both the MCP transport (`/sse`, `/mcp`, `/messages/`) and the
OAuth endpoints the connector needs (`/.well-known/oauth-authorization-server`,
`/.well-known/oauth-protected-resource`, `/oauth/authorize`, `/oauth/token`,
`/oauth/register`). Publish **5004** through your tunnel or reverse proxy — not
5002. Port 5002 is the REST API; exposing it instead sends connector traffic to
the wrong listener. Because both surfaces share the one port, no path-based
split between two listeners is needed.

The connectors page (`docs/connectors/chatgpt-pro-developer-mode.md`) walks
through registering the connector URL, redirect URIs, and client settings.

**Which credential goes where.** OAuth clients (ChatGPT, Claude, Codex
connectors) never use the static bearer token. They sign in once on the consent
page with the **admin passphrase** (`MNEMOS_OAUTH_ADMIN_PASSPHRASE`) and the
server then issues them their own access token. The static `MNEMOS_MCP_TOKEN`
is only for clients that send a fixed `Authorization: Bearer` header. Pasting
the bearer token into the consent page is rejected, and the page says so.

**Serving the MCP endpoint at another path.** The connector URL is your public
URL plus the MCP path, `/mcp` by default. To publish it under a different path
(for example a shorter one in a tunnel's route list), set
`MNEMOS_MCP_EXTRA_PATHS` to a comma-separated list such as `/connect`. Each
entry must start with `/` and must not begin with `/oauth`, `/.well-known`,
`/sse` or `/health`; invalid entries are logged and ignored. The same handler
answers at `/mcp` and at every alias, and discovery works at the aliased path.
The default is empty.

---

## Tunnels

MNEMOS has an admin tunnel management interface (`mnemos/api/routes/tunnels.py`),
gated behind `MNEMOS_TUNNELS_ENABLED` and root auth:

- `POST /admin/tunnels/start` — open a tunnel and return the connector URL and token
- `GET /admin/tunnels/status` — current tunnel status
- `DELETE /admin/tunnels/stop` — tear the active tunnel down

There is one active tunnel per process; the REST contract carries no tunnel id.

The connector docs (`docs/connectors/README.md`) describe two external tunnel
modes for remote OAuth. Every example forwards to the MCP edge on **5004**
(the process started by `mnemos serve mcp-http`), because that is where the
connector's MCP and OAuth endpoints are served:

- **Cloudflare Tunnel** (named tunnel) — stable URL, API-scriptable. Configured via `cloudflared tunnel run <name>` with a `config.yml` containing `hostname`, `service: http://localhost:5004`, `httpHostHeader`, and `ingress`.
- **Cloudflare Tunnel** (quick tunnel) — temporary URL via `cloudflared tunnel --url http://localhost:5004`. The URL rotates each run.
- **ngrok** — free tier rotates the URL on every restart (`ngrok http 5004`).

Tailscale Funnel is listed in the connector docs as another tunnel option for
exposing a local port.

### Keep the tunnel up when the server restarts

If the tunnel runs as a systemd service, tie it to the server with
`PartOf=mnemos-api.service` and **not** `BindsTo=`. `BindsTo=` stops the tunnel
whenever `mnemos-api` stops, and `Restart=always` does not bring a unit back
that was stopped as a dependency, so after an upgrade or restart the connector
stays down until someone starts the tunnel by hand. `PartOf=` propagates
restarts and stops without that trap. Example (replace the hostname with your
reserved tunnel domain):

```ini
# /etc/systemd/system/mnemos-tunnel.service
[Unit]
Description=Public tunnel for the NCZ MNEMOS MCP edge
After=network-online.target mnemos-api.service
Wants=network-online.target
PartOf=mnemos-api.service

[Service]
ExecStart=/usr/local/bin/ngrok http 5004 --url=https://mnemos.example.com
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

After changing a unit, run `systemctl daemon-reload` and
`systemctl restart mnemos-tunnel`. Check the tunnel before debugging
authentication: if `curl https://mnemos.example.com/healthz` fails, the problem
is the tunnel, not OAuth.

---

## Reaching a private server over VPN / Tailscale overlay

The connector docs (`docs/connectors/README.md`) describe accessing a private
MNEMOS instance over an overlay network without publishing the port to the
internet:

- **Tailscale** — run `tailscale serve --bg 5004` to serve HTTPS over the
  tailnet, proxying the MCP edge on port 5004. (Tailscale Serve takes the
  local target port as its argument; it then publishes on HTTPS for the
  tailnet.) Set `MNEMOS_OAUTH_ISSUER` to the resulting Tailscale HTTPS URL,
  which uses the tailnet-specific `https://<machine>.<tailnet>.ts.net` form
  (or a configured custom domain) — not `*.tailscale.net`. This keeps the
  server reachable only within the tailnet.
- **Tailscale Funnel** — exposes the tailnet server to the internet via
  `tailscale funnel`. This is public exposure; keep auth on.
- **Generic VPN** — if the server is reachable via VPN, point the connector
  URL and `MNEMOS_OAUTH_ISSUER` at the VPN IP or hostname.

Streaming replication (`docs/STREAMING_REPLICATION.md`) and node relay
(`docs/NODE_RELAY_BRIDGE.md`) describe related network patterns but do not
change the OAuth or tunnel configuration above.

---

## The graeae-oauth-shim service

`deploy/graeae-oauth-shim` is a **loopback-only inference shim**. It is not an
internet gateway and does not serve MNEMOS API routes to remote clients. It
binds to `127.0.0.1`, proxies inference requests, and handles local OAuth flow
for the graeae router. It should not be exposed via tunnel or reverse proxy.

---

## Checklist for remote access

- Keep `MNEMOS_MCP_AUTH_ENABLED=true` and `MNEMOS_OAUTH_ISSUER` set.
- Bind the server to `127.0.0.1` or a private interface; do not bind to `0.0.0.0`.
- Terminate TLS in front (tunnel, reverse proxy, or load balancer). MNEMOS itself listens on HTTP.
- Restrict origins: configure the tunnel or proxy to allow only the expected connector domains.
- Rotate tokens by re-running the connector's OAuth flow; there is no separate token-rotation endpoint.
- Do not publish the plain HTTP port to the internet. This applies to both the
  REST API (`5002`) and the MCP edge (`5004`); terminate TLS in a tunnel or
  proxy in front, and publish only the MCP edge (`5004`) where a connector
  needs it.

---

## Tunnel and proxy services — URL mapping

MNEMOS builds its OAuth issuer, authorization endpoints, token endpoints, and
discovery metadata from `MNEMOS_OAUTH_ISSUER`, not from the incoming request
host. Behind a tunnel or reverse proxy, set `MNEMOS_OAUTH_ISSUER` to the
**public** URL, and keep the origin on `http://127.0.0.1:5004` — the
`mnemos serve mcp-http` listener that serves the connector's MCP and OAuth
endpoints.

### ngrok

```bash
ngrok http 5004
```

The free tier rotates the URL on each restart. When the URL changes:

- Update `MNEMOS_OAUTH_ISSUER` to the new `https://<id>.ngrok-free.app`.
- Point the connector's resource/connector URL at the new host (keep the
  `/sse` path, e.g. `https://<id>.ngrok-free.app/sse`).
- The connector's `redirect_uris` (its callback URLs) do not change unless
  the client's own callback changes; leave them alone.

### Cloudflare Tunnel — quick

```bash
cloudflared tunnel --url http://localhost:5004
```

The URL is printed in the terminal and rotates on each run. Update
`MNEMOS_OAUTH_ISSUER` and the connector's resource URL whenever it changes.
The connector's `redirect_uris` normally stay the same.

### Cloudflare Tunnel — named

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

```bash
cloudflared tunnel run <tunnel-id>
```

Set `MNEMOS_OAUTH_ISSUER=https://mnemos.example.com`. The URL is stable; only
update it if you rename the hostname or tunnel.

### Tailscale Funnel

```bash
tailscale funnel 5004
```

This exposes the tailnet server to the public internet via Tailscale's funnel
endpoint. Set `MNEMOS_OAUTH_ISSUER` to the funnel URL, which uses the
tailnet-specific form `https://<machine>.<tailnet>.ts.net` (or a configured
custom domain). Update the issuer and connector resource URL if the machine
name or tailnet changes; the connector's `redirect_uris` only change if the
client's callback changes.

### Generic reverse proxy

Any reverse proxy (nginx, Caddy, Traefik) that terminates TLS and forwards to
`http://127.0.0.1:5004` works. Set `MNEMOS_OAUTH_ISSUER` to the proxy's public
HTTPS URL.

---

## What to change when the URL rotates

When a free-tier tunnel URL changes (ngrok quick, Cloudflare quick), two
distinct URLs are involved:

- the **resource/connector URL** and `MNEMOS_OAUTH_ISSUER` — these follow the
  tunnel's public host, so they must be updated; and
- the client's **`redirect_uris`** (callback URLs, e.g.
  `https://chatgpt.com/connector_platform_oauth_redirect` or a Codex
  loopback callback) — these belong to the client, not to the tunnel, and do
  not normally change when the tunnel host rotates. Changing them in response
  to a tunnel rotation can itself cause `redirect_uri_mismatch`.

Steps when a free-tier tunnel URL changes:

1. Restart MNEMOS with the new `MNEMOS_OAUTH_ISSUER`.
2. Update the connector's resource URL (ChatGPT connector URL ending in
   `/sse`, Codex MCP URL, etc.) to the new host.
3. Change the registered `redirect_uri` only if the client's own callback URL
   actually changed.
4. Re-register or update the client if using dynamic client registration.

For stable named tunnels (Cloudflare named, Tailscale serve, static reverse
proxy), the URL should not change; only update the issuer and resource URL if
the hostname or certificate changes.

---

## Troubleshooting

| Symptom | Check |
|---|---|
| `Invalid OAuth issuer` in ChatGPT / Codex | `MNEMOS_OAUTH_ISSUER` is not set, or does not match the tunnel/proxy public URL. Restart with the correct URL. |
| `redirect_uri_mismatch` | The `redirect_uri` the client sent does not match one registered for that OAuth client. Re-register the client (or fix its `redirect_uris` in the connector settings) — do not change them merely because the tunnel host rotated. |
| Discovery endpoint returns wrong URL | The server is behind a proxy but `MNEMOS_OAUTH_ISSUER` still points to a local URL such as `http://localhost:5004`. Set it to the public HTTPS URL. |
| `401` / `403` on MCP endpoint | `MNEMOS_MCP_AUTH_ENABLED` is `true` but the connector has no valid token, or the token is stale. Re-authorize the connector to get a fresh token. |
| Tunnel drops connections | The tunnel process died or the free-tier URL expired. Restart the tunnel and update `MNEMOS_OAUTH_ISSUER`. |
| `404` on `/.well-known/oauth-protected-resource/<path>` | The server predates path-suffixed discovery. Upgrade; the same document is then served at the suffixed path that clients derive from the connector URL. |
| Consent page says "Passphrase not accepted" | The value entered is not `MNEMOS_OAUTH_ADMIN_PASSPHRASE`. An access token or the static bearer token is not the passphrase. Enter the passphrase and press Retry; the authorization request is kept. |
| Connector URL gives `404` | The URL path is not served. Use `<public URL>/mcp`, or the alias you configured in `MNEMOS_MCP_EXTRA_PATHS`. |
| Connector worked, then stopped after a restart | The tunnel unit stopped with the server. Use `PartOf=mnemos-api.service`, not `BindsTo=` (see "Keep the tunnel up when the server restarts"). |
| Server unreachable over VPN | The VPN tunnel is not up, or the server is bound to loopback only. Check `curl http://localhost:5004/healthz` on the server host (the MCP edge; `http://localhost:5002/health` for the REST API). |

---

## OAuth gateway for internet-facing services

There is no dedicated "OAuth gateway" component in MNEMOS beyond the built-in
OAuth/OIDC provider (`mnemos/core/oauth.py`) and the tunnel/reverse-proxy
pattern described above. The supported pattern is:

1. Run MNEMOS with `MNEMOS_MCP_AUTH_ENABLED=true` and `MNEMOS_OAUTH_ISSUER` set.
2. Place a tunnel or reverse proxy in front (ngrok, Cloudflare Tunnel, Tailscale Funnel, or a generic HTTPS-terminating proxy).
3. Point connectors at the public URL; MNEMOS serves the OAuth endpoints behind it.

No separate gateway service is required or provided.
