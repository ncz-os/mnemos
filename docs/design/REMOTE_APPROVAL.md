# Remote approval — pairing-code consent for MCP OAuth

**Status: proposed.** Design proposal only. No implementation is included.

## Problem

The MCP OAuth consent page asks the browser user to type the single admin
passphrase (`MNEMOS_OAUTH_ADMIN_PASSPHRASE`). That one system-wide credential
is easy to misuse: an operator can paste the static bearer token or an access
token by mistake, and the passphrase has to be typed into a browser on a
machine that may not be the host.

## Proposal

Replace the passphrase field with a short one-time pairing code:

1. The OAuth authorization request opens the consent page. Instead of a
   passphrase field, the page shows a short one-time code (for example six
   characters from an unambiguous alphabet) and a "pending approval" notice.
2. The operator runs `mnemos remote approve <code>` on the host. The command
   looks up the pending request, confirms it is waiting, and approves it.
3. The browser page polls, sees the approval, and continues the redirect to
   the client as today.

The passphrase stays the default. Remote approval is an opt-in alternative
for an operator who prefers to approve on the host.

## Threat model

- **An attacker who sees the code** cannot approve it: approval happens only
  on the host, through the local CLI. Seeing the code alone grants nothing.
- **An attacker with host shell access** already controls the server; approval
  does not widen that boundary.
- **A remote attacker who guesses a code** must do so before the code
  expires and within the attempt limit (below). The pending request carries
  no credential until approval.
- **The passphrase** is not entered into the browser at all in this mode, so
  browser history, screen capture, and shoulder-surfing no longer expose it.
- The code is shown only to the browser session that started the
  authorization request; it is not logged.

## Code lifetime and attempt limits

- A code is valid for a short window (proposal: 5 minutes) and is single use.
- A pending request may be approved once; approving it cancels it.
- Each code allows at most 3 `approve` attempts before it is discarded, and
  the existing global authorization rate limit still applies.
- An expired or exhausted code is never silently renewed; the client restarts
  the authorization request.

## Audit

- Each approval writes an audit record: timestamp, client id, redirect URI,
  and the outcome (approved, expired, exhausted, denied). The code itself is
  not recorded.
- Each denial is recorded the same way.

## Why the passphrase stays the default

- It works with no extra host step: any operator with the passphrase in their
  password manager can approve from any browser.
- The pairing code needs a shell on the host at the moment of consent, which
  is a different setup from the one the current guides describe.
- Remote approval adds a new local command surface and a pending-request store
  that has to survive restarts; the passphrase needs neither.
