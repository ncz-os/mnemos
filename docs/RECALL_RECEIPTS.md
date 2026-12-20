# Recall receipts

A recall receipt is an optional, signed statement attached to a search
response. It names the memories the server returned for one search, in
the order it returned them, with a SHA-256 of each returned `content`.
It is signed with the instance's audit root key, so anyone holding the
audit public key (`GET /v1/audit/pubkey`) can check it later, offline.

## What a receipt proves

- This server returned exactly these ids, with exactly this content, in
  this order, to this principal, at this time, for a query with this hash.

## What it does not prove

- That the content is true, complete or current.
- That a memory was unchanged before or after the search. Use the audit
  chain (`GET /v1/audit/proof`) for the history of one memory.
- That no other memory matched. A receipt covers what was returned.

Receipts are stateless: the server stores nothing about them. They work
the same way on every storage engine, because they are computed over the
result set, not in the database.

## Asking for one

Receipts are off by default. Set `receipt` on the search request:

```bash
curl -s -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"query": "release plan", "limit": 5, "receipt": true}' \
  http://mnemos:5002/v1/memories/search > response.json
```

The MCP `search_memories` tool takes the same `receipt` flag.

A receipt needs the audit chain (`MNEMOS_AUDIT_CHAIN`) and its root key
(`MNEMOS_AUDIT_ROOT_PRIVKEY`). When either is missing, a search that
asked for a receipt is refused with 503 before any row is read; it is
never answered without the receipt it asked for. Searches that do not
ask are unaffected.

## Shape

```json
{
  "payload": {
    "type": "mnemos.recall_receipt",
    "version": 2,
    "receipt_id": "5f0c…",
    "issued_at": "2026-12-12T10:30:00.123456+00:00",
    "principal": "alice",
    "query_sha256": "…",
    "request_sha256": "…",
    "request_salt": "…",
    "count": 2,
    "results": [
      {"rank": 1, "id": "mem_…", "content_sha256": "…"},
      {"rank": 2, "id": "mem_…", "content_sha256": "…"}
    ],
    "signer_public_key": "…hex…"
  },
  "signature": "…base64…",
  "algorithm": "Ed25519",
  "public_key": "…base64…"
}
```

- `content_sha256` is the SHA-256 of the UTF-8 bytes of the `content`
  field exactly as that response item carries it (after any framing the
  search applies to returned content). A missing content hashes as the
  empty string.
- `query_sha256` is the SHA-256 of the query text. The query itself is
  not in the receipt, so a receipt can be shown to a third party without
  disclosing it.
- `request_sha256` binds the rest of the search request the receipt
  answers: a SHA-256 over the per-receipt `request_salt` plus the
  normalized request (namespace scope, category filter, tag filter
  sorted so order does not matter, result limit, retrieval mode
  `"vector"` for a semantic search and `"lexical"` otherwise). A receipt
  for one request does not verify as the answer to another: changing the
  namespace, category, tags, limit or mode changes the hash. The salt is
  fresh per receipt, so the hash cannot be used as a dictionary probe of
  the request, and two receipts for the same request carry different
  hashes.
- `principal` is the authenticated user id the search ran as.

## Signed bytes

```
b"mnemos.recall_receipt.v2\n" + canonical_json(payload)
```

`canonical_json` is the audit chain's canonical form: keys sorted,
separators `,` and `:` with no spaces, UTF-8, non-ASCII not escaped
(Python: `json.dumps(payload, sort_keys=True, separators=(",", ":"),
ensure_ascii=False).encode("utf-8")`). The fixed prefix keeps a receipt
signature from being valid as anything else the root key signs.

## Verifying

Three equivalent ways:

```bash
# CLI: a saved search response (or a bare receipt). Exit 1 when not valid.
mnemos audit verify-receipt response.json

# REST
curl -s -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d "{\"receipt\": $(jq .receipt response.json), \"results\": $(jq .memories response.json), \"request\": {\"namespace\": \"default\", \"limit\": 5, \"mode\": \"lexical\"}}" \
  http://mnemos:5002/v1/audit/receipt/verify
```

```python
# Offline, with only the public key
from mnemos.audit.receipts import verify_recall_receipt

outcome = verify_recall_receipt(response["receipt"], public_key=root_public_key,
                                results=response["memories"],
                                request={"namespace": "default", "limit": 5, "mode": "lexical"})
assert outcome.valid, outcome.reasons
```

`results` is optional. Without it only the receipt itself is checked;
with it the receipt must name exactly those ids and content hashes in
that order. `request` is optional too: without it the request binding
is not checked; with it (a mapping with `namespace`, `category`,
`tags`, `limit`, `mode`) the normalized request must hash to the
receipt's `request_sha256`. A search response that carries a receipt
also carries the normalized `request` object the receipt binds, so the
CLI forwards those exact values when the saved response carries one.
The key a receipt carries is only compared with the trusted
key, never trusted on its own.

The verifier never raises. A refusal carries one or more reason codes:

| Reason | Meaning |
|---|---|
| `receipt_malformed` | Not an object with `payload` and `signature` |
| `payload_malformed` | Payload fields missing, extra or of the wrong type |
| `type_unsupported` / `version_unsupported` / `algorithm_unsupported` | Not a version 2 Ed25519 recall receipt |
| `signature_malformed` | Signature is not 64 base64-encoded bytes |
| `public_key_malformed` | The trusted key given to the verifier is not 32 bytes |
| `public_key_mismatch` | The receipt names a different signer than the trusted key |
| `signature_invalid` | The signature does not verify over the payload |
| `count_mismatch` | `count` disagrees with the number of results listed |
| `results_malformed` | The supplied result set could not be read |
| `results_mismatch` | The supplied result set differs from the one the receipt names |
| `request_malformed` | The supplied request could not be read |
| `request_mismatch` | The supplied request differs from the one the receipt answers |

## Limits

- A receipt names at most 1000 results.
- Version 2 is the only accepted receipt version: receipts issued
  before the request binding (version 1) do not verify and must be
  re-issued by running the search again.
- Rotating the audit root key changes the key new receipts verify
  against; keep the old public key to check older receipts.
