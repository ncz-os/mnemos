# mnemos core vs add-on boundary — RATIFIED

**Status:** Decision ratified by operator 2026-06-15. GRAEAE consult
`c1f5cda104864e568d216390200395be` (mode=all, winning muse gemini, consensus 1.0;
groq/claude/perplexity/xai/gemini concurred).

> **Superseded in part on 2026-09-18.** The operator directed that CHARON's
> portability, migration, ingest, adapters, and STYX backup capabilities return
> to `mnemos-core` because they are foundational. The standalone Charon repo is
> archived; Docling alone remains optional. The rest of this document is kept
> as the historical rationale for the remaining split distributions.

> **SHIPPED in v6.0.0 (2026-06-17).** The extraction described below is complete.
> `mnemos-core` is carved, and PANTHEON, KNEMON, GRAEAE, CHARON, and the HIVE
> (now **STIPHOS**) are live as separate `ncz-os` repos — each a `mnemos.*` PEP 420
> namespace distribution depending only on `mnemos-core`:
> `ncz-os/{graeae,knemon,pantheon,charon,mnemos-stiphos}` (gitlab + github;
> codeberg mirror). Turnkey images are published to `ghcr.io/ncz-os`
> (`mnemos-core`, `mnemos`, `mnemos-enterprise`, `mnemos-stiphos`).
> Phases 2 and 3 below are therefore **done**; the document is retained as the
> ratified design/decision record. One cleanup remains open — the
> `lifecycle.py::_close_graeae_engine_if_loaded()` lazy-import, which is guarded
> and inert rather than broken (see [Phase-1 status](#phase-1-status-this-track)).
> See [INSTALL.md](INSTALL.md), [LAYERED_INSTALL.md](LAYERED_INSTALL.md),
> and [../AGENTS.md](../AGENTS.md) for the current install/topology surface.

## Decision

`mnemos` is a **memory system**. PANTHEON, KNEMON, GRAEAE, and HIVE are **separable
platform services**, not core memory primitives. They will be **extracted to the
`ncz-os` org** (the existing org `mnemos` already lives under on gitlab + github +
codeberg) as sibling packages depending on a carved-out **`mnemos-core`**.

### Core (stays = `mnemos-core`)
Persistence (sqlite/postgres/oracle/db2/mysql), federation, search, embeddings,
recall/decay, MCP memory tools, audit chain, secret-vault, namespace enforcement,
and the shared primitives those need (config, lifecycle, **resilience, rate-limit,
NATS transport, cache**). Memory-serving extras stay too (morpheus/persephone/
kronos/knossos/hot).

### Add-on products (extract → `ncz-os`)
- **PANTHEON** — multi-provider LLM dispatch gateway → `ncz-os` networking/gateway.
- **KNEMON** — budget/cost plane (serves pantheon) → `ncz-os` resource-mgr; the hive
  control-plane *calls* it for routing.
- **GRAEAE** — agent coordination (muse-consult panel) → `ncz-os`.
- **HIVE** — job bus + dispatch + control-plane + native executor + worker → `ncz-os`.

Code signal at decision time: `EXTRA_PROBES` already gated `pantheon`; `knemon`,
`graeae`, `hive` were loose in-tree (not gated) — an inconsistency this corrects.

## The ABC-first persistence rule (governing — see AGENTS.md)

This document is about the core/add-on **split**; the complementary governing
rule for **how storage work is done** lives in [AGENTS.md](../AGENTS.md)
("Governing rule — ABC-first persistence") and
[FEATURES_TO_BE_DONE.md §0b](FEATURES_TO_BE_DONE.md): every new or repaired
storage capability is delivered as **ABC method → implementation on all six
backends → facade exposure → route calls the ABC**. Raw `_lc._pool` access
outside `mnemos/persistence/` is the defect, not the shortcut. CI enforces
it as a ratchet: the `lint:abc-first` job runs
`scripts/check_abc_first_guard.py` against the committed per-file baseline
`tests/abc_first_baseline.json` (fails on a count going up or a new file;
never on a reduced count).

## Sequencing (strangler-fig — reversible first)

1. **Phase 1 — in-tree decouple (reversible, do first):**
   - `mnemos` must NEVER import pantheon/knemon/graeae/hive. Invert dependencies:
     inject `Embedder` / `BudgetTracker` (and any LLM-call provider) at runtime.
   - Add `knemon`, `graeae`, `hive` to `EXTRA_PROBES`; move them behind the same
     optional-extra boundary as pantheon.
2. **Phase 2 — carve `mnemos-core`:** strip to pure storage/vector/index/retrieval +
   the shared primitive surface; the add-ons depend only on its public API.
3. **Phase 3 — extract to `ncz-os`:** new sibling packages depending on `mnemos-core`;
   move PANTHEON/KNEMON/GRAEAE/HIVE out of the mnemos tree.

Operator ratifies before code physically moves; Phase 1 stays in-tree and reversible.
**codeberg is rebuilt after the gitlab+github reorg**, not during.

## Division of labor (two concurrent Claudes, coordinated on hive bus `coord.hive-build`)

- **This track (mnemos/pantheon):** `mnemos-core` import boundary, `EXTRA_PROBES`
  gating for knemon/graeae, dependency-inversion (inject Embedder/BudgetTracker),
  pantheon/knemon/graeae library decouple.
- **Hive-build-redesign track:** the HIVE build fabric — bus + control-plane + native
  executor (replaces `zc_oneshot`/WS-direct) + worker — extracted to `ncz-os` on
  `mnemos-core`. Holds all worker/zc_oneshot/build-hook changes until cutover drains.

Joint open item: agree the exact `mnemos-core` public API surface that
hive/graeae/knemon/pantheon all depend on before the dependency-inversion lands.

## `mnemos-core` public surface (proposed, derived from actual add-on imports)

The de-facto surface the add-ons import today (audit of `mnemos/domain/{pantheon,knemon,graeae}`):

| Module | Used for |
|---|---|
| `mnemos.core.config` (`get_settings`, `GRAEAE_CONFIG`) | settings/config access |
| `mnemos.core.extras` (`is_extra_installed`, `require_extra`, `missing_extra_detail`) | optional-extra gating |
| `mnemos.core.numeric` (`safe_float`) | numeric helpers |
| `mnemos.core.lifecycle` (cache helpers, `_lc`) | shared cache / lifecycle |
| `mnemos.core.provider_registry` (`GRAEAE_REGISTRY_MAP`) | provider/model registry |
| `mnemos.core.plan_windows` (`compute_plan_window_id`) | plan-window math |
| `mnemos.core.resilience` (`CircuitBreakerPool`, NATS breaker) | resilience primitives |
| `mnemos.core.rate_limit` (`limiter`) | HTTP rate limiting |
| `mnemos.persistence.base` (backend `Protocol`, `UsageLedgerRecord`) | persistence interface |

These define `mnemos-core`. Rules for the extracted packages:
- Add-ons import **only** from this surface (no reach into private core internals).
- **Core never imports add-ons** (verified clean today). Phase-1 ✅.
- **Phase-1 step-2 (dependency-inversion):** the few places core *would* need an add-on
  (embedding generation, budget tracking) take an injected `Embedder` / `BudgetTracker`
  Protocol at runtime instead — defined in `mnemos-core`, implemented by morpheus/KNEMON.
- HIVE build-fabric (bus/executor/worker/control-plane) depends on the same surface; its
  extra registers like the others (`hive` for control-plane; optional separate `build`
  for executor/worker — TBD with the hive-build track).

### Phase-1 status (this track)
- ✅ `EXTRA_PROBES` registers `knemon`/`graeae`/`hive` (`5a8ce3f`).
- ✅ Import boundary verified clean (core hard-imports zero add-ons).
- ✅ KNEMON routes gated via `extra_guards.require_extra` → 503-when-disabled (`3a2a879`, codex-approved).
- ✅ Step-2 audit done. The dependency-inversion is **almost entirely moot**: core has
  **one-way** dependence already (add-ons import core, not vice versa). Embedding is
  `mnemos.runtime.embedder` (core-adjacent, in-process — not an extracted add-on), so no
  `Embedder` injection needed. Budget (KNEMON) is never imported by core. **Sole remaining
  coupling:** `mnemos/core/lifecycle.py::_close_graeae_engine_if_loaded()` names
  `mnemos.domain.graeae.engine.get_graeae_engine` to close the engine at shutdown.
- ⚠️ **Hook inversion: still outstanding, but no longer a breakage risk.** GRAEAE has
  physically left the tree, and the coupling survived the move because the lazy import is
  guarded: `_close_graeae_engine_if_loaded()` wraps the import in `try/except ImportError`
  and returns early when the add-on is absent, and the shutdown call site additionally logs
  and swallows any exception from it. A `mnemos-core`-only install therefore shuts down
  cleanly; the coupling is **inert**, not broken. What has not happened is the inversion
  itself — core still hardcodes a `mnemos.domain.graeae` module path.
  - Fix (still open): invert via the existing `_lifespan_cleanup_hooks` — GRAEAE registers
    its own engine-close hook and core stops naming graeae at all. It is delicate because
    the hook must still cover the "API-hook-registration-skipped" shutdown path, which is
    exactly why the guarded lazy import was left in place.

Net: **Phase-1, Phase-2 and Phase-3 are complete** — `mnemos-core` is carved and the add-ons
ship as separate `ncz-os` distributions. The one open item is the cleanup-hook inversion
above, which is a tidiness fix rather than a functional gap.

## Public add-on API

- `mnemos.domain.providers` exposes provider registry lookup through
  `load_provider_registry`, `get_provider_config`, and `get_key`.
- `mnemos.llm.Task` and `mnemos.llm.call` route add-on requests through
  PANTHEON and GRAEAE. Usage ledger outcomes are `ok` for provider success,
  `timeout` for a routing timeout, and `err` for other routing failures.
- `mnemos.api.extra_guards.require_extra` returns a FastAPI dependency for
  add-on routers. An absent extra produces HTTP 503 with installation details.

## Add-on public API

- `mnemos/domain/providers.py` is the shared provider-key API: the single
  neutral home for LLM provider API-key and non-secret provider-metadata
  resolution (`load_provider_registry`, `get_provider_config`, `get_key`).
  GRAEAE consensus, PANTHEON routing, and every other add-on depend on it.
- `mnemos/llm.py` is the ledger-recording call wrapper: `Task` and `call`
  route an add-on request through PANTHEON and GRAEAE and always record
  usage in the usage ledger.
- `mnemos/api/extra_guards.py` is the add-on gating seam: `require_extra`
  returns the FastAPI dependency that turns an absent extra into HTTP 503
  with installation details.

These three modules are consumed by the add-on packages (GRAEAE, KNEMON,
PANTHEON, STIPHOS). They must not be removed, and their public signatures must
not change, without grepping the add-on packages for callers and adding a
CHANGELOG entry. The contract tests pinning them are
`tests/test_mnemos_llm_contract.py` and `tests/test_extra_guards_contract.py`.
