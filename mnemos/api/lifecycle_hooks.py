"""API-owned lifespan integrations for domain, webhook, and worker packages."""

from __future__ import annotations

import asyncio
import importlib
import logging
import time
from typing import Any

from fastapi import HTTPException

from mnemos.api.dependencies import configure_auth
from mnemos.core import lifecycle
from mnemos.core.extras import EXTERNAL_EXTRA_DISTS, is_extra_installed
from mnemos.core.services import service_enabled

logger = logging.getLogger(__name__)
_registered = False


def _audit_sealer_worker(_pool: Any):
    from mnemos.core.config import audit_chain_key_required, get_settings
    from mnemos.workers.audit_sealer import AuditSealer, audit_chain_enabled, sealer_options

    if not service_enabled(get_settings(), "audit_sealer_worker") or not audit_chain_enabled():
        lifecycle._worker_status["audit_sealer_worker"] = "disabled"
        return None

    backend = lifecycle.get_persistence_backend()
    if backend.audit_chain is None:
        lifecycle._worker_status["audit_sealer_worker"] = "unavailable"
        logger.warning("Audit sealer unavailable: backend has no audit chain repository")
        return None
    try:
        sealer = AuditSealer(backend, **sealer_options())
    except (TypeError, ValueError) as exc:
        lifecycle._worker_status["audit_sealer_worker"] = "unavailable"
        logger.warning("Audit sealer unavailable: %s", exc)
        if audit_chain_key_required():
            raise
        return None

    async def run():
        lifecycle._worker_status["audit_sealer_worker"] = "healthy"
        task = sealer.run()
        try:
            await task
        finally:
            # Cancelled by lifespan shutdown: stop the loop and drain it so
            # no window is left half-applied and the task is awaited to
            # completion before the backend closes.
            sealer.stop()
            await sealer.aclose()
            lifecycle._worker_status["audit_sealer_worker"] = "idle"

    return run()


def _morpheus_queue_worker(_pool: Any):
    if not is_extra_installed("morpheus"):
        return None
    from mnemos.domain.morpheus.jobs import morpheus_job_worker

    from mnemos.persistence.morpheus_queue import queue_served_by

    backend = lifecycle.get_persistence_backend()
    # The lease queue is served by the backend itself (SQLite today); the
    # PostgreSQL advisory-lock queue needs the connection pool. A backend with
    # neither has no queue to drain.
    if not queue_served_by(backend) and getattr(backend, "_pool", None) is None:
        return None
    return morpheus_job_worker(backend)


def _source_intake_worker(_pool: Any):
    from mnemos.workers.intake import intake_enabled, intake_worker_loop

    if not intake_enabled():
        lifecycle._worker_status["source_intake_worker"] = "disabled"
        return None
    backend = lifecycle.get_persistence_backend()
    return intake_worker_loop(backend)


def _pinakes_scheduler_worker(_pool: Any):
    from mnemos.workers.pinakes_scheduler import (
        PinakesScheduler,
        SchedulerConfig,
        pinakes_scheduler_loop,
        scheduler_configured,
    )

    config = SchedulerConfig.from_settings()
    if not scheduler_configured(config) or not PinakesScheduler.allowed():
        lifecycle._worker_status["pinakes_scheduler_worker"] = "disabled"
        return None
    return pinakes_scheduler_loop(lifecycle.get_persistence_backend(), config=config)


def _retention_worker(_pool: Any):
    from mnemos.core.config import retention_enabled
    from mnemos.workers.retention import retention_worker

    if retention_enabled():
        return retention_worker(lifecycle.get_persistence_backend())
    return None


def _federation_journal_compaction_worker(_pool: Any):
    from mnemos.core.config import get_settings
    from mnemos.workers.federation_journal_compaction import (
        federation_journal_compaction_loop,
        journal_compaction_scheduled,
    )

    settings = get_settings()
    if not journal_compaction_scheduled(settings):
        lifecycle._worker_status["federation_journal_compaction_worker"] = "disabled"
        return None
    if not service_enabled(settings, "federation_journal_compaction_worker"):
        lifecycle._worker_status["federation_journal_compaction_worker"] = "disabled"
        return None

    backend = lifecycle.get_persistence_backend()

    def success() -> None:
        lifecycle._worker_status["federation_journal_compaction_worker"] = "healthy"
        lifecycle._worker_status["federation_journal_compaction_worker_last_success"] = time.time()
        lifecycle._worker_status["federation_journal_compaction_worker_last_error"] = None

    def error(exc: Exception) -> None:
        lifecycle._worker_status["federation_journal_compaction_worker"] = "error"
        lifecycle._worker_status["federation_journal_compaction_worker_last_error"] = str(exc)
        lifecycle._worker_status["federation_journal_compaction_worker_last_error_at"] = time.time()

    lifecycle._worker_status["federation_journal_compaction_worker"] = "starting"
    return federation_journal_compaction_loop(
        backend,
        settings=settings,
        on_started=lambda: lifecycle._worker_status.__setitem__("federation_journal_compaction_worker", "starting"),
        on_success=success,
        on_error=error,
    )


async def _reload_provider_manifest(_pool: Any) -> None:
    """Refresh the GRAEAE manifest from model_registry at startup.

    The registry read goes through the persistence ABC
    (``backend.model_registry`` on a backend transaction) and the engine
    consumes those records — this hook never reaches into the pool it is
    handed. ``_pool`` stays in the signature because the lifecycle
    registers and invokes every manifest reloader with it.
    """
    if not is_extra_installed("graeae"):
        return

    try:
        backend = lifecycle.get_persistence_backend()
    except HTTPException:
        # Startup ordering: no backend built yet. The manifest reload is
        # retried on the next boot / explicit admin reload.
        return
    lifecycle_repo = getattr(backend, "admin_lifecycle", None)
    if lifecycle_repo is None:
        return
    from mnemos.api.routes.admin import _graeae_registry_records
    from mnemos.domain.graeae.engine import get_graeae_engine

    records = await _graeae_registry_records(backend)
    await lifecycle_repo.reload_graeae_providers(get_graeae_engine(), records=records)


async def _close_pantheon_http_client() -> None:
    from mnemos.core.config import get_settings

    if not service_enabled(get_settings(), "pantheon"):
        return
    if not is_extra_installed("pantheon"):
        return

    from mnemos.domain.pantheon.gateway import aclose_http_client, aclose_runtime

    await aclose_runtime()
    await aclose_http_client()


async def _close_public_tunnel() -> None:
    """Kill any /admin/tunnels/* child agent before the process exits.

    Otherwise the vendor agent survives MNEMOS and keeps a public URL
    live against a port that no longer answers.
    """
    from mnemos.api.routes.tunnels import shutdown_active_tunnel

    await shutdown_active_tunnel()


async def _export_snapshot_sweep_on_startup(_pool: Any, _settings: Any = None) -> None:
    """Sweep expired export snapshots on startup.

    Retention is enforced without depending on new traffic: expired
    snapshots are cleaned up at process startup so an idle deployment does
    not accumulate documents indefinitely.
    """
    try:
        from mnemos.domain.portability.snapshots import sweep_expired_export_snapshots

        backend = lifecycle.get_persistence_backend()
        removed = await sweep_expired_export_snapshots(backend)
        if removed:
            logger.info("export snapshot sweep on startup removed %d expired snapshot(s)", removed)
    except Exception as exc:
        # Best-effort: do not fail startup if the sweep fails.
        logger.warning("export snapshot sweep on startup failed: %s", exc)


async def _run_distillation_worker(_pool: Any) -> None:
    """Supervise the distillation worker loop with bounded restart backoff."""
    from mnemos.core.config import get_settings

    if not service_enabled(get_settings(), "distillation_worker"):
        logger.info("Distillation worker disabled by profile service manifest")
        lifecycle._worker_status["distillation_worker"] = "disabled"
        return

    try:
        from mnemos.workers.distillation import MemoryDistillationWorker
    except ImportError as e:
        logger.warning(f"Distillation worker not available: {e}")
        lifecycle._worker_status["distillation_worker"] = "unavailable"
        return

    backoff = 1.0
    while True:
        worker = MemoryDistillationWorker(
            _pool,
            on_started=lambda: lifecycle._worker_status.__setitem__("distillation_worker", "healthy"),
            on_heartbeat=lambda: lifecycle._worker_status.__setitem__("last_heartbeat", time.time()),
        )
        try:
            lifecycle._worker_status["distillation_worker"] = "starting"
            await worker.start()
            lifecycle._worker_status["distillation_worker"] = "idle"
            return
        except asyncio.CancelledError:
            logger.info("Distillation worker cancelled (shutdown)")
            lifecycle._worker_status["distillation_worker"] = "idle"
            raise
        except Exception as e:
            lifecycle._worker_status["distillation_worker"] = "error"
            logger.exception(f"Distillation worker crashed: {e} - restarting in {backoff:.0f}s")
        finally:
            try:
                if getattr(worker, "db_pool", None) and getattr(worker, "_owns_pool", True):
                    await worker.db_pool.close()
            except Exception:
                pass
        try:
            await asyncio.sleep(backoff)
        except asyncio.CancelledError:
            lifecycle._worker_status["distillation_worker"] = "idle"
            raise
        backoff = min(backoff * 2, 300.0)


def _webhook_repair_worker(pool: Any):
    from mnemos.webhooks import repair_worker_loop

    return repair_worker_loop(pool)


def _webhook_delivery_worker(pool: Any):
    from mnemos.webhooks import delivery_worker_loop

    return delivery_worker_loop(pool)


def _federation_sync_worker(pool: Any):
    from mnemos.core.config import get_settings

    if not service_enabled(get_settings(), "federation_sync_worker"):
        logger.info("federation sync worker disabled by profile service manifest")
        return None

    from mnemos.domain.federation import federation_worker_loop

    backend = lifecycle._persistence_backend
    if backend is None:
        raise RuntimeError("federation worker requires an initialized persistence backend")
    return federation_worker_loop(backend)


def _federation_local_embed_worker(pool: Any):
    """F-3: embed the pulled federation rows that arrived without a vector.

    A replica stores a pulled row with ``embedding IS NULL`` whenever it
    cannot use the peer's vector.  Vector search excludes NULL-embedding
    rows, so those rows stay invisible to semantic recall until something
    embeds them HERE.  This worker is that something: it drains the
    ``federation_source IS NOT NULL AND no vector`` queue the persistence
    ABC exposes.

    The backend must advertise ``supports_federation_local_embed``; a
    backend that cannot express the queue predicate must not run a worker
    that would report "nothing to do" forever.
    """
    from mnemos.core.config import get_settings

    if not service_enabled(get_settings(), "federation_local_embed_worker"):
        logger.info("federation local-embed worker disabled by profile service manifest")
        return None

    from mnemos.domain.federation.local_embed import federation_local_embed_loop

    backend = lifecycle._persistence_backend
    if backend is None:
        raise RuntimeError("federation local-embed worker requires an initialized persistence backend")
    if not getattr(backend, "supports_federation_local_embed", False):
        logger.warning(
            "federation local-embed worker not started: backend %s does not "
            "implement the federated-missing-embeddings queue",
            type(backend).__name__,
        )
        return None
    return federation_local_embed_loop(backend)


def _deletion_request_worker(_pool: Any):
    from mnemos.core.config import get_settings

    if not service_enabled(get_settings(), "deletion_request_worker"):
        logger.info("deletion request worker disabled by profile service manifest")
        return None

    from mnemos.workers.deletion_request_worker import deletion_request_worker_loop

    backend = lifecycle.get_persistence_backend()

    def success() -> None:
        lifecycle._worker_status["deletion_request_worker"] = "healthy"
        lifecycle._worker_status["deletion_request_worker_last_success"] = time.time()
        lifecycle._worker_status["deletion_request_worker_last_error"] = None

    def error(exc: Exception) -> None:
        lifecycle._worker_status["deletion_request_worker"] = "error"
        lifecycle._worker_status["deletion_request_worker_last_error"] = str(exc)
        lifecycle._worker_status["deletion_request_worker_last_error_at"] = time.time()

    lifecycle._worker_status["deletion_request_worker"] = "starting"
    return deletion_request_worker_loop(
        backend,
        on_started=lambda: lifecycle._worker_status.__setitem__("deletion_request_worker", "starting"),
        on_success=success,
        on_error=error,
    )


def _hard_deletion_request_worker(_pool: Any):
    from mnemos.core.config import get_settings

    if not service_enabled(get_settings(), "deletion_request_worker"):
        logger.info("hard deletion request worker disabled by profile service manifest")
        return None

    from mnemos.workers.deletion_request_worker import deletion_request_worker_loop

    backend = lifecycle.get_persistence_backend()

    def success() -> None:
        lifecycle._worker_status["hard_deletion_request_worker"] = "healthy"
        lifecycle._worker_status["hard_deletion_request_worker_last_success"] = time.time()
        lifecycle._worker_status["hard_deletion_request_worker_last_error"] = None

    def error(exc: Exception) -> None:
        lifecycle._worker_status["hard_deletion_request_worker"] = "error"
        lifecycle._worker_status["hard_deletion_request_worker_last_error"] = str(exc)
        lifecycle._worker_status["hard_deletion_request_worker_last_error_at"] = time.time()

    lifecycle._worker_status["hard_deletion_request_worker"] = "starting"
    return deletion_request_worker_loop(
        backend,
        phase="hard_delete",
        on_started=lambda: lifecycle._worker_status.__setitem__("hard_deletion_request_worker", "starting"),
        on_success=success,
        on_error=error,
    )


def _persephone_archival_worker(_pool: Any):
    from mnemos.core.config import get_settings

    if not service_enabled(get_settings(), "persephone_archival_worker"):
        logger.info("PERSEPHONE archival worker disabled by profile service manifest")
        return None

    from mnemos.workers.persephone_archival_worker import persephone_archival_worker_loop

    def success() -> None:
        lifecycle._worker_status["persephone_archival_worker"] = "healthy"
        lifecycle._worker_status["persephone_archival_worker_last_success"] = time.time()
        lifecycle._worker_status["persephone_archival_worker_last_error"] = None

    def error(exc: Exception) -> None:
        lifecycle._worker_status["persephone_archival_worker"] = "error"
        lifecycle._worker_status["persephone_archival_worker_last_error"] = str(exc)
        lifecycle._worker_status["persephone_archival_worker_last_error_at"] = time.time()

    lifecycle._worker_status["persephone_archival_worker"] = "starting"
    return persephone_archival_worker_loop(
        lifecycle.get_persistence_backend(),
        on_started=lambda: lifecycle._worker_status.__setitem__("persephone_archival_worker", "starting"),
        on_success=success,
        on_error=error,
    )


async def _federation_nats_post_db_hook(pool: Any, settings: Any) -> None:
    """Launch one federation NATS consumer per configured peer.

    Optional and additive: HTTP federation polling remains active for
    backfill and safety regardless of NATS availability.

    Audit Finding 9 (handoff queue #3): warn at boot if peers are
    configured but ``MNEMOS_NODE_NAME`` is unset. Without an
    explicit name the source-node tag falls back to
    ``socket.gethostname()``, which is fine for a single host but
    can collide on identical container hostnames across a federation
    and cause loop-back filtering to mis-fire. Operators with peers
    really want a stable, unique node name.
    """
    if not service_enabled(settings, "federation_nats_consumers"):
        logger.info("federation nats consumers disabled by profile service manifest")
        return
    nats_url = getattr(settings.nats, "url", None)
    if nats_url is not None and not str(nats_url).strip():
        logger.info("federation nats consumers disabled (MNEMOS_NATS_URL unset)")
        return

    from mnemos.federation.nats_consumer import (
        configured_nats_peers,
        consumer_loop,
    )
    from mnemos.workers.federation_memory_nats_consumer import run_configured_consumers

    peers = list(configured_nats_peers(settings))
    if peers and not settings.nats.node_name.strip():
        logger.warning(
            "[NATS] %d federation peer(s) configured but MNEMOS_NODE_NAME is unset; "
            "falling back to hostname for source_node tagging. Set MNEMOS_NODE_NAME "
            "to a stable, deployment-unique value to avoid loop-back filter misses "
            "if peer hostnames collide.",
            len(peers),
        )

    queue_group = (settings.federation.nats_queue_group or "").strip()
    if queue_group:
        logger.info(
            "[NATS] federation queue group enabled: queue_group=%s "
            "(JetStream load-balances messages across replicas in this group)",
            queue_group,
        )

    for peer in peers:
        logger.info("Launching federation nats consumer for peer %s", peer.name)
        lifecycle.schedule_worker(consumer_loop(pool, peer, queue_group=queue_group))

    # Repository-level memory writes publish the v0.3 direct-upsert contract on
    # MNEMOS_FEDERATION, while route writes still emit the legacy MNEMOS_MEMORY
    # nudges above. Do not create a task when no direct-contract peers exist:
    # scheduling the coroutine and relying on its first body check leaks a
    # pending task until the event loop gets another turn during startup.
    if getattr(settings.federation, "nats_peers", ()):
        from mnemos.persistence.postgres import PostgresBackend

        backend = lifecycle.get_persistence_backend()
        if isinstance(backend, PostgresBackend):
            lifecycle.schedule_worker(run_configured_consumers(pool, settings=settings))
        else:
            logger.warning(
                "federation direct-upsert NATS consumers are unsupported on persistence backend %s; "
                "HTTP-backed federation NATS consumers remain enabled",
                type(backend).__name__,
            )


async def _webhook_nats_post_db_hook(pool: Any, settings: Any) -> None:
    """Launch the webhook NATS push trigger.

    Optional and additive: the polling recovery worker remains the
    durable fallback path regardless of NATS availability.
    """
    backend = lifecycle.get_persistence_backend()
    if not getattr(backend, "supports_webhooks", False):
        logger.error(
            "webhook delivery unavailable: persistence backend %s does not "
            "support end-to-end webhook delivery; webhook workers will not start",
            type(backend).__name__,
        )
        return

    if not service_enabled(settings, "webhook_nats_trigger"):
        logger.info("webhook nats trigger disabled by profile service manifest")
        return
    if not (settings.nats.url or "").strip():
        logger.info("webhook nats trigger disabled (MNEMOS_NATS_URL unset)")
        return

    from mnemos.webhooks.nats_trigger import consumer_loop as webhook_nats_trigger_loop

    logger.info("Launching webhook nats trigger consumer")
    lifecycle.schedule_worker(webhook_nats_trigger_loop(pool, settings=settings))


async def _pantheon_routing_audit_post_db_hook(pool: Any, settings: Any) -> None:
    """Launch the optional PANTHEON routing audit NATS consumer."""
    if not service_enabled(settings, "pantheon_routing_audit_consumer"):
        return
    if not is_extra_installed("pantheon"):
        logger.info("PANTHEON routing audit consumer disabled; pantheon add-on is not installed")
        return

    module_path = "mnemos.workers.pantheon_routing_audit_consumer"
    dist_name = EXTERNAL_EXTRA_DISTS["pantheon"]
    try:
        module = importlib.import_module(module_path)
    except ImportError as exc:
        logger.warning(
            "PANTHEON routing audit NATS consumer unavailable; skipping consumer startup "
            "because %s could not be imported: %s. Reinstall or repair %s, or disable "
            "MNEMOS_NATS_AUDIT_CONSUMER_ENABLED.",
            module_path,
            exc,
            dist_name,
        )
        return
    if not hasattr(module, "consumer_loop"):
        logger.warning(
            "PANTHEON routing audit NATS consumer unavailable; skipping consumer startup "
            "because %s does not expose consumer_loop. Reinstall or repair %s, or disable "
            "MNEMOS_NATS_AUDIT_CONSUMER_ENABLED.",
            module_path,
            dist_name,
        )
        return
    consumer_loop = module.consumer_loop

    audit_handle = lifecycle._persistence_backend or pool
    logger.info("Launching PANTHEON routing audit NATS consumer")
    lifecycle.schedule_worker(consumer_loop(audit_handle, settings=settings))


def register_lifespan_hooks() -> None:
    """Register high-level integrations once per process."""
    global _registered
    if _registered:
        return
    from mnemos.mcp.tools._runtime import _close_rest_client
    from mnemos.mcp.tools._security import drain_pending_audit_tasks

    async def _drain_audit_tasks() -> None:
        """Round-3 residual #2 of #146 (#149): drain in-flight MCP
        audit persist tasks before the lifecycle pool closes."""
        drained = await drain_pending_audit_tasks(timeout=5.0)
        if drained:
            import logging as _logging

            _logging.getLogger("mnemos.mcp.audit").info(
                "drained %d pending mcp_audit_log persist task(s) on shutdown",
                drained,
            )

    lifecycle.register_auth_configurer(configure_auth)
    lifecycle.register_provider_manifest_reloader(_reload_provider_manifest)
    lifecycle.register_lifespan_cleanup_hook("mcp rest client", _close_rest_client)
    lifecycle.register_lifespan_cleanup_hook("pantheon http client", _close_pantheon_http_client)
    lifecycle.register_lifespan_cleanup_hook("mcp audit drain", _drain_audit_tasks)
    lifecycle.register_lifespan_cleanup_hook("public tunnel", _close_public_tunnel)
    lifecycle.register_lifespan_worker(
        "distillation_worker",
        _run_distillation_worker,
        honor_worker_enabled=True,
    )
    lifecycle.register_lifespan_worker(
        "deletion_request_worker",
        _deletion_request_worker,
        honor_worker_enabled=True,
    )
    lifecycle.register_lifespan_worker(
        "hard_deletion_request_worker",
        _hard_deletion_request_worker,
        honor_worker_enabled=True,
    )
    lifecycle.register_lifespan_worker("persephone archival worker", _persephone_archival_worker)
    lifecycle.register_lifespan_worker("audit_sealer_worker", _audit_sealer_worker, honor_worker_enabled=True)
    lifecycle.register_lifespan_worker(
        "federation journal compaction worker", _federation_journal_compaction_worker, honor_worker_enabled=True
    )
    lifecycle.register_lifespan_worker("morpheus queued runs", _morpheus_queue_worker)
    lifecycle.register_lifespan_worker("retention_worker", _retention_worker, honor_worker_enabled=True)
    lifecycle.register_lifespan_worker("source intake worker", _source_intake_worker)
    lifecycle.register_lifespan_worker("pinakes scheduler", _pinakes_scheduler_worker)
    lifecycle.register_lifespan_worker("webhook retry repair worker", _webhook_repair_worker)
    lifecycle.register_lifespan_worker("webhook delivery recovery worker", _webhook_delivery_worker)
    lifecycle.register_lifespan_worker("federation sync worker", _federation_sync_worker)
    lifecycle.register_lifespan_worker("federation local-embed worker", _federation_local_embed_worker)
    lifecycle.register_post_db_startup_hook("federation nats consumers", _federation_nats_post_db_hook)
    lifecycle.register_post_db_startup_hook("webhook nats trigger", _webhook_nats_post_db_hook)
    lifecycle.register_post_db_startup_hook(
        "PANTHEON routing audit NATS consumer", _pantheon_routing_audit_post_db_hook
    )
    lifecycle.register_post_db_startup_hook("export snapshot sweep", _export_snapshot_sweep_on_startup)
    _registered = True
