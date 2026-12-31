"""Typed MNEMOS runtime settings.

Environment reads are centralized here. Runtime code should import
``get_settings()`` and use typed fields instead of calling ``os.getenv`` or
``os.environ`` directly.

Allowed exceptions to the ban are:
  * ``mnemos/installer/*``: the install wizard runs before package config exists.
  * ``tests/*``: test-specific process environment setup is intentional.
"""

from __future__ import annotations

import functools
import hashlib
import logging
import os
import re
import socket
import sys
import tomllib
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path
from typing import Any

from pydantic import AliasChoices, BaseModel, Field, PrivateAttr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from mnemos.core.extras import install_hint, is_extra_installed
from mnemos.core.services import ServiceResolution, parse_component_selection, resolve_profile_services

logger = logging.getLogger(__name__)


PROFILE_DEFAULTS: dict[str, dict[str, Any]] = {
    "server": {
        "backend": "postgres",
        "rate_limit_storage": "memory://",
        "workers": 1,
        "graeae_mode_default": "auto",
        "log_level": "INFO",
        "compression_workers": 4,
        "auth_enabled": True,
    },
    "edge": {
        "backend": "sqlite",
        "rate_limit_storage": "memory://",
        "workers": 1,
        "graeae_mode_default": "single",
        "log_level": "INFO",
        "compression_workers": 1,
        "auth_enabled": False,
    },
    "dev": {
        "backend": "sqlite",
        "rate_limit_storage": "memory://",
        "workers": 1,
        "graeae_mode_default": "auto",
        "log_level": "DEBUG",
        "compression_workers": 1,
        "loose_timeouts": True,
        "auth_enabled": False,
    },
}

PROFILE_ALIASES = {
    "personal": "edge",
}

_PROFILE_DEFAULT_TARGETS = {
    "backend": ("database", "backend"),
    "rate_limit_storage": ("rate_limit", "storage_uri"),
    "workers": ("server", "workers"),
    "graeae_mode_default": ("graeae", "mode_default"),
    "log_level": ("logging", "level"),
    "compression_workers": ("compression", "workers"),
    "loose_timeouts": ("runtime", "loose_timeouts"),
    "auth_enabled": ("auth", "enabled"),
}


def _config_model_config(*, env_prefix: str = "", extra: str = "ignore") -> SettingsConfigDict:
    return SettingsConfigDict(
        env_prefix=env_prefix,
        extra=extra,
        populate_by_name=True,
    )


#: The width the fleet standard embedding model (bge-m3) produces.
FLEET_EMBEDDING_DIM = 1024

#: The fallback width for an embedding model whose width is not known.
#: Only reached when the configured model is not one this build knows,
#: in which case there is nothing better to go on — and the F-6 startup
#: contract is what turns "we guessed" into "we checked".
_FALLBACK_EMBEDDING_DIM = 768


def _default_embedding_dim() -> int:
    """The default embedding width: the ENVIRONMENT's, else the MODEL's.

    F-6. The default used to be a hard-coded 768 while the default HTTP
    embedding model (``bge-m3``) produces 1024 dimensions — the exact pair
    that produced a field incident, where every write failed the
    dimension guard and every search silently fell back to FTS.

    The default therefore follows the model: a deployment that names a
    different model gets that model's width for free, and a deployment
    that names none gets the fleet standard (bge-m3, 1024-D) rather than
    a number that contradicts it.

    The ENVIRONMENT is consulted FIRST, and it is consulted HERE rather
    than only through pydantic's env source. The reason is the shape of
    the settings build: ``_build_settings`` constructs every section
    EXPLICITLY (``_DatabaseSettings(**db_section)``) and hands the result
    to ``Settings``. A nested model that is passed in by value is
    validated as plain data — pydantic-settings does NOT run the nested
    model's own env source for it — so the section's ``validation_alias``
    never reaches ``MNEMOS_EMBEDDING_DIM``. With a literal default that
    was invisible (the constant happened to be the value the operator
    wanted); with a MODEL-derived default it became a real bug: the
    operator's ``MNEMOS_EMBEDDING_DIM=768`` was silently ignored and the
    column was sized for bge-m3's 1024 instead.

    Reading the env here makes the resolution order explicit and
    independent of how the section was constructed:
    ``MNEMOS_EMBEDDING_DIM`` -> ``PG_EMBEDDING_DIM`` -> the width of the
    model that produces the vectors (:func:`embed_producer_model_env`) ->
    the width of the HTTP model -> the fleet standard.

    The HTTP model's name says nothing about a deployment that embeds with
    a local model, so it only decides when no local producer is found.
    """
    # An unparseable value is an operator error the F-6 startup contract
    # reports with an actionable message; here it falls through to the
    # model's width rather than raising at import.
    stated = _stated_embedding_dim()
    if stated is not None:
        return stated

    from mnemos.core.embedding_identity import known_width
    from mnemos.core.embedding_presets import preset_named

    if preset := preset_named(embed_model_choice_env()):
        return preset.width
    pin, producer = embed_space_model_env(), embed_producer_model_env()
    if pin or producer:
        return known_width(pin) or known_width(producer) or FLEET_EMBEDDING_DIM
    # No backend can run here, so nothing else names a model.
    return known_width(embed_http_model_env()) or FLEET_EMBEDDING_DIM


def _stated_embedding_dim() -> int | None:
    """The width the configuration states, else the width of the store in use."""
    for alias in _EMBEDDING_DIM_ENV:
        raw = runtime_env_value_stripped(alias)
        if raw:
            try:
                return int(raw)
            except ValueError:
                return _store_embedding_dim
    stated = _toml_section(_loaded_toml, "database").get("embedding_dim")
    if isinstance(stated, int) and not isinstance(stated, bool) and stated > 0:
        return stated
    return _store_embedding_dim


_EMBEDDING_DIM_ENV = ("MNEMOS_EMBEDDING_DIM", "PG_EMBEDDING_DIM")

#: The width and the vector space of the vectors the opened store already
#: holds (``lifecycle.settle_embedding_store``). They keep an existing store on
#: its width and model when the defaults change.
_store_embedding_dim: int | None = None
_store_embedding_space: str | None = None

#: The vector width of the database this process opened, new stores included.
_database_width: int | None = None


def note_database_width(width: int | None) -> None:
    """Remember the width of the opened database; every vector written to it has it."""
    global _database_width
    _database_width = int(width) if width else None


def database_width() -> int | None:
    """The width of the opened database, or ``None`` when none has been opened."""
    return _database_width


def set_store_embedding_dim(width: int | None, space: str | None = None) -> None:
    """Follow a store's own vector width and space; the settings are rebuilt on their next use."""
    global _store_embedding_dim, _store_embedding_space, _database_width
    _store_embedding_dim = width
    _store_embedding_space = space
    _database_width = None


def store_embedding_space() -> str | None:
    """The space the opened store's vectors are recorded in, or ``None`` when it has none yet."""
    return _store_embedding_space


class _DatabaseSettings(BaseSettings):
    model_config = _config_model_config(env_prefix="PG_")

    backend: str = Field(
        "auto",
        validation_alias=AliasChoices("MNEMOS_PERSISTENCE_BACKEND", "PERSISTENCE_BACKEND", "PG_BACKEND"),
    )
    dsn: str = Field(
        "",
        validation_alias=AliasChoices("MNEMOS_DATABASE_DSN", "DATABASE_DSN", "PG_DSN"),
    )
    url: str = Field(
        "",
        validation_alias=AliasChoices("MNEMOS_DATABASE_URL", "DATABASE_URL", "PG_URL"),
    )
    sqlite_path: Path = Field(
        default_factory=lambda: Path.home() / ".mnemos" / "mnemos.db",
        validation_alias=AliasChoices("MNEMOS_SQLITE_PATH", "SQLITE_DB_PATH", "PG_SQLITE_PATH"),
    )
    host: str = "localhost"
    port: int = 5432
    database: str = "mnemos"
    user: str = "mnemos_user"
    password: str = ""
    pool_min_size: int = Field(5, validation_alias="PG_POOL_MIN")
    pool_max_size: int = Field(20, validation_alias="PG_POOL_MAX")
    # Native-db2-port PR #11: runtime dialect selector.
    # "compat" = use Db2Backend (cursor-layer Oracle→Db2 translation, default)
    # "native" = use Db2BackendNative (pass-through, requires all repos emit
    #            Db2-native SQL with ? positional binds)
    db2_dialect: str = Field(
        "compat",
        validation_alias=AliasChoices("MNEMOS_DB2_DIALECT", "PG_DB2_DIALECT"),
    )
    embedding_dim: int = Field(
        default_factory=_default_embedding_dim,
        validation_alias=AliasChoices("MNEMOS_EMBEDDING_DIM", "PG_EMBEDDING_DIM"),
        description=(
            "Vector dimension for the embedding column / sqlite-vec virtual table. "
            "The default FOLLOWS the embedding model: the fleet standard "
            "(bge-m3) is 1024-dimensional, and shipping a 768-wide default "
            "against it is the pair that produced a field incident "
            "(24,986 NULL embeddings in a vector(768) column). Override to "
            "match a different embedding model: e.g. 768 for nomic-embed-text "
            "or bge-base-en-v1.5, 512 for bge-small-zh-v1.5 (used on the Cix "
            "Sky1 NPU substrate), 1536 for text-embedding-3-small at full dim, "
            "3072 for text-embedding-3-large. SQLite valid range is [1, 8192] "
            "per sqlite-vec SQLITE_VEC_VEC0_MAX_DIMENSIONS. Postgres backends "
            "are sized at schema-init time; switching dim on a populated DB "
            "requires a re-embed."
        ),
    )

    @field_validator("sqlite_path", mode="before")
    @classmethod
    def _expand_sqlite_path(cls, raw: Any) -> Path:
        return Path(raw).expanduser()

    @field_validator("embedding_dim", mode="after")
    @classmethod
    def _embedding_dim_follows_the_environment(cls, value: int) -> int:
        """The ENVIRONMENT wins over the default, whatever built the section.

        F-6. The width the fleet records is the width the operator asked
        for, and the operator states it in the environment
        (``MNEMOS_EMBEDDING_DIM``, or the legacy ``PG_EMBEDDING_DIM``).
        A nested settings section is validated as plain data when the
        parent hands it over by value (``_build_settings`` does exactly
        that for every section), so pydantic-settings never runs this
        section's own env source for it and the field's
        ``validation_alias`` never reaches the environment. The default
        therefore has to resolve the environment ITSELF, at validation
        time, or an operator's explicit width is silently replaced by the
        model's width -- the operator sizes a 768-wide column, the
        process believes 1024, and every write fails the dimension guard.

        The environment is consulted on every validation, so the value is
        correct no matter WHEN the section was built (import time, a
        cached singleton, or a fresh construction).
        """
        # An unparseable value is an operator error the F-6 startup contract
        # reports with an actionable message. Here it is ignored rather than
        # raised, so a typo cannot make the whole settings object unbuildable.
        stated = _stated_embedding_dim()
        return value if stated is None else stated

    @property
    def oracle_dsn(self) -> str:
        return oracle_dsn_env()

    @property
    def db2_dsn(self) -> str:
        return db2_dsn_env()

    @property
    def required_capabilities(self) -> str:
        return required_capabilities_env()

    @property
    def vector_dim_max(self) -> int:
        return vector_dim_max_env()

    @property
    def db2_vector_index(self) -> str:
        raw = db2_vector_index_override()
        return raw if raw is not None else "approx"

    @property
    def oracle_pdb(self) -> str:
        return oracle_pdb_env()

    @property
    def oracle_thick(self) -> str:
        return runtime_env_value_stripped("MNEMOS_ORACLE_THICK")

    @property
    def oracle_drcp(self) -> str:
        return runtime_env_value_stripped("MNEMOS_ORACLE_DRCP")

    @property
    def oracle_pool_min(self) -> int:
        return runtime_env_int("MNEMOS_ORACLE_POOL_MIN", 2)

    @property
    def oracle_pool_max(self) -> int:
        return runtime_env_int("MNEMOS_ORACLE_POOL_MAX", 10)

    @property
    def oracle_pool_increment(self) -> int:
        return runtime_env_int("MNEMOS_ORACLE_POOL_INCREMENT", 1)

    @property
    def oracle_stmt_cache_size(self) -> int:
        return runtime_env_int("MNEMOS_ORACLE_STMT_CACHE_SIZE", 20)

    @property
    def oracle_pool_acquire_timeout(self) -> float:
        return runtime_env_float("MNEMOS_ORACLE_POOL_ACQUIRE_TIMEOUT", 60.0)

    @property
    def mysql_pool_min(self) -> int:
        return runtime_env_int("MNEMOS_MYSQL_POOL_MIN", 2)

    @property
    def mysql_pool_max(self) -> int:
        return runtime_env_int("MNEMOS_MYSQL_POOL_MAX", 10)

    @property
    def mysql_connect_timeout(self) -> float:
        return runtime_env_float("MNEMOS_MYSQL_CONNECT_TIMEOUT", 10.0)


class _GraeaeSettings(BaseSettings):
    model_config = _config_model_config(extra="allow")

    providers: dict[str, Any] = Field(default_factory=dict)
    mode_default: str = Field("auto", validation_alias="GRAEAE_MODE_DEFAULT")
    nats_fanout: bool = Field(False, validation_alias="MNEMOS_GRAEAE_NATS_FANOUT")
    providers_enabled: str = Field("together,groq,openai,anthropic", validation_alias="GRAEAE_PROVIDERS")
    consensus_mode: bool = Field(True, validation_alias="GRAEAE_CONSENSUS_MODE")
    consensus_quorum_size: int = Field(3, validation_alias="GRAEAE_CONSENSUS_QUORUM_SIZE")
    cache_enabled: bool = Field(True, validation_alias="GRAEAE_CACHE_ENABLED")
    cache_ttl_seconds: int = Field(3600, validation_alias="GRAEAE_CACHE_TTL_SECONDS")
    elo_registry: Path = Field(
        Path("/var/lib/mnemos/graeae_elo_weights.json"),
        validation_alias="GRAEAE_ELO_REGISTRY",
    )


class _ServerSettings(BaseSettings):
    model_config = _config_model_config()

    bind: str = Field("127.0.0.1", validation_alias=AliasChoices("MNEMOS_BIND", "MNEMOS_HOST"))
    port: int = Field(5002, validation_alias="MNEMOS_PORT")
    workers: int = Field(1, validation_alias="MNEMOS_WORKERS")
    base: str = Field("http://localhost:5002", validation_alias="MNEMOS_BASE")
    base_configured: bool = False
    api_key: str = Field("", validation_alias="MNEMOS_API_KEY")
    # Round-3 residual #1 of #146: bridge-only credential for the
    # MCP audit ingestion endpoint. Bridges include
    # `X-Mnemos-Audit-Token: <value>` on POST /v1/internal/mcp_audit.
    # The route accepts ONLY this token (rejects normal API/session
    # bearer tokens) so any token holder can't append forged audit
    # rows. When unset, the endpoint operates in legacy mode (any
    # authenticated caller) and emits a warning at startup.
    internal_audit_token: str = Field("", validation_alias="MNEMOS_INTERNAL_AUDIT_TOKEN")
    profile: str = Field("personal", validation_alias="MNEMOS_PROFILE")
    max_body_bytes: int = Field(5 * 1024 * 1024, validation_alias="MAX_BODY_BYTES")
    cors_origins: str = Field(
        "http://localhost,http://127.0.0.1,http://127.0.0.1:5002,http://localhost:5002",
        validation_alias="CORS_ORIGINS",
    )
    session_secret: str = Field("", validation_alias="MNEMOS_SESSION_SECRET")
    session_https_only: bool = Field(False, validation_alias="MNEMOS_SESSION_HTTPS_ONLY")
    redis_url: str = Field(
        "redis://localhost:6379",
        validation_alias=AliasChoices("MNEMOS_REDIS_URL", "REDIS_URL"),
    )


class _ProfileServiceSettings(BaseSettings):
    model_config = _config_model_config()

    managed: bool = Field(False, validation_alias="MNEMOS_PROFILE_SERVICES_ENABLED")
    selected_components: str = Field("", validation_alias="MNEMOS_SELECTED_COMPONENTS")
    resolution: ServiceResolution = Field(
        default_factory=lambda: resolve_profile_services(
            profile=None,
            managed=False,
            selected_components=(),
            env=os.environ,
        )
    )


class _WebhookSettings(BaseSettings):
    model_config = _config_model_config()

    dns_timeout: float = Field(10.0, validation_alias="WEBHOOK_DNS_TIMEOUT")
    http_timeout: float = Field(10.0, validation_alias="WEBHOOK_HTTP_TIMEOUT")
    lease_seconds: int | None = Field(None, validation_alias="WEBHOOK_LEASE_SECONDS")
    shutdown_drain_seconds: float | None = Field(None, validation_alias="WEBHOOK_SHUTDOWN_DRAIN_SECONDS")
    finalize_buffer_seconds: float = Field(5.0, validation_alias="WEBHOOK_FINALIZE_BUFFER_SECONDS")
    response_body_max_bytes: int = Field(2048, validation_alias="WEBHOOK_RESPONSE_BODY_MAX_BYTES")
    post_header_cleanup_timeout_seconds: float = Field(
        5.0,
        validation_alias="WEBHOOK_POST_HEADER_CLEANUP_TIMEOUT_SECONDS",
    )
    max_concurrent_sends: int = Field(64, validation_alias="WEBHOOK_MAX_CONCURRENT_SENDS")
    pending_limit: int = Field(128, ge=1, validation_alias="MNEMOS_WEBHOOK_PENDING_LIMIT")
    repair_burst_seconds: float = Field(60.0, validation_alias="WEBHOOK_REPAIR_BURST_SECONDS")
    repair_burst_interval: float = Field(5.0, validation_alias="WEBHOOK_REPAIR_BURST_INTERVAL")
    repair_periodic_interval: float = Field(300.0, validation_alias="WEBHOOK_REPAIR_PERIODIC_INTERVAL")
    allow_private_hosts: bool = Field(False, validation_alias="WEBHOOK_ALLOW_PRIVATE_HOSTS")

    @model_validator(mode="after")
    def _derive_lease_defaults(self) -> "_WebhookSettings":
        default_lease = max(90, int(self.dns_timeout + self.http_timeout + 30))
        if self.lease_seconds is None:
            self.lease_seconds = default_lease
        if self.shutdown_drain_seconds is None:
            self.shutdown_drain_seconds = float(self.lease_seconds)
        return self


class _ProviderSettings(BaseSettings):
    model_config = _config_model_config()

    openai_api_key: str = Field("", validation_alias="OPENAI_API_KEY")
    anthropic_api_key: str = Field("", validation_alias="ANTHROPIC_API_KEY")
    gemini_api_key: str = Field("", validation_alias="GEMINI_API_KEY")
    xai_api_key: str = Field("", validation_alias="XAI_API_KEY")
    groq_api_key: str = Field("", validation_alias="GROQ_API_KEY")
    perplexity_api_key: str = Field("", validation_alias="PERPLEXITY_API_KEY")
    # KNEMON routing policy (deployment-configurable; no-op defaults).
    # Comma-separated provider ids/aliases excluded from KNEMON route
    # selection by default (merged with any per-request exclude_providers).
    # The Anthropic ban is THIS deployment's policy, not a universal rule —
    # other deployments leave this empty or choose differently.
    knemon_exclude_providers: str = Field("", validation_alias="KNEMON_DEFAULT_EXCLUDE_PROVIDERS")
    # Comma-separated ordered provider preference; candidates are bucketed by
    # this order first, then by graeae_weight within each bucket. Empty
    # preserves pure graeae_weight ordering.
    knemon_provider_preference: str = Field("", validation_alias="KNEMON_PROVIDER_PREFERENCE")
    together_api_key: str = Field("", validation_alias="TOGETHER_API_KEY")
    nvidia_api_key: str = Field("", validation_alias="NVIDIA_API_KEY")
    eih_api_key: str = Field("", validation_alias="EIH_API_KEY")
    deepseek_api_key: str = Field("", validation_alias="DEEPSEEK_API_KEY")
    keys_path: Path | None = Field(None, validation_alias="MNEMOS_KEYS_PATH")
    api_keys_file: Path = Field(
        default_factory=lambda: Path.home() / ".config" / "mnemos" / "api_keys.json",
        validation_alias="API_KEYS_FILE",
    )
    gpu_provider_host: str = Field("http://localhost", validation_alias="GPU_PROVIDER_HOST")
    gpu_provider_port: str = Field("8000", validation_alias="GPU_PROVIDER_PORT")
    gpu_provider_timeout: float = Field(30.0, validation_alias="GPU_PROVIDER_TIMEOUT")
    # Embedding generation is in-process — see mnemos/runtime/embedder.py.
    # Architectural decision mem_1779334716543_f8ebd4, operator-locked 2026-05-21.
    # Fields below are retained for installer compatibility only and are no
    # longer read by the runtime. New deployments should set MNEMOS_EMBED_*
    # (model path / threads / gpu_layers) instead.
    inference_embed_host: str = Field("", validation_alias="INFERENCE_EMBED_HOST")
    inference_embed_model: str = Field("", validation_alias="INFERENCE_EMBED_MODEL")
    inference_embed_timeout: float = Field(10.0, validation_alias="INFERENCE_EMBED_TIMEOUT")
    embed_model_path: str = Field(
        "",
        validation_alias="MNEMOS_EMBED_MODEL_PATH",
        description="A model file to use in place of the downloaded one. Unset: chosen by MNEMOS_EMBED_MODEL.",
    )
    embed_model: str = Field(
        "",
        validation_alias="MNEMOS_EMBED_MODEL",
        description=(
            "The embedding model: bge-m3, nomic-embed-text-v1.5, or endpoint for one served over HTTP. "
            "Unset: bge-m3 for a new store; an existing store keeps its own. See EMBEDDING_MODEL.md."
        ),
    )
    embed_model_dir: str = Field(
        "",
        validation_alias="MNEMOS_EMBED_MODEL_DIR",
        description="Where downloaded model files are kept. Unset: ~/.mnemos/models; the images use /data/models.",
    )
    embed_model_autofetch: bool = Field(
        True,
        validation_alias="MNEMOS_EMBED_MODEL_AUTOFETCH",
        description="Download a missing model file when the server starts.",
    )
    embed_model_url: str = Field(
        "",
        validation_alias="MNEMOS_EMBED_MODEL_URL",
        description="Another source for the model file, such as a mirror. The checksum is still verified.",
    )
    embed_model_sha256: str = Field(
        "",
        validation_alias="MNEMOS_EMBED_MODEL_SHA256",
        description="SHA-256 of the file at MNEMOS_EMBED_MODEL_URL when it is not one of the pinned files.",
    )
    embed_n_ctx: int = Field(8192, validation_alias="MNEMOS_EMBED_N_CTX")
    # 0 = auto (resolve to the CPU count). Kept in step with
    # ``embed_threads_env()``, which is the reader the embedder actually
    # uses — the two used to disagree (this field said "auto", the
    # reader said "cpu_count"), so the same knob had two answers.
    embed_threads: int = Field(0, validation_alias="MNEMOS_EMBED_THREADS")  # 0 = auto
    embed_gpu_layers: int = Field(0, validation_alias="MNEMOS_EMBED_GPU_LAYERS")

    @property
    def embed_backend(self) -> str:
        return embed_backend_env()

    @property
    def embed_ov_model_id(self) -> str:
        return embed_ov_model_id_env()

    @property
    def embed_ov_device(self) -> str:
        return embed_ov_device_env()

    @property
    def embed_cix_model_path(self) -> str:
        return embed_cix_model_path_env()

    @property
    def embed_cix_tokenizer_id(self) -> str:
        return embed_cix_tokenizer_id_env()

    @property
    def embed_cix_max_seq_len(self) -> int:
        return embed_cix_max_seq_len_env()

    @property
    def embed_trust_remote_code(self) -> bool:
        return embed_trust_remote_code_env()

    @property
    def embed_hybrid(self) -> str:
        return embed_hybrid_env()

    @property
    def embed_npu_threshold_chars(self) -> int:
        return embed_npu_threshold_chars_env()

    @property
    def embed_http_url(self) -> str:
        return embed_http_url_env()

    @property
    def embed_http_url_fallback(self) -> str:
        return embed_http_url_fallback_env()

    @property
    def embed_http_model(self) -> str:
        return embed_http_model_env()

    @property
    def embed_http_timeout(self) -> float:
        return embed_http_timeout_env()

    @property
    def embed_max_chars(self) -> int:
        return embed_max_chars_env()

    @property
    def reranker_url(self) -> str:
        return reranker_url_env()

    @property
    def reranker_model(self) -> str:
        return reranker_model_env()

    @property
    def reranker_timeout_secs(self) -> str:
        return reranker_timeout_secs_env() or ""

    def api_key_for(self, provider: str) -> str:
        keys = {
            "openai": self.openai_api_key,
            "anthropic": self.anthropic_api_key,
            "google_gemini": self.gemini_api_key,
            "gemini": self.gemini_api_key,
            "xai": self.xai_api_key,
            "groq": self.groq_api_key,
            "perplexity": self.perplexity_api_key,
            "together_ai": self.together_api_key,
            "together": self.together_api_key,
            "nvidia": self.nvidia_api_key,
            "ngc": self.nvidia_api_key,
            "eih": self.eih_api_key,
            "deepseek": self.deepseek_api_key,
            "deepseek-direct": self.deepseek_api_key,
        }
        return keys.get(provider, "")


class _MCPSettings(BaseSettings):
    model_config = _config_model_config()

    token: str = Field("", validation_alias="MNEMOS_MCP_TOKEN")
    tokens: str = Field("", validation_alias="MNEMOS_MCP_TOKENS")
    # Bearer auth on the MCP HTTP/SSE edge (``mnemos serve mcp-http``).
    # Explicit MNEMOS_MCP_AUTH_ENABLED wins. Unset, it follows the resolved
    # REST auth setting (``auth.enabled``: MNEMOS_AUTH_ENABLED, else the
    # profile default -- ``server`` on, ``edge``/``personal``/``dev`` off),
    # so one rule governs both surfaces. See ``_apply_mcp_auth_default``.
    # False means no token is required or read: trusted networks only.
    auth_enabled: bool = Field(False, validation_alias="MNEMOS_MCP_AUTH_ENABLED")
    # Extra comma-separated path aliases at which the streamable MCP handler is
    # also mounted (the canonical route is /mcp). Validated by
    # ``mcp_extra_paths_env``: each entry must start with '/', reserved prefixes
    # (/oauth, /.well-known, /sse, /health*) are logged and ignored.
    extra_paths: str = Field("", validation_alias="MNEMOS_MCP_EXTRA_PATHS")
    # Port `mnemos remote status` probes on loopback for the MCP edge.
    port: int = Field(5004, validation_alias="MNEMOS_MCP_PORT")
    bind: str = Field("127.0.0.1", validation_alias="MNEMOS_MCP_BIND")
    # /admin/tunnels/* spawns `cloudflared`/`ngrok` and publishes a local
    # MNEMOS port to the public internet. Root auth alone is not a
    # sufficient gate for that: it turns any leaked root API key into
    # remote exposure of the whole instance, with no console access
    # needed. Default OFF so exposure is always a deliberate host-level
    # decision by whoever runs the daemon, not an API call.
    tunnels_enabled: bool = Field(False, validation_alias="MNEMOS_TUNNELS_ENABLED")


class _RateLimitSettings(BaseSettings):
    model_config = _config_model_config()

    enabled: bool = Field(True, validation_alias="RATE_LIMIT_ENABLED")
    default: str = Field("300/minute", validation_alias="RATE_LIMIT_DEFAULT")
    storage_uri: str = Field(
        "memory://",
        validation_alias=AliasChoices("RATE_LIMIT_STORAGE_URI", "RATE_LIMIT_STORAGE", "storage"),
    )
    trust_proxy: bool = Field(False, validation_alias="RATE_LIMIT_TRUST_PROXY")
    #: How many proxies of OUR OWN append to ``X-Forwarded-For``. Only the
    #: right-most entries of XFF were written by infrastructure; everything to
    #: their left is client-supplied text. So this is the count of hops to walk
    #: in from the right, not an allowlist of proxy addresses. Clamped to >= 1:
    #: ``0`` would mean "trust nothing in the header", which is what
    #: ``trust_proxy=False`` already says -- and a typo must not restore the
    #: left-most read (CF-23), nor refuse to boot a server over a rate-limit
    #: knob.
    trusted_proxy_hops: int = Field(1, validation_alias="RATE_LIMIT_TRUSTED_PROXY_HOPS")

    @field_validator("trusted_proxy_hops", mode="before")
    @classmethod
    def _clamp_hops(cls, value: object) -> int:
        """Any unparsable or sub-1 value means "one proxy", never "trust the client"."""
        try:
            hops = int(value)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            return 1
        return max(hops, 1)

    per_minute: int = Field(60, validation_alias=AliasChoices("MNEMOS_RATE_LIMIT_PER_MINUTE", "RATE_LIMIT_PER_MINUTE"))
    pantheon_gateway: str = Field(
        "60/minute",
        validation_alias=AliasChoices(
            "MNEMOS_PANTHEON_GATEWAY_RATE_LIMIT",
            "PANTHEON_GATEWAY_RATE_LIMIT",
        ),
    )

    @property
    def storage(self) -> str:
        """Backward-compatible alias for older internal callers."""
        return self.storage_uri


class _ResilienceSettings(BaseSettings):
    model_config = _config_model_config()

    circuit_breaker_nats_prefix: str = Field(
        "cb.",
        validation_alias=AliasChoices(
            "MNEMOS_RESILIENCE_CIRCUIT_BREAKER_NATS_PREFIX",
            "MNEMOS_CIRCUIT_BREAKER_NATS_PREFIX",
        ),
    )
    fallback_warning: bool = Field(True, validation_alias="MNEMOS_RESILIENCE_FALLBACK_WARNING")
    allow_in_process_fallback: bool = Field(
        False,
        validation_alias="MNEMOS_RESILIENCE_ALLOW_IN_PROCESS_FALLBACK",
        description=(
            "Development/single-worker opt-out from fail-closed shared resilience. "
            "Never enable for a multi-worker production deployment."
        ),
    )
    concurrency_lease_seconds: int = Field(
        300,
        ge=1,
        validation_alias="MNEMOS_RESILIENCE_CONCURRENCY_LEASE_SECONDS",
    )


class _ObservabilitySettings(BaseSettings):
    model_config = _config_model_config()

    structured_logs: bool = Field(False, validation_alias="MNEMOS_STRUCTURED_LOGS")
    tracing_enabled: bool = Field(True, validation_alias="MNEMOS_TRACING_ENABLED")
    metrics_enabled: bool = Field(True, validation_alias="MNEMOS_METRICS_ENABLED")
    # When True, /metrics requires the same Bearer token as the rest of
    # the API. Default False matches the Prometheus convention of
    # network-scoping the scrape endpoint via ingress / firewall rather
    # than per-request auth. Operators in environments where the
    # /metrics endpoint is reachable from less-trusted networks (shared
    # cloud Prometheus, public-internet-routed clusters) flip this on.
    metrics_require_auth: bool = Field(
        False,
        validation_alias="MNEMOS_METRICS_REQUIRE_AUTH",
    )
    otel_service_name: str = Field("mnemos", validation_alias="OTEL_SERVICE_NAME")
    otel_exporter_otlp_endpoint: str = Field("", validation_alias="OTEL_EXPORTER_OTLP_ENDPOINT")


class _CompressionSettings(BaseSettings):
    model_config = _config_model_config()

    workers: int = Field(1, validation_alias="MNEMOS_COMPRESSION_WORKERS")
    contest_enabled: bool = Field(True, validation_alias="MNEMOS_CONTEST_ENABLED")
    contest_min_content_length: int = Field(0, validation_alias="MNEMOS_CONTEST_MIN_CONTENT_LENGTH")
    contest_stale_threshold_secs: int = Field(600, validation_alias="MNEMOS_CONTEST_STALE_THRESHOLD_SECS")
    apollo_enabled: bool = Field(True, validation_alias="MNEMOS_APOLLO_ENABLED")
    apollo_llm_fallback_enabled: bool = Field(True, validation_alias="MNEMOS_APOLLO_LLM_FALLBACK_ENABLED")
    judge_enabled: bool = Field(False, validation_alias="MNEMOS_JUDGE_ENABLED")
    judge_model: str = Field("judge-default", validation_alias="MNEMOS_JUDGE_MODEL")
    judge_mode: str = Field("llm", validation_alias="MNEMOS_JUDGE_MODE")
    cross_encoder_model: str = Field(
        "cross-encoder/ms-marco-MiniLM-L-12-v2",
        validation_alias="MNEMOS_CROSS_ENCODER_MODEL",
    )

    @field_validator("contest_stale_threshold_secs", mode="before")
    @classmethod
    def _non_negative_stale_threshold(cls, raw: Any) -> int:
        try:
            value = int(raw)
        except (TypeError, ValueError):
            return 0
        return value if value >= 0 else 0


class _ArtemisSettings(BaseSettings):
    model_config = _config_model_config()

    dedup_mode: str = Field("reject", validation_alias="MNEMOS_ARTEMIS_DEDUP_MODE")
    dedup_cross_namespace: bool = Field(
        False,
        validation_alias="MNEMOS_ARTEMIS_DEDUP_CROSS_NAMESPACE",
    )

    @field_validator("dedup_mode", mode="before")
    @classmethod
    def _normalize_dedup_mode(cls, raw: Any) -> str:
        value = str(raw or "reject").strip().lower()
        return value if value in {"reject", "merge", "warn", "off"} else "reject"


class _MorpheusSettings(BaseSettings):
    model_config = _config_model_config()

    cluster_threshold: float = Field(0.85, validation_alias="MNEMOS_MORPHEUS_CLUSTER_THRESHOLD")
    cluster_fetch_batch_size: int = Field(
        1000,
        ge=1,
        le=10_000,
        validation_alias="MNEMOS_MORPHEUS_CLUSTER_FETCH_BATCH_SIZE",
    )
    cluster_max_input_count: int = Field(
        100_000,
        ge=1,
        le=10_000_000,
        validation_alias="MNEMOS_MORPHEUS_CLUSTER_MAX_INPUT_COUNT",
    )
    use_llm: bool = Field(False, validation_alias="MNEMOS_MORPHEUS_USE_LLM")
    consolidate: bool = Field(False, validation_alias="MNEMOS_MORPHEUS_CONSOLIDATE")
    extract: bool = Field(False, validation_alias="MNEMOS_MORPHEUS_EXTRACT")
    extract_verify: bool = Field(False, validation_alias="MNEMOS_MORPHEUS_EXTRACT_VERIFY")
    extract_min_chars: int = Field(200, validation_alias="MNEMOS_MORPHEUS_EXTRACT_MIN_CHARS")
    extract_min_confidence: float = Field(0.6, validation_alias="MNEMOS_MORPHEUS_EXTRACT_MIN_CONFIDENCE")
    extract_muse: str = Field("qwen3-7b", validation_alias="MNEMOS_MORPHEUS_EXTRACT_MUSE")
    extract_verifier: str = Field("openai", validation_alias="MNEMOS_MORPHEUS_EXTRACT_VERIFIER")
    extract_max_input_count: int = Field(
        500,
        ge=1,
        le=1_000_000,
        validation_alias="MNEMOS_MORPHEUS_EXTRACT_MAX_INPUT_COUNT",
    )
    extract_max_failures: int = Field(
        3,
        ge=1,
        le=100,
        validation_alias="MNEMOS_MORPHEUS_EXTRACT_MAX_FAILURES",
    )

    @property
    def orphan_timeout_hours(self) -> str | None:
        return morpheus_orphan_timeout_hours_env()


class _PersephoneSettings(BaseSettings):
    model_config = _config_model_config()

    enabled: bool = Field(False, validation_alias="MNEMOS_PERSEPHONE_ENABLED")
    archive_after_days: int = Field(180, validation_alias="MNEMOS_PERSEPHONE_ARCHIVE_AFTER_DAYS")
    batch_size: int = Field(100, validation_alias="MNEMOS_PERSEPHONE_BATCH_SIZE")
    check_interval_seconds: float = Field(
        3600.0,
        validation_alias="MNEMOS_PERSEPHONE_CHECK_INTERVAL_SECONDS",
    )
    namespace: str = Field("default", validation_alias="MNEMOS_PERSEPHONE_NAMESPACE")

    @field_validator("archive_after_days", "batch_size", mode="before")
    @classmethod
    def _positive_int(cls, raw: Any) -> int:
        try:
            value = int(raw)
        except (TypeError, ValueError):
            return 1
        return value if value >= 1 else 1

    @field_validator("check_interval_seconds", mode="before")
    @classmethod
    def _positive_interval(cls, raw: Any) -> float:
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return 3600.0
        return value if value > 0 else 3600.0


class KronosSettings(BaseSettings):
    model_config = _config_model_config()

    enabled: bool = Field(False, validation_alias="MNEMOS_KRONOS_ENABLED")
    default_sensitivity: float = Field(2.5, validation_alias="MNEMOS_KRONOS_SENSITIVITY")
    default_lookback_hours: int = Field(168, validation_alias="MNEMOS_KRONOS_LOOKBACK_HOURS")
    default_baseline_days: int = Field(30, validation_alias="MNEMOS_KRONOS_BASELINE_DAYS")

    @property
    def backend(self) -> str:
        return kronos_backend_env()

    @field_validator("default_sensitivity", mode="before")
    @classmethod
    def _positive_sensitivity(cls, raw: Any) -> float:
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return 2.5
        return value if value > 0 else 2.5

    @field_validator("default_lookback_hours", "default_baseline_days", mode="before")
    @classmethod
    def _positive_int(cls, raw: Any) -> int:
        try:
            value = int(raw)
        except (TypeError, ValueError):
            return 1
        return value if value >= 1 else 1


class PantheonSettings(BaseSettings):
    model_config = _config_model_config()

    enabled: bool = Field(False, validation_alias="MNEMOS_PANTHEON_ENABLED")
    cross_provider_fallback: bool = Field(
        False,
        validation_alias="MNEMOS_PANTHEON_CROSS_PROVIDER_FALLBACK",
    )
    consultation_cap: int = Field(
        50,
        validation_alias="MNEMOS_PANTHEON_CONSULTATION_CAP",
    )
    routing_window_minutes: int = Field(
        15,
        validation_alias="MNEMOS_PANTHEON_ROUTING_WINDOW_MINUTES",
    )
    policy_latency_weight: float = Field(
        0.40,
        validation_alias="MNEMOS_PANTHEON_POLICY_LATENCY_WEIGHT",
    )
    policy_error_weight: float = Field(
        0.40,
        validation_alias="MNEMOS_PANTHEON_POLICY_ERROR_WEIGHT",
    )
    policy_cost_weight: float = Field(
        0.20,
        validation_alias="MNEMOS_PANTHEON_POLICY_COST_WEIGHT",
    )
    default_quality_floor: float = Field(
        0.80,
        validation_alias="MNEMOS_PANTHEON_DEFAULT_QUALITY_FLOOR",
    )
    default_max_cost_usd_per_mtok: float = Field(
        10.0,
        validation_alias=AliasChoices(
            "MNEMOS_PANTHEON_DEFAULT_MAX_COST",
            "MNEMOS_PANTHEON_DEFAULT_MAX_COST_USD_PER_MTOK",
        ),
    )
    routing_log_queue_size: int = Field(
        2000,
        validation_alias="MNEMOS_PANTHEON_ROUTING_LOG_QUEUE_SIZE",
    )
    routing_log_drain_workers: int = Field(
        1,
        validation_alias="MNEMOS_PANTHEON_ROUTING_LOG_DRAIN_WORKERS",
    )
    reasoning_output_token_budget: int = Field(
        8000,
        validation_alias="MNEMOS_PANTHEON_REASONING_OUTPUT_TOKEN_BUDGET",
    )
    upstream_timeout_seconds: float = Field(
        60.0,
        validation_alias=AliasChoices(
            "MNEMOS_PANTHEON_UPSTREAM_TIMEOUT_SECONDS",
            "PANTHEON_UPSTREAM_TIMEOUT_SECONDS",
            "PANTHEON_UPSTREAM_TIMEOUT",
        ),
    )
    passthrough_enabled: bool = Field(
        True,
        validation_alias="MNEMOS_PANTHEON_PASSTHROUGH_ENABLED",
    )
    passthrough_provider: str = Field(
        "nvidia",
        validation_alias="MNEMOS_PANTHEON_PASSTHROUGH_PROVIDER",
    )
    passthrough_default_input_cost_per_mtok: float = Field(
        5.0,
        validation_alias="MNEMOS_PANTHEON_PASSTHROUGH_DEFAULT_INPUT_COST_PER_MTOK",
    )
    passthrough_default_output_cost_per_mtok: float = Field(
        30.0,
        validation_alias="MNEMOS_PANTHEON_PASSTHROUGH_DEFAULT_OUTPUT_COST_PER_MTOK",
    )
    passthrough_default_estimated_output_tokens: int = Field(
        4096,
        validation_alias="MNEMOS_PANTHEON_PASSTHROUGH_DEFAULT_ESTIMATED_OUTPUT_TOKENS",
    )
    shadow_port: int = Field(
        4101,
        validation_alias="MNEMOS_PANTHEON_SHADOW_PORT",
    )
    shadow_no_auth: bool = Field(
        True,
        validation_alias="MNEMOS_PANTHEON_SHADOW_NO_AUTH",
    )
    catalog_cache_path: str | None = Field(
        None,
        validation_alias="MNEMOS_PANTHEON_CATALOG_CACHE_PATH",
    )
    nats_key_secret: str = Field("", validation_alias="MNEMOS_PANTHEON_NATS_KEY_SECRET")

    @field_validator(
        "consultation_cap",
        "routing_window_minutes",
        "routing_log_queue_size",
        "routing_log_drain_workers",
        "reasoning_output_token_budget",
        "passthrough_default_estimated_output_tokens",
        "shadow_port",
        mode="before",
    )
    @classmethod
    def _positive_int(cls, raw: Any) -> int:
        try:
            value = int(raw)
        except (TypeError, ValueError):
            return 1
        return value if value >= 1 else 1

    @field_validator("policy_latency_weight", "policy_error_weight", "policy_cost_weight", mode="before")
    @classmethod
    def _non_negative_weight(cls, raw: Any) -> float:
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return 0.0
        return value if value >= 0.0 else 0.0

    @field_validator("upstream_timeout_seconds", mode="before")
    @classmethod
    def _positive_timeout(cls, raw: Any) -> float:
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return 60.0
        return value if value > 0.0 else 60.0

    @field_validator("passthrough_provider", mode="before")
    @classmethod
    def _non_empty_provider(cls, raw: Any) -> str:
        provider = str(raw or "").strip()
        return provider or "nvidia"

    @field_validator(
        "passthrough_default_input_cost_per_mtok",
        "passthrough_default_output_cost_per_mtok",
        mode="before",
    )
    @classmethod
    def _positive_cost(cls, raw: Any) -> float:
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return 1.0
        return value if value > 0.0 else 1.0


class KnemonSettings(BaseSettings):
    model_config = _config_model_config(env_prefix="MNEMOS_KNEMON_")

    weekly_budget_cap_usd: float = 200.0
    # Universal per-provider weekly spend caps (2026-06-20). CSV of
    # "<provider>=<usd>" pairs, e.g. "openai=50,anthropic=30,minimax=20". Each
    # listed provider is capped INDEPENDENTLY of (and in addition to) the global
    # weekly_budget_cap_usd: a request is denied if EITHER the global cap or the
    # provider's own cap would be exceeded. Providers omitted here are governed
    # by the global cap only. Empty (default) preserves single-cap behaviour.
    # Env: MNEMOS_KNEMON_PROVIDER_BUDGET_CAPS_USD.
    provider_budget_caps_usd: str = ""
    session_burn_requests_per_hour: int = 10
    session_burn_window_seconds: int = 3600
    subscription_preferred_utilization_pct: float = 70.0
    subscription_near_cap_pct: float = 90.0
    low_priority_api_cost_ceiling_usd: float = 0.50
    g1_quality_floor: float = 0.85
    g2_quality_floor: float = 0.75

    @field_validator("session_burn_requests_per_hour", "session_burn_window_seconds", mode="before")
    @classmethod
    def _positive_int(cls, raw: Any) -> int:
        try:
            value = int(raw)
        except (TypeError, ValueError):
            return 1
        return value if value >= 1 else 1

    @field_validator("subscription_preferred_utilization_pct", "subscription_near_cap_pct", mode="before")
    @classmethod
    def _bounded_pct(cls, raw: Any) -> float:
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return 0.0
        return max(0.0, min(100.0, value))

    @field_validator("weekly_budget_cap_usd", mode="before")
    @classmethod
    def _non_negative_budget(cls, raw: Any) -> float:
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return 200.0
        return max(0.0, value)

    def parsed_provider_budget_caps_usd(self) -> dict[str, float]:
        """Parse ``provider_budget_caps_usd`` CSV into a ``{provider: cap_usd}`` map.

        Tolerant of whitespace and malformed entries: blank parts, entries
        without ``=``, non-numeric values, and non-positive caps are skipped so
        a typo can never silently grant unlimited spend or crash startup.
        """
        out: dict[str, float] = {}
        for part in (self.provider_budget_caps_usd or "").split(","):
            part = part.strip()
            if not part or "=" not in part:
                continue
            name, _, raw = part.partition("=")
            name = name.strip().lower()
            try:
                value = float(raw.strip())
            except (TypeError, ValueError):
                continue
            if name and value > 0:
                out[name] = value
        return out

    @field_validator("g1_quality_floor", "g2_quality_floor", mode="before")
    @classmethod
    def _bounded_quality_floor(cls, raw: Any) -> float:
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return 0.0
        return max(0.0, min(1.0, value))

    @field_validator("low_priority_api_cost_ceiling_usd", mode="before")
    @classmethod
    def _non_negative_cost(cls, raw: Any) -> float:
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return 0.0
        return value if value >= 0.0 else 0.0


class _FederationNatsPeerSettings(BaseModel):
    name: str
    nats_url: str
    nats_token: str | None = Field(default=None, repr=False)
    base_url: str | None = None
    auth_token: str | None = Field(default=None, repr=False)
    namespace_filter: list[str] | None = None
    category_filter: list[str] | None = None
    subjects: list[str] = Field(default_factory=lambda: ["mnemos.memory.>"])


class _FederationSettings(BaseSettings):
    model_config = _config_model_config()

    enabled: bool = Field(False, validation_alias="MNEMOS_FEDERATION_ENABLED")
    peers: str = Field("", validation_alias="MNEMOS_FEDERATION_PEERS")
    nats_peers: list[_FederationNatsPeerSettings] = Field(
        default_factory=list,
        validation_alias="MNEMOS_FEDERATION_NATS_PEERS",
    )
    # LAN federation is the deployed posture: peers are hosts you control on a
    # private network with no public route. Both of these defaulted to False,
    # which made that posture impossible -- peer registration runs the webhook
    # SSRF guard, so an RFC1918 base_url was refused outright with "url host
    # resolves to a non-routable address", and an http:// peer was refused for
    # not being https. A fleet could not register its own peers.
    #
    # Set BOTH to false for OFFSITE federation, or any peering with parties or
    # networks you do not control. allow_insecure=false additionally matters
    # there because the peer auth token travels in clear over http://.
    #
    # These do NOT weaken the guard that matters on any network: cloud
    # instance-metadata hosts (169.254.169.254, metadata.google.internal, ...)
    # are refused unconditionally in net_validation, before this flag is read.
    allow_insecure: bool = Field(True, validation_alias="FEDERATION_ALLOW_INSECURE")
    allow_private: bool = Field(True, validation_alias="FEDERATION_ALLOW_PRIVATE")
    # When set, federation NATS receivers join a JetStream queue group
    # under a SHARED durable consumer per (peer, subject) instead of
    # their default single-replica per-(peer, subject) durable. JetStream
    # load-balances messages across replicas in the same group; this is
    # the supported multi-replica deployment shape (Audit Finding 5).
    # Empty (default) preserves single-replica behavior with no
    # cross-replica coordination — flip to a non-empty group name only
    # after every replica is known to be on a build that understands it.
    nats_queue_group: str = Field("", validation_alias="MNEMOS_FEDERATION_NATS_QUEUE_GROUP")
    # Anti-entropy (decision M12 item 4): how often, in seconds, the sync
    # worker runs a digest diff + bounded repair pass for a peer that has
    # just synced successfully. 0 disables the periodic pass — the manual
    # ``POST /v1/federation/peers/{id}/anti-entropy`` trigger still works.
    # The cursor-only sync path is blind to rows it should have but never
    # saw, so this is the only thing that closes that hole in the steady
    # state; it defaults to on at a low cadence rather than off.
    anti_entropy_interval_secs: int = Field(
        3600,
        ge=0,
        validation_alias="MNEMOS_FEDERATION_ANTI_ENTROPY_INTERVAL_SECS",
    )
    # NG2-MN-004: the outbound byte cap for a peer response. The pull path
    # reads a peer answer as a STREAM and stops at this many bytes; a peer
    # that sends more is a transient sync failure, never a buffer. The
    # inbound side has had a bound since SEC-04 (_BodySizeLimitASGI in
    # mnemos/api/main.py); without this one a registered peer could answer
    # a feed pull with a multi-GB JSON body and take the worker (which
    # also serves the API in the default profile) down.
    #
    # The default (64 MiB) is comfortably above the worst legitimate page:
    # FEDERATION_BATCH_LIMIT (100) rows x the 1 MB per-content cap, plus
    # the base64 embedding a copy_embeddings peer adds. Lower it to tighten
    # the bound; raise it only if a peer legitimately ships bigger pages.
    max_response_bytes: int = Field(
        64 * 1024 * 1024,
        ge=1024,
        validation_alias="FEDERATION_MAX_RESPONSE_BYTES",
    )
    # Journal compaction cadence (F-4). 0 -- the default -- means no schedule:
    # compaction stays the operator's explicit ``mnemos db
    # compact-federation-journal`` call. A positive value starts the owned
    # compaction worker inside the server process, which drains the eligible
    # backlog in bounded transactions every N seconds. Set it only when the
    # operator wants the node to compact itself; the retention window it
    # applies is ``journal_compaction_older_than_days`` and the per-transaction
    # bound is ``journal_compaction_batch``.
    journal_compaction_interval_seconds: float = Field(
        0.0,
        ge=0,
        validation_alias="MNEMOS_FEDERATION_JOURNAL_COMPACTION_INTERVAL_SECONDS",
    )
    journal_compaction_older_than_days: int = Field(
        30,
        ge=1,
        validation_alias="MNEMOS_FEDERATION_JOURNAL_COMPACTION_OLDER_THAN_DAYS",
    )
    journal_compaction_batch: int = Field(
        500,
        ge=1,
        validation_alias="MNEMOS_FEDERATION_JOURNAL_COMPACTION_BATCH",
    )
    # Transactions one scheduled run may spend. Bounds a sustained run on a
    # very large backlog; anything left is picked up on the next tick.
    journal_compaction_max_batches: int = Field(
        20,
        ge=1,
        validation_alias="MNEMOS_FEDERATION_JOURNAL_COMPACTION_MAX_BATCHES",
    )
    # Sleeping-peer runtime (docs/federation-sleeping-peers.md).
    #
    # ``replica_staleness_secs`` is the bound behind the read-side guard
    # ``replica_read_allowed()`` / ``stale_replica_reason()``: a peer whose
    # last successful sync is older than this is never a source of federated
    # reads. The guard itself lives in ``mnemos.domain.federation_peer_state``
    # and takes the bound as an argument; MNEMOS has no per-peer read routing
    # today, so nothing in the shipped read path consults it yet (see the doc).
    # ``0`` falls back to the module default (REPLICA_STALENESS_SECS).
    replica_staleness_secs: float = Field(
        900.0,
        ge=0,
        validation_alias="MNEMOS_FEDERATION_REPLICA_STALENESS_SECS",
    )
    # Upper bound for the per-peer retry delay of an unreachable peer
    # (SleepingPeerBackoff). The cap is applied before the jitter band, so a
    # jittered delay can land a quarter above it. ``0`` is refused here: an
    # operator who wants the module default should leave the variable unset,
    # and a zero cap would make every retry delay collapse to the peer's own
    # sync interval the moment the streak outgrows it.
    backoff_cap_secs: float = Field(
        900.0,
        gt=0,
        validation_alias="MNEMOS_FEDERATION_BACKOFF_CAP_SECS",
    )


class _OAuthSettings(BaseSettings):
    model_config = _config_model_config()

    trust_proxy: bool = Field(False, validation_alias="OAUTH_TRUST_PROXY")
    # Remote MCP authorization-server settings. ``issuer`` must be the public
    # HTTPS MCP origin. Clients, codes, refresh tokens and signing keys use
    # MNEMOS_DATABASE_DSN. Retain database_url only to reject legacy config
    # with an actionable migration error at MCP startup.
    signing_key: str = Field("", validation_alias="MNEMOS_OAUTH_SIGNING_KEY")
    registration_secret: str = Field("", validation_alias="MNEMOS_OAUTH_REGISTRATION_SECRET")
    admin_passphrase: str = Field("", validation_alias="MNEMOS_OAUTH_ADMIN_PASSPHRASE")
    issuer: str = Field("", validation_alias="MNEMOS_OAUTH_ISSUER")
    # Fallback public URL for `mnemos remote status` when issuer is unset.
    # Issuer wins: the discovery documents are built from `issuer`.
    public_url: str = Field("", validation_alias="MNEMOS_PUBLIC_URL")
    database_url: str = Field("", validation_alias="MNEMOS_OAUTH_DATABASE_URL")


class _AuthSettings(BaseSettings):
    model_config = _config_model_config()

    enabled: bool = Field(False, validation_alias="MNEMOS_AUTH_ENABLED")
    # FALLBACK namespace, used only for callers that have no namespace
    # of their own: the auth-disabled singleton (PERSONAL_SINGLETON) and
    # the session-cookie path. An API-key caller gets the namespace from
    # the joined ``users`` row instead, and the MCP connector sends no
    # namespace at all when MNEMOS_DEFAULT_NAMESPACE is unset — the
    # server resolves it from the caller in both cases. See
    # ``default_namespace_env()`` for the single reader of the variable.
    default_namespace: str = Field("default", validation_alias="MNEMOS_DEFAULT_NAMESPACE")
    personal_user_id: str = Field("default", validation_alias="MNEMOS_PERSONAL_USER_ID")
    # Per-request authentication cost (decision M5). ``get_current_user``
    # otherwise runs one ``lookup_api_key`` transaction plus a background
    # ``touch_api_key`` write on every bearer request.
    #   cache_ttl_seconds      — how long a key-hash -> UserContext result is
    #                            reused before the row is read again. Also the
    #                            cross-worker revocation lag: another worker
    #                            keeps honouring a revoked key for at most this
    #                            long. 0 disables the cache entirely.
    #   touch_interval_seconds — minimum spacing between ``api_keys.last_used``
    #                            writes for one key. 0 touches on every request.
    cache_ttl_seconds: float = Field(30.0, validation_alias="MNEMOS_AUTH_CACHE_TTL_SECONDS")
    touch_interval_seconds: float = Field(60.0, validation_alias="MNEMOS_AUTH_TOUCH_INTERVAL_SECONDS")
    # Signed agent identity (V8-O08 job J6, design section 3.5). The ``Agent``
    # scheme is recognized only while this flag is on; default OFF. A value that
    # is not a valid boolean fails settings validation at load, so a typo can
    # never switch the feature on; the request-time check additionally requires
    # the bool ``True`` itself.
    agent_identity_enabled: bool = Field(False, validation_alias="MNEMOS_AGENT_IDENTITY_ENABLED")
    # Deployment audience a signed request binds to (design section 3.2).
    agent_audience: str = Field("mnemos", min_length=1, max_length=256, validation_alias="MNEMOS_AGENT_AUDIENCE")
    # Clock-skew window for the request timestamp, in seconds (design section 3.4).
    agent_skew_seconds: int = Field(300, ge=1, le=3600, validation_alias="MNEMOS_AGENT_SKEW_SECONDS")
    # Failures per minute allowed for one (claimed id, source address) pair; one
    # source address across all ids gets five times that. Beyond it, agent
    # requests get 429.
    agent_auth_failure_limit: int = Field(10, ge=1, le=10000, validation_alias="MNEMOS_AGENT_AUTH_FAILURE_LIMIT")


class _RuntimeSettings(BaseSettings):
    model_config = _config_model_config()

    worker_shutdown_cancel_seconds: float = Field(10.0, validation_alias="WORKER_SHUTDOWN_CANCEL_SECONDS")
    pool_acquire_timeout: float = Field(10.0, validation_alias="MNEMOS_POOL_ACQUIRE_TIMEOUT")
    loose_timeouts: bool = Field(False, validation_alias="MNEMOS_LOOSE_TIMEOUTS")
    task_classifier_factory: str = Field("", validation_alias="MNEMOS_TASK_CLASSIFIER_FACTORY")
    knemon_session_burn_requests_per_hour: int = Field(
        10,
        validation_alias="MNEMOS_KNEMON_SESSION_BURN_REQUESTS_PER_HOUR",
    )


class _ToolSettings(BaseSettings):
    model_config = _config_model_config()

    knossos_wing_axis: str = Field("namespace", validation_alias="KNOSSOS_WING_AXIS")
    knossos_default_wing: str = Field("default", validation_alias="KNOSSOS_DEFAULT_WING")
    neo4j_user: str = Field("neo4j", validation_alias="NEO4J_USER")
    neo4j_password: str = Field("", validation_alias="NEO4J_PASSWORD")
    falkordb_password: str | None = Field(None, validation_alias="FALKORDB_PASSWORD")


class _LoggingSettings(BaseSettings):
    model_config = _config_model_config()

    level: str = Field("INFO", validation_alias="MNEMOS_LOG_LEVEL")
    format: str = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
    file: str = "/tmp/mnemos.log"
    max_bytes: int = 10_485_760
    backup_count: int = 5


class _NatsSettings(BaseSettings):
    model_config = _config_model_config()

    url: str | None = Field(None, validation_alias="MNEMOS_NATS_URL")
    token: str | None = Field(None, validation_alias="MNEMOS_NATS_TOKEN")
    node_name: str = Field("", validation_alias="MNEMOS_NODE_NAME")
    publish_pantheon_routing: bool = Field(
        False,
        validation_alias="MNEMOS_NATS_PUBLISH_PANTHEON_ROUTING",
    )
    audit_consumer_enabled: bool = Field(
        False,
        validation_alias="MNEMOS_NATS_AUDIT_CONSUMER_ENABLED",
    )
    publish_timeout_seconds: float = Field(
        1.0,
        validation_alias="MNEMOS_NATS_PUBLISH_TIMEOUT",
    )
    bulk_publish_concurrency: int = Field(
        16,
        ge=1,
        le=256,
        validation_alias="MNEMOS_NATS_BULK_PUBLISH_CONCURRENCY",
    )
    # When set, the webhook NATS trigger uses a SHARED durable consumer
    # joined via this queue group instead of per-node durables. JetStream
    # load-balances delivery so only one replica receives each nudge
    # (rather than every replica racing for the Postgres SKIP LOCKED
    # claim). Empty (default) preserves the per-node behavior — safe for
    # both single- and multi-replica deployments, just wasteful in the
    # multi-replica case. Flip to a non-empty group name only after all
    # replicas understand it. (Audit Finding 5.)
    webhook_queue_group: str = Field("", validation_alias="MNEMOS_WEBHOOK_NATS_QUEUE_GROUP")

    @property
    def webhooks_enabled(self) -> str:
        return runtime_env_value_stripped("MNEMOS_NATS_WEBHOOKS_ENABLED")

    @property
    def federation_enabled(self) -> str:
        return runtime_env_value_stripped("MNEMOS_NATS_FEDERATION_ENABLED")

    @property
    def webhooks_queue_group(self) -> str:
        return nats_webhooks_queue_group_env()

    @property
    def federation_queue_group(self) -> str:
        return nats_federation_queue_group_env()

    @field_validator("publish_timeout_seconds", mode="before")
    @classmethod
    def _positive_timeout(cls, raw: Any) -> float:
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return 1.0
        return value if value > 0 else 1.0


#: The canonical scale of a retrieval weight: exactly four decimal places.
#:
#: The design's canonical form is "a fixed-point string with exactly 4
#: decimal places and no thousands separators", so a configured weight
#: has to be expressible at that scale. A TOML number that carries more
#: precision than the scale is a value the policy cannot hold, and the
#: domain loader refuses it rather than rounding it silently. The scale
#: itself lives in ``mnemos/domain/retrieval_weight/config.py``, which is
#: the one place that decides the canonical form; this module only carries
#: the raw text through.
WEIGHT_CANONICAL_SCALE_DECIMALS = 4

#: The environment variable that carries each retrieval-weight setting.
_RETRIEVAL_WEIGHT_ENV_NAMES: dict[str, str] = {
    "enabled": "MNEMOS_RETRIEVAL_WEIGHT_ENABLED",
    "min_weight": "MNEMOS_RETRIEVAL_WEIGHT_MIN",
    "max_weight": "MNEMOS_RETRIEVAL_WEIGHT_MAX",
    "default_weight": "MNEMOS_RETRIEVAL_WEIGHT_DEFAULT",
    "step": "MNEMOS_RETRIEVAL_WEIGHT_STEP",
    "decay_halflife_days": "MNEMOS_RETRIEVAL_WEIGHT_DECAY_HALFLIFE_DAYS",
    "max_per_day": "MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY",
    "signal_cooldown_seconds": "MNEMOS_RETRIEVAL_WEIGHT_SIGNAL_COOLDOWN_SECONDS",
}

#: The accepted retrieval-weight modes, in the design's vocabulary.
RETRIEVAL_WEIGHT_MODE_OFF = "off"
RETRIEVAL_WEIGHT_MODE_ON = "on"
RETRIEVAL_WEIGHT_MODE_REQUIRED = "required"

#: The spellings that mean each mode: the design's vocabulary and
#: NOTHING else. The feature switch is a three-value vocabulary
#: (``off``/``on``/``required``), matched case-insensitively after
#: strip. A boolean or integer spelling (``true``, ``1``, ``yes``,
#: ``enabled``, ``false``, ``0``, ``no``, ``none``, ``disabled``) is
#: NOT a mode: a stray TOML ``true`` or an exported ``1`` must not
#: silently enable a weight-changing feature, so every spelling
#: outside the vocabulary is refused with the fallback to ``off``.
_RETRIEVAL_WEIGHT_MODE_SPELLINGS: dict[str, str] = {
    "off": RETRIEVAL_WEIGHT_MODE_OFF,
    "on": RETRIEVAL_WEIGHT_MODE_ON,
    "required": RETRIEVAL_WEIGHT_MODE_REQUIRED,
}


def _normalise_retrieval_weight_mode(raw: str, *, source: str) -> str:
    """Normalise a retrieval-weight mode spelling to ``off``/``on``/``required``.

    One place decides what the spellings mean, so the environment form,
    the ``config.toml`` form and the public accessor cannot disagree.

    An unrecognised value warns and falls back to ``off`` -- the safe
    direction, because the feature is off by default and the warning
    names the accepted values and the source the bad value came from.
    """
    text = (raw or "").strip().lower()
    if not text:
        return RETRIEVAL_WEIGHT_MODE_OFF
    mode = _RETRIEVAL_WEIGHT_MODE_SPELLINGS.get(text)
    if mode is not None:
        return mode
    logger.warning(
        "%s=%r is not a known mode; using 'off'. Accepted values: off, on, required.",
        source,
        raw,
    )
    return RETRIEVAL_WEIGHT_MODE_OFF


class _RetrievalWeightSettings(BaseSettings):
    """Retrieval-weight feature settings (V8-O07, job J1).

    Off by default: ``enabled`` starts at ``off`` and every deployment
    that does not name the feature behaves exactly as it did before.

    The bounds are carried as STRINGS, not floats. A float cannot hold
    the four-decimal-place canonical form the design pins for signed
    bytes (``0.2`` and ``0.20`` are the same number but not the same
    string), and a settings model that round-trips through float would
    hand the domain layer a value whose canonical form is already
    ambiguous before the domain layer ever sees it. The domain parser
    converts these strings to ``Decimal`` and does the validation; this
    section only resolves WHERE the value came from.

    This section NEVER raises on an invalid value. An invalid
    ``[retrieval_weight]`` key in ``config.toml`` -- a non-integral
    whole number, an over-precise decimal, a boolean where a mode string
    belongs, a list -- used to abort the settings build, and with it the
    import of ``mnemos.core.config`` for every process in the
    deployment, including processes that never read this feature. That is
    the opposite of the documented contract (design §4.1 and §12: an
    invalid configuration logs a warning and uses the documented
    defaults). The invalid value is therefore carried through as raw text
    (or refused by the domain loader afterwards), and the domain loader
    in ``mnemos/domain/retrieval_weight/config.py`` does ALL the
    validation: it warns, falls back to the documented default, and sets
    ``fell_back_to_defaults``.

    The integer settings accept an integer in ``config.toml`` as well
    as a string: ``max_per_day = 10`` is what an operator naturally
    writes, and rejecting it would make the file form unusable for
    exactly the settings an operator thinks in whole numbers. They are
    still carried as strings so every value leaves this section in one
    shape.
    """

    model_config = _config_model_config()

    enabled: str = Field(
        "off",
        validation_alias=AliasChoices("MNEMOS_RETRIEVAL_WEIGHT_ENABLED", "RETRIEVAL_WEIGHT_ENABLED"),
    )
    min_weight: str = Field(
        "0.20",
        validation_alias=AliasChoices("MNEMOS_RETRIEVAL_WEIGHT_MIN", "RETRIEVAL_WEIGHT_MIN"),
    )
    max_weight: str = Field(
        "1.00",
        validation_alias=AliasChoices("MNEMOS_RETRIEVAL_WEIGHT_MAX", "RETRIEVAL_WEIGHT_MAX"),
    )
    default_weight: str = Field(
        "1.00",
        validation_alias=AliasChoices("MNEMOS_RETRIEVAL_WEIGHT_DEFAULT", "RETRIEVAL_WEIGHT_DEFAULT"),
    )
    step: str = Field(
        "0.08",
        validation_alias=AliasChoices("MNEMOS_RETRIEVAL_WEIGHT_STEP", "RETRIEVAL_WEIGHT_STEP"),
    )
    decay_halflife_days: str = Field(
        "90",
        validation_alias=AliasChoices(
            "MNEMOS_RETRIEVAL_WEIGHT_DECAY_HALFLIFE_DAYS",
            "RETRIEVAL_WEIGHT_DECAY_HALFLIFE_DAYS",
        ),
    )
    max_per_day: str = Field(
        "10",
        validation_alias=AliasChoices("MNEMOS_RETRIEVAL_WEIGHT_MAX_PER_DAY", "RETRIEVAL_WEIGHT_MAX_PER_DAY"),
    )
    signal_cooldown_seconds: str = Field(
        "30",
        validation_alias=AliasChoices(
            "MNEMOS_RETRIEVAL_WEIGHT_SIGNAL_COOLDOWN_SECONDS",
            "RETRIEVAL_WEIGHT_SIGNAL_COOLDOWN_SECONDS",
        ),
    )

    @property
    def mode(self) -> str:
        """The normalised feature mode: ``off``/``on``/``required``.

        The ENVIRONMENT wins over the file, which is the precedence every
        other MNEMOS settings section has. The raw ``enabled`` field does
        not carry that precedence on its own: a section built with a
        ``config.toml`` value resolves the file ahead of the environment,
        because the value passed to the constructor outranks the
        environment source. The mode is therefore resolved HERE, where
        both sources are visible, and the environment is consulted first.

        The normalisation lives in one place -- the module-level
        :func:`_normalise_retrieval_weight_mode` -- so the environment
        spelling, the file spelling and the accessor in this module can
        never disagree about what ``on`` means.
        """
        raw_env = runtime_env_value_stripped("MNEMOS_RETRIEVAL_WEIGHT_ENABLED")
        if raw_env:
            return _normalise_retrieval_weight_mode(raw_env, source="MNEMOS_RETRIEVAL_WEIGHT_ENABLED")
        return _normalise_retrieval_weight_mode(self.enabled, source="[retrieval_weight].enabled")

    @field_validator("enabled", mode="before")
    @classmethod
    def _carry_the_mode_setting_through_as_text(cls, value: Any) -> Any:
        """Carry the mode setting through as text, whatever it is.

        ``enabled`` is a mode string (``off``/``on``/``required``), but a
        ``config.toml`` value can be a boolean (``enabled = true``) or any
        other scalar, and pydantic would otherwise refuse it and abort the
        settings build. That is the opposite of the documented contract
        (design §4.1 and §12: an invalid configuration logs a warning and
        uses the documented defaults). Anything that is not a string is
        therefore carried through as its text, so the normaliser in
        :func:`_normalise_retrieval_weight_mode` is the one place that
        decides what is a valid mode and what is not.

        The normaliser accepts ONLY the design's vocabulary -- ``off``,
        ``on`` and ``required``, case-insensitive after strip -- so a
        stray TOML ``true`` or an exported ``1`` cannot silently enable a
        weight-changing feature: the text ``'True'``/``'1'`` is outside
        the vocabulary, the normaliser warns and reports ``off``, and the
        domain loader sets ``fell_back_to_defaults``.
        """
        if isinstance(value, str):
            return value
        if value is None:
            return value
        return str(value)

    @field_validator(
        "min_weight",
        "max_weight",
        "default_weight",
        "step",
        mode="before",
    )
    @classmethod
    def _carry_a_decimal_setting_through_as_text(cls, value: Any) -> Any:
        """Carry a TOML decimal (or anything else scalar) through as text.

        ``config.toml`` has no way to say "the string 0.20", so an
        operator writes ``min_weight = 0.20`` and the file reader hands
        the model a float. Converting it to text here keeps one shape
        downstream.

        The conversion must not lose the value. A float cannot carry the
        four-decimal canonical form the design pins for signed bytes, so
        the float is routed through its shortest round-trip repr (the
        same text the operator wrote, ``0.2`` for ``0.20``) and NOT
        through ``Decimal(float)``, which would expand the binary
        approximation ``0.28999999999999998`` and hand the domain layer
        a number nobody wrote. The trailing zeros are restored where
        they matter -- the canonical four-decimal form -- by the domain
        parser, which is the one place that decides it.

        This validator NEVER refuses a value. A float that carries more
        precision than the canonical scale, a NaN, an exponent form, a
        non-finite float -- all of them are carried through as their text
        and refused by the domain loader afterwards, which warns and falls
        back to the documented default. Raising here would abort the
        settings build for every process in the deployment, which is the
        opposite of the documented contract (design §4.1 and §12).

        A value that is not a scalar at all -- a list, a table -- is
        carried through as its text too, so the domain loader is the one
        place that decides what is a valid weight and what is not, and the
        settings build never raises on one bad key.
        """
        if isinstance(value, str):
            return value
        if value is None:
            return value
        if isinstance(value, bool):
            return str(value)
        if isinstance(value, int):
            return str(value)
        if isinstance(value, float):
            return repr(value)
        return str(value)

    @field_validator(
        "decay_halflife_days",
        "max_per_day",
        "signal_cooldown_seconds",
        mode="before",
    )
    @classmethod
    def _carry_an_integer_setting_through_as_text(cls, value: Any) -> Any:
        """Carry a TOML integer (or anything else scalar) through as text.

        ``max_per_day = 10`` is what an operator naturally writes, and
        the whole-number settings are the ones an operator thinks in as
        whole numbers. A non-integral number is carried through as its
        text (``7.5`` stays ``'7.5'``) and refused by the domain loader
        afterwards, which warns and falls back to the documented default.
        Raising here would abort the settings build for every process in
        the deployment, which is the opposite of the documented contract
        (design §4.1 and §12).

        A value that is not a scalar at all -- a list, a table -- is
        carried through as its text too, so the domain loader is the one
        place that decides what is a valid whole number and what is not,
        and the settings build never raises on one bad key.
        """
        if isinstance(value, str):
            return value
        if value is None:
            return value
        if isinstance(value, bool):
            return str(value)
        if isinstance(value, int):
            return str(value)
        if isinstance(value, float):
            if value.is_integer():
                return str(int(value))
            return repr(value)
        return str(value)


class _AuditSettings(BaseModel):
    require_session_secret: str = Field(
        default_factory=lambda: runtime_env_value_stripped("MNEMOS_REQUIRE_SESSION_SECRET")
    )
    require_chain_key: str = Field(default_factory=lambda: runtime_env_value_stripped("MNEMOS_REQUIRE_AUDIT_CHAIN_KEY"))
    chain: str = Field(default_factory=lambda: runtime_env_value("MNEMOS_AUDIT_CHAIN", ""))
    root_private_key: str = Field(default_factory=lambda: runtime_env_value_stripped("MNEMOS_AUDIT_ROOT_PRIVKEY"))


#: Agent-pack export bounds (V8-P10, ``docs/design/AGENT_PACK_EXPORT.md``
#: section 3.6). These constants are the single definition: the settings
#: class below and ``mnemos.domain.pinakes.agent_pack`` both read them from
#: here, so a default or a hard cap cannot drift between the two.
AGENT_PACK_MAX_RECORDS_DEFAULT = 1000
AGENT_PACK_MAX_RECORDS_HARD_CAP = 10_000
AGENT_PACK_MAX_ENTRY_BYTES_DEFAULT = 4 * 1024 * 1024
AGENT_PACK_MAX_ENTRY_BYTES_HARD_CAP = 16 * 1024 * 1024
AGENT_PACK_MAX_TOTAL_BYTES_DEFAULT = 32 * 1024 * 1024
AGENT_PACK_MAX_TOTAL_BYTES_HARD_CAP = 256 * 1024 * 1024
#: Per-field and per-record bounds on text handed to credential masking.
#: A longer field makes its record unreadable (never truncated): masking
#: work then stays bounded whatever a stored record holds.
AGENT_PACK_MAX_FIELD_BYTES = 32 * 1024
AGENT_PACK_MAX_RECORD_INPUT_BYTES = 256 * 1024
#: Longest unbroken run of word characters, ``.`` and ``-`` accepted in one
#: field: the shared credential helper is quadratic on one long run.
AGENT_PACK_MAX_WORD_RUN = 128
#: Work spent on masking across one whole export, in work units, counting
#: records that are skipped later. A unit is one byte of text, plus
#: ``AGENT_PACK_WORK_PER_WORD`` per word and ``AGENT_PACK_WORK_PER_ANCHOR`` per
#: credential keyword or token prefix (counted on the text and on its
#: normalized form). When the budget is spent the export stops early and is
#: marked truncated. The default is sized so the slowest shape measured
#: finishes in well under 15 seconds; see the module docstring.
AGENT_PACK_MAX_WORK_DEFAULT = 6 * 1024 * 1024
AGENT_PACK_MAX_WORK_HARD_CAP = 64 * 1024 * 1024
AGENT_PACK_WORK_PER_ANCHOR = 100
AGENT_PACK_WORK_PER_WORD = 8
#: No single record may spend more than this percentage of the export's work
#: budget; a record that would is skipped as ``record_too_costly``.
AGENT_PACK_RECORD_WORK_SHARE_PERCENT = 25


class _AgentPackSettings(BaseSettings):
    """Agent-pack export bounds, read from ``MNEMOS_AGENT_PACK_*``.

    A value outside ``[1, hard cap]`` fails validation: the hard caps are
    not tunable.
    """

    model_config = _config_model_config()

    max_records: int = Field(
        AGENT_PACK_MAX_RECORDS_DEFAULT,
        validation_alias=AliasChoices("MNEMOS_AGENT_PACK_MAX_RECORDS", "AGENT_PACK_MAX_RECORDS"),
        ge=1,
        le=AGENT_PACK_MAX_RECORDS_HARD_CAP,
    )
    max_entry_bytes: int = Field(
        AGENT_PACK_MAX_ENTRY_BYTES_DEFAULT,
        validation_alias=AliasChoices("MNEMOS_AGENT_PACK_MAX_ENTRY_BYTES", "AGENT_PACK_MAX_ENTRY_BYTES"),
        ge=1,
        le=AGENT_PACK_MAX_ENTRY_BYTES_HARD_CAP,
    )
    max_total_bytes: int = Field(
        AGENT_PACK_MAX_TOTAL_BYTES_DEFAULT,
        validation_alias=AliasChoices("MNEMOS_AGENT_PACK_MAX_TOTAL_BYTES", "AGENT_PACK_MAX_TOTAL_BYTES"),
        ge=1,
        le=AGENT_PACK_MAX_TOTAL_BYTES_HARD_CAP,
    )
    max_work_bytes: int = Field(
        AGENT_PACK_MAX_WORK_DEFAULT,
        validation_alias=AliasChoices("MNEMOS_AGENT_PACK_MAX_WORK_BYTES", "AGENT_PACK_MAX_WORK_BYTES"),
        ge=1,
        le=AGENT_PACK_MAX_WORK_HARD_CAP,
    )


def agent_pack_limits() -> tuple[int, int, int]:
    """Return ``(max_records, max_entry_bytes, max_total_bytes)`` from the environment.

    Read fresh on every call (never cached), so a test or an operator
    change is honored without a settings rebuild. Raises the settings
    validation error when a value is out of range.
    """
    cfg = _AgentPackSettings()
    return (cfg.max_records, cfg.max_entry_bytes, cfg.max_total_bytes)


def agent_pack_work_limit() -> int:
    """Return the per-export masking work budget from the environment.

    Read fresh on every call. Raises the settings validation error when the
    value is out of range.
    """
    return _AgentPackSettings().max_work_bytes


class _HiveMindSettings(BaseModel):
    system_hive_url: str = Field(default_factory=lambda: system_hive_url_env())
    mcp_hive_url: str = Field(default_factory=lambda: mcp_hive_url_env())
    agent_host: str = Field(default_factory=lambda: agent_host_env())
    heartbeat_interval: float = Field(default_factory=lambda: heartbeat_interval_env())
    claim_jobs: str = Field(default_factory=lambda: claim_jobs_env())
    mcp_mnemos_url: str = Field(default_factory=lambda: mcp_mnemos_url_env())
    mcp_mnemos_token: str = Field(default_factory=lambda: mcp_mnemos_token_env())
    mcp_port: int = Field(default_factory=lambda: mcp_port_env())
    agent_bus_db: str = Field(default_factory=lambda: agent_bus_db_env())


class _LayerSettings(BaseSettings):
    """Feature-layer enable flags (GRAEAE consult de8f4b2b layering, 2026-06-01).

    Two install layers stack in mnemos-core: core (memory/persistence, always
    on) <- graeae (reasoning). Hive is the separate ncz-os/hive track and stays
    opt-in here. Direction enforced by Settings.enforce_layer_direction: hive
    requires graeae. See docs/LAYERED_INSTALL.md.
    """

    model_config = _config_model_config()

    enable_graeae: bool = Field(
        default=True,
        validation_alias=AliasChoices("MNEMOS_ENABLE_GRAEAE", "ENABLE_GRAEAE"),
    )
    # Default false: hive is a separate ncz-os/hive track, not a mnemos-core extra.
    enable_hive: bool = Field(
        default=False,
        validation_alias=AliasChoices("MNEMOS_ENABLE_HIVE", "ENABLE_HIVE"),
        description=(
            "Enable the hive/KNEMON routing layer. Hive is the separate ncz-os/hive track in this split and is opt-in."
        ),
    )
    strict_layers: bool = Field(
        default=False,
        validation_alias=AliasChoices("MNEMOS_STRICT_LAYERS", "STRICT_LAYERS"),
        description=(
            "When True, an enabled layer/service whose split distribution is missing "
            "fails fast at startup; when False (default), it is logged and skipped "
            "(degraded boot)."
        ),
    )

    @property
    def active_layers(self) -> set[str]:
        active = {"core"}
        if self.enable_graeae:
            active.add("graeae")
        if self.enable_hive:
            active.add("hive")
        return active


class Settings(BaseSettings):
    model_config = _config_model_config()

    _explicit_fields: dict[str, set[str]] = PrivateAttr(default_factory=dict)

    # Every section defaults to its own model, so ``Settings()`` is a
    # complete, valid configuration with no arguments. The F-6 embedding
    # contract reads ``Settings().database.embedding_dim`` and
    # ``Settings().providers...`` to answer "what is this deployment
    # configured to do?", and it must be able to ask that of a plain
    # Settings object — not only of the one the process happens to have
    # built from TOML+env. Each section model already carries its own
    # defaults, so constructing them here adds no new behaviour; it only
    # removes the requirement that every caller assemble 28 sections by
    # hand before it can read a value.
    layers: _LayerSettings = Field(default_factory=_LayerSettings)
    database: _DatabaseSettings = Field(default_factory=_DatabaseSettings)
    graeae: _GraeaeSettings = Field(default_factory=_GraeaeSettings)
    server: _ServerSettings = Field(default_factory=_ServerSettings)
    services: _ProfileServiceSettings = Field(default_factory=_ProfileServiceSettings)
    webhook: _WebhookSettings = Field(default_factory=_WebhookSettings)
    providers: _ProviderSettings = Field(default_factory=_ProviderSettings)
    mcp: _MCPSettings = Field(default_factory=_MCPSettings)
    rate_limit: _RateLimitSettings = Field(default_factory=_RateLimitSettings)
    resilience: _ResilienceSettings = Field(default_factory=_ResilienceSettings)
    observability: _ObservabilitySettings = Field(default_factory=_ObservabilitySettings)
    compression: _CompressionSettings = Field(default_factory=_CompressionSettings)
    artemis: _ArtemisSettings = Field(default_factory=_ArtemisSettings)
    morpheus: _MorpheusSettings = Field(default_factory=_MorpheusSettings)
    persephone: _PersephoneSettings = Field(default_factory=_PersephoneSettings)
    kronos: KronosSettings = Field(default_factory=KronosSettings)
    pantheon: PantheonSettings = Field(default_factory=PantheonSettings)
    knemon: KnemonSettings = Field(default_factory=KnemonSettings)
    federation: _FederationSettings = Field(default_factory=_FederationSettings)
    oauth: _OAuthSettings = Field(default_factory=_OAuthSettings)
    auth: _AuthSettings = Field(default_factory=_AuthSettings)
    runtime: _RuntimeSettings = Field(default_factory=_RuntimeSettings)
    tools: _ToolSettings = Field(default_factory=_ToolSettings)
    logging: _LoggingSettings = Field(default_factory=_LoggingSettings)
    nats: _NatsSettings = Field(default_factory=_NatsSettings)
    audit: _AuditSettings = Field(default_factory=_AuditSettings)
    retrieval_weight: _RetrievalWeightSettings = Field(default_factory=_RetrievalWeightSettings)
    hive_mind: _HiveMindSettings = Field(default_factory=_HiveMindSettings)

    @model_validator(mode="after")
    def enforce_layer_direction(self) -> "Settings":
        # Layer dependency direction: core <- graeae <- hive. Hive (job
        # coordination + KNEMON routing) requires GRAEAE (reasoning). See
        # docs/LAYERED_INSTALL.md (GRAEAE consult de8f4b2b, 2026-06-01).
        if self.layers.enable_hive and not self.layers.enable_graeae:
            raise ValueError(
                "MNEMOS_ENABLE_HIVE requires MNEMOS_ENABLE_GRAEAE: the hive/KNEMON "
                "layer depends on the GRAEAE reasoning layer."
            )
        if self.layers.enable_hive and not is_extra_installed("hive"):
            raise ValueError(
                "MNEMOS_ENABLE_HIVE is enabled by configuration, but HIVE is provided "
                "by the separate ncz-os/hive track and is not installed in this "
                f"mnemos-core distribution. Disable MNEMOS_ENABLE_HIVE or repair the "
                f"separate HIVE deployment. Install hint: {install_hint('hive')}"
            )
        return self

    @property
    def profile(self) -> str:
        return self.server.profile

    @property
    def log_level(self) -> str:
        return self.logging.level

    def explicit_fields(self, group: str) -> set[str]:
        return set(self._explicit_fields.get(group, set()))


_settings: Settings | None = None
_registered_task_classifier: Any | None = None
PG_CONFIG: dict[str, Any] = {}
GRAEAE_CONFIG: dict[str, Any] = {}


#: The fingerprint of the environment the memoised settings were built from.
#:
#: The embedding width is the ONE setting whose value must never be stale:
#: it sizes a vector column, and a stale width means every write fails the
#: dimension guard while every search silently falls back to FTS. It is
#: also the one setting an operator changes at RUNTIME (a re-embed
#: resizes the column), and the one a test changes between cases.
#:
#: The settings object is memoised, and it is built at IMPORT time
#: (``_sync_compat_exports(get_settings())`` at the bottom of this module)
#: — long before a test or an operator's shell had a chance to set the
#: variable. With a literal default that was invisible; with the
#: MODEL-derived F-6 default it was a real defect: the operator's
#: ``MNEMOS_EMBEDDING_DIM=768`` was ignored and the width silently became
#: the model's (1024 for bge-m3).
#:
#: So the memoised build records the width it was built from, and a
#: change in the environment invalidates the memo. The rebuild is cheap
#: and happens exactly once per real change.
_settings_embedding_dim_env: str | None = None


def _embedding_dim_env_fingerprint() -> str:
    """The embedding-width environment the settings would be built from."""
    for alias in _EMBEDDING_DIM_ENV:
        raw = runtime_env_value_stripped(alias)
        if raw:
            return f"{alias}={raw}"
    model = "|".join(runtime_env_value_stripped(name) for name in _EMBED_MODEL_ENV)
    store = "" if _store_embedding_dim is None else f"store={_store_embedding_dim}"
    return f"{store}|{model}"


#: The settings that select the embedding model, and with it the default width.
_EMBED_MODEL_ENV = (
    "MNEMOS_EMBED_MODEL",
    "MNEMOS_EMBED_MODEL_PATH",
    "MNEMOS_EMBED_BACKEND",
    "MNEMOS_EMBED_HTTP_MODEL",
    "MNEMOS_EMBED_SPACE_MODEL",
)


#: The retrieval-weight environment the settings were built from.
#:
#: The feature switch is an operator control whose documented contract
#: is that it takes effect without a restart, and the settings object is
#: memoised. A memoised section would therefore answer for the
#: configuration the process STARTED with, which breaks that contract
#: for any caller that sets the variable afterwards -- and it would make
#: the accessor and the settings disagree about the same setting.
#:
#: So the retrieval-weight environment is fingerprinted the same way the
#: embedding width is, and the settings are rebuilt when it changes.
#: The rebuild is cheap and happens exactly once per real change.
_settings_retrieval_weight_env: str | None = None


def _retrieval_weight_env_fingerprint() -> str:
    """The retrieval-weight environment the settings would be built from."""
    parts = []
    for name in _RETRIEVAL_WEIGHT_ENV_NAMES.values():
        raw = runtime_env_value_stripped(name)
        if raw:
            parts.append(f"{name}={raw}")
    return "\n".join(parts)


def get_settings() -> Settings:
    global _settings, _settings_embedding_dim_env, _settings_retrieval_weight_env
    if _settings is None:
        _settings = _build_settings()
        _settings_embedding_dim_env = _embedding_dim_env_fingerprint()
        _settings_retrieval_weight_env = _retrieval_weight_env_fingerprint()
        _sync_compat_exports(_settings)
    elif (
        _embedding_dim_env_fingerprint() != _settings_embedding_dim_env
        or _retrieval_weight_env_fingerprint() != _settings_retrieval_weight_env
    ):
        # The width or the retrieval-weight environment changed under us:
        # the memoised object now describes a configuration the operator
        # no longer wants. Rebuild rather than serve a stale value.
        _settings = _build_settings()
        _settings_embedding_dim_env = _embedding_dim_env_fingerprint()
        _settings_retrieval_weight_env = _retrieval_weight_env_fingerprint()
        _sync_compat_exports(_settings)
    return _settings


def register_task_classifier(classifier: Any | None) -> None:
    """Register a process-local OpenAI-compatible task classifier override."""
    global _registered_task_classifier
    _registered_task_classifier = classifier


def get_registered_task_classifier() -> Any | None:
    return _registered_task_classifier


def normalize_profile(raw_profile: str | None) -> str:
    """Return the canonical deployment profile name.

    ``personal`` was the v3.x single-user profile name. In v4 it is an alias
    for the all-in-one ``edge`` profile.
    """
    profile = (raw_profile or "personal").strip().lower()
    profile = PROFILE_ALIASES.get(profile, profile)
    if profile not in PROFILE_DEFAULTS:
        valid = ", ".join(PROFILE_DEFAULTS)
        raise ValueError(
            f"Unsupported MNEMOS profile {raw_profile!r}; expected one of: {valid}. "
            "Legacy profile 'personal' is now an alias for 'edge'."
        )
    return profile


#: section -> the settings model whose ``model_fields`` define its valid keys,
#: so :func:`warn_unknown_toml_keys` can flag an unknown *key*, not just an
#: unknown table. Populated here (before ``_build_settings`` runs) because
#: ``warn_unknown_toml_keys`` is called from the top of that function.
_TOML_SECTION_MODELS: dict[str, type[BaseSettings]] = {
    "layers": _LayerSettings,
    "database": _DatabaseSettings,
    "graeae": _GraeaeSettings,
    "server": _ServerSettings,
    "services": _ProfileServiceSettings,
    "webhook": _WebhookSettings,
    "providers": _ProviderSettings,
    "mcp": _MCPSettings,
    "rate_limit": _RateLimitSettings,
    "resilience": _ResilienceSettings,
    "observability": _ObservabilitySettings,
    "compression": _CompressionSettings,
    "artemis": _ArtemisSettings,
    "morpheus": _MorpheusSettings,
    "persephone": _PersephoneSettings,
    "kronos": KronosSettings,
    "pantheon": PantheonSettings,
    "knemon": KnemonSettings,
    "federation": _FederationSettings,
    "oauth": _OAuthSettings,
    "auth": _AuthSettings,
    "runtime": _RuntimeSettings,
    "tools": _ToolSettings,
    "logging": _LoggingSettings,
    "nats": _NatsSettings,
    "audit": _AuditSettings,
    "retrieval_weight": _RetrievalWeightSettings,
    "hive_mind": _HiveMindSettings,
}


def _build_settings() -> Settings:
    toml_config = _load_toml()
    warn_unknown_toml_keys(toml_config, _loaded_toml_path)
    server_toml = _toml_section(toml_config, "server")
    server = _ServerSettings(**server_toml)
    server.profile = normalize_profile(_profile_from_sources(toml_config, server_toml, server))
    server.base_configured = "MNEMOS_BASE" in os.environ or "base" in server_toml
    # `[database].password = ""` is the documented production shape (secret
    # supplied via PG_PASSWORD env). Drop empty-string values across the
    # full set of env-aliased database fields so they don't win over the
    # BaseSettings env-alias resolution. backend / port / sqlite_path are
    # all common shapes operators sometimes leave empty in config expecting
    # env to fill them; without dropping them, an empty TOML `backend = ""`
    # would block PG_BACKEND and lifecycle would refuse to start with
    # `Unsupported persistence backend ''`.
    db_section = dict(_toml_section(toml_config, "database"))
    _ENV_BACKED_DB_FIELDS = (
        "backend",
        "dsn",
        "url",
        "host",
        "port",
        "database",
        "user",
        "password",
        "sqlite_path",
    )
    for env_filled_field in _ENV_BACKED_DB_FIELDS:
        if env_filled_field in db_section and db_section[env_filled_field] == "":
            db_section.pop(env_filled_field)
    if any(runtime_env_value_stripped(alias) for alias in _EMBEDDING_DIM_ENV):
        db_section.pop("embedding_dim", None)
    # The environment wins over the file; a value passed in would win over both.
    providers_section = {
        key: value
        for key, value in _toml_section(toml_config, "providers").items()
        if f"MNEMOS_{key.upper()}" not in os.environ or key not in _EMBED_TOML_FIELDS
    }
    groups = {
        "layers": _LayerSettings(**_toml_section(toml_config, "layers")),
        "database": _DatabaseSettings(**db_section),
        "graeae": _GraeaeSettings(**_toml_section(toml_config, "graeae")),
        "server": server,
        "services": _ProfileServiceSettings(**_toml_section(toml_config, "services")),
        "webhook": _WebhookSettings(**_toml_section(toml_config, "webhook")),
        "providers": _ProviderSettings(**providers_section),
        "mcp": _MCPSettings(**_toml_section(toml_config, "mcp")),
        "rate_limit": _RateLimitSettings(**_toml_section(toml_config, "rate_limit")),
        "resilience": _ResilienceSettings(**_toml_section(toml_config, "resilience")),
        "observability": _ObservabilitySettings(**_toml_section(toml_config, "observability")),
        "compression": _CompressionSettings(**_toml_section(toml_config, "compression")),
        "artemis": _ArtemisSettings(**_toml_section(toml_config, "artemis")),
        "morpheus": _MorpheusSettings(**_toml_section(toml_config, "morpheus")),
        "persephone": _PersephoneSettings(**_toml_section(toml_config, "persephone")),
        "kronos": KronosSettings(**_toml_section(toml_config, "kronos")),
        "pantheon": PantheonSettings(**_toml_section(toml_config, "pantheon")),
        "knemon": KnemonSettings(**_toml_section(toml_config, "knemon")),
        "federation": _FederationSettings(**_toml_section(toml_config, "federation")),
        "oauth": _OAuthSettings(**_toml_section(toml_config, "oauth")),
        "auth": _AuthSettings(**_toml_section(toml_config, "auth")),
        "runtime": _RuntimeSettings(**_toml_section(toml_config, "runtime")),
        "tools": _ToolSettings(**_toml_section(toml_config, "tools")),
        "logging": _LoggingSettings(**_toml_section(toml_config, "logging")),
        "nats": _NatsSettings(**_toml_section(toml_config, "nats")),
        "audit": _AuditSettings(**_toml_section(toml_config, "audit")),
        "retrieval_weight": _RetrievalWeightSettings(**_toml_section(toml_config, "retrieval_weight")),
        "hive_mind": _HiveMindSettings(**_toml_section(toml_config, "hive_mind")),
    }
    settings = Settings(
        layers=groups["layers"],
        database=groups["database"],
        graeae=groups["graeae"],
        server=groups["server"],
        services=groups["services"],
        webhook=groups["webhook"],
        providers=groups["providers"],
        mcp=groups["mcp"],
        rate_limit=groups["rate_limit"],
        resilience=groups["resilience"],
        observability=groups["observability"],
        compression=groups["compression"],
        artemis=groups["artemis"],
        morpheus=groups["morpheus"],
        persephone=groups["persephone"],
        kronos=groups["kronos"],
        pantheon=groups["pantheon"],
        knemon=groups["knemon"],
        federation=groups["federation"],
        oauth=groups["oauth"],
        auth=groups["auth"],
        runtime=groups["runtime"],
        tools=groups["tools"],
        logging=groups["logging"],
        nats=groups["nats"],
        audit=groups["audit"],
        retrieval_weight=groups["retrieval_weight"],
        hive_mind=groups["hive_mind"],
    )
    settings._explicit_fields = {
        group_name: set(group.model_fields_set)
        for group_name, group in groups.items()
        if isinstance(group, BaseSettings)
    }
    _apply_profile_defaults(settings)
    _apply_mcp_auth_default(settings)
    _apply_backend_layer_defaults(settings)
    settings.services.resolution = resolve_profile_services(
        profile=settings.profile,
        managed=settings.services.managed,
        selected_components=parse_component_selection(settings.services.selected_components),
        env=os.environ,
    )
    return settings


# Per-backend layer overrides. Backends whose capability set cannot serve
# a default-on layer have that layer pre-disabled at settings build time,
# so the documented image commands (``docker run … -e
# MNEMOS_PERSISTENCE_BACKEND=mysql …`` etc.) boot successfully without
# needing operators to know about layer flags or ``MNEMOS_STRICT_LAYERS``.
#
# Each entry is a (backend_substring, {layer: bool}) mapping. The
# substring match is case-insensitive on ``settings.database.backend``.
# ``core`` is always served and is never listed here.
_BACKEND_LAYER_DEFAULTS: tuple[tuple[str, dict[str, bool]], ...] = (
    # MySQL/MariaDB have no ``consultations`` capability -- the layer that
    # GRAEAE depends on. Without this override, the documented MySQL /
    # MariaDB enterprise image would log a degraded-boot warning on every
    # start. Operators who actually want GRAEAE on MySQL must set
    # ``MNEMOS_ENABLE_GRAEAE=true`` (or remove the override via
    # ``MNEMOS_STRICT_LAYERS=1`` + implement consultations); the override
    # only suppresses the warning, not the capability gap.
    ("mysql", {"graeae": False}),
    ("mariadb", {"graeae": False}),
)


def _apply_backend_layer_defaults(settings: Settings) -> None:
    """Disable layers the selected backend cannot serve, before the
    lifecycle layer-check runs. Only flips the flag when the operator
    has not explicitly set the layer flag via env / TOML, so this stays
    an opinionated default rather than a silent override of operator
    intent.
    """
    backend = (settings.database.backend or "").strip().lower()
    if not backend:
        return
    explicit_layers = getattr(settings, "_explicit_fields", {}).get("layers", set())
    for needle, defaults in _BACKEND_LAYER_DEFAULTS:
        if needle not in backend:
            continue
        for layer, default in defaults.items():
            flag = f"enable_{layer}"
            if flag in explicit_layers:
                # Operator explicitly set the flag -- respect their intent.
                continue
            current = getattr(settings.layers, flag, None)
            if current is None:
                continue
            if current != default:
                object.__setattr__(settings.layers, flag, default)


def _profile_from_sources(
    toml_config: dict[str, Any],
    server_toml: dict[str, Any],
    server: _ServerSettings,
) -> str:
    override = os.environ.get("MNEMOS_PROFILE_OVERRIDE", "").strip()
    if override:
        return override
    if "profile" in server_toml:
        return str(server_toml["profile"])
    deployment_toml = _toml_section(toml_config, "deployment")
    if "profile" in deployment_toml:
        return str(deployment_toml["profile"])
    return server.profile


def _apply_profile_defaults(settings: Settings) -> None:
    profile_defaults = PROFILE_DEFAULTS[settings.profile]
    for profile_key, value in profile_defaults.items():
        target = _PROFILE_DEFAULT_TARGETS.get(profile_key)
        if target is None:
            continue
        group_name, field_name = target
        if field_name in settings.explicit_fields(group_name):
            continue
        setattr(getattr(settings, group_name), field_name, value)


def _apply_mcp_auth_default(settings: Settings) -> None:
    """Default MCP HTTP/SSE bearer auth to the resolved REST auth setting.

    Runs after the profile defaults, so ``settings.auth.enabled`` already
    reflects MNEMOS_AUTH_ENABLED or the profile. An explicit
    MNEMOS_MCP_AUTH_ENABLED (or ``[mcp] auth_enabled``) is left alone.
    """
    if "auth_enabled" in settings.explicit_fields("mcp"):
        return
    settings.mcp.auth_enabled = bool(settings.auth.enabled)


#: Top-level config.toml tables that ``_build_settings`` actually consumes.
#: Kept next to the loader rather than derived by introspection so a reviewer
#: can diff it against ``_build_settings`` by eye.
CONSUMED_TOML_SECTIONS: frozenset[str] = frozenset(
    {
        "artemis",
        "audit",
        "auth",
        "compression",
        "database",
        "deployment",
        "federation",
        "graeae",
        "hive_mind",
        "knemon",
        "kronos",
        "layers",
        "logging",
        "mcp",
        "morpheus",
        "multiuser",  # read by mnemos.core.lifecycle (rls_enabled)
        "nats",
        "oauth",
        "observability",
        "pantheon",
        "persephone",
        "providers",
        "rate_limit",
        "resilience",
        "retrieval_weight",
        "runtime",
        "server",
        "services",
        "tools",
        "webhook",
        "worker",  # read by mnemos.core.lifecycle (enabled)
    }
)

#: The config file the current process actually loaded (``None`` when none was
#: found). Recorded by :func:`_load_toml` so callers that used to re-scan their
#: own hardcoded candidate list — ``mnemos.core.lifecycle._load_config`` in
#: particular — resolve the same file, ``MNEMOS_CONFIG_PATH`` included.
_loaded_toml_path: Path | None = None
_loaded_toml: dict[str, Any] = {}


def loaded_toml_path() -> Path | None:
    """Return the config.toml this process loaded, or ``None``."""
    return _loaded_toml_path


def _load_toml() -> dict[str, Any]:
    global _loaded_toml_path, _loaded_toml
    for toml_path in _config_paths():
        if toml_path.exists():
            with toml_path.open("rb") as f:
                data = tomllib.load(f)
            _loaded_toml_path = toml_path
            _loaded_toml = data if isinstance(data, dict) else {}
            return _loaded_toml
    _loaded_toml_path = None
    _loaded_toml = {}
    return {}


def _model_consumed_keys(section: str) -> frozenset[str] | None:
    """Names a settings model accepts for ``section`` (None when unmodelled)."""
    group = _TOML_SECTION_MODELS.get(section)
    if group is None:
        return None
    return frozenset(group.model_fields)


#: Sub-tables that are credential/plugin containers whose child keys are
#: free-form names (``[graeae.providers.perplexity]`` — the key IS a provider
#: id). Those children are not settings, so they are skipped wholesale.
_FREE_FORM_TOML_SUBTABLES: dict[str, frozenset[str]] = {
    "graeae": frozenset({"providers"}),
}


def load_toml_config() -> dict[str, Any]:
    """Return the parsed config.toml table (empty when none exists).

    Every consumer of config.toml — the settings build and
    ``mnemos.core.lifecycle``'s ``[multiuser]``/``[worker]`` reads — goes
    through here so they cannot disagree about which file is live.
    """
    return dict(_loaded_toml)


def warn_unknown_toml_keys(toml_config: dict[str, Any], path: Path | None = None) -> list[str]:
    """Log every config.toml section/key no settings model consumes.

    ``_config_model_config`` sets ``extra="ignore"``, so an operator who writes
    ``[features] semantic_search = false`` (or a stale ``[hooks]`` block copied
    from the example file) gets silence: the key parses, nothing reads it, and
    the deployment behaves as if it were never written. This surfaces the
    drift at startup instead. Returns the offending ``"section.key"`` paths so
    tests (and ``mnemos doctor``-style callers) can assert on them.
    """
    where = str(path) if path is not None else "config.toml"
    unknown: list[str] = []
    for section, value in toml_config.items():
        if section not in CONSUMED_TOML_SECTIONS:
            unknown.append(section)
            logger.warning("%s: [%s] is not read by any settings model; its keys are ignored.", where, section)
            continue
        if not isinstance(value, dict):
            continue
        consumed = _model_consumed_keys(section)
        if consumed is None:
            continue
        free_form = _FREE_FORM_TOML_SUBTABLES.get(section, frozenset())
        for key, sub_value in value.items():
            if key in consumed or key in free_form:
                continue
            dotted = f"{section}.{key}"
            unknown.append(dotted)
            logger.warning(
                "%s: [%s].%s is not read by any settings model; it is ignored.",
                where,
                section,
                key,
            )
    return unknown


def _config_paths() -> list[Path]:
    paths: list[Path] = []
    configured_path = os.environ.get("MNEMOS_CONFIG_PATH", "").strip()
    if configured_path:
        paths.append(Path(configured_path).expanduser())
    paths.extend(
        [
            Path.cwd() / "config.toml",
            Path(__file__).resolve().parents[2] / "config.toml",
            Path("/etc/mnemos/config.toml"),
        ]
    )

    unique: list[Path] = []
    seen: set[Path] = set()
    for path in paths:
        normalized = path.resolve() if path.exists() else path
        if normalized not in seen:
            unique.append(path)
            seen.add(normalized)
    return unique


def _toml_section(toml_config: dict[str, Any], section: str) -> dict[str, Any]:
    value = toml_config.get(section, {})
    return value if isinstance(value, dict) else {}


def _sync_compat_exports(settings: Settings) -> None:
    PG_CONFIG.clear()
    PG_CONFIG.update(settings.database.model_dump(mode="python"))
    GRAEAE_CONFIG.clear()
    GRAEAE_CONFIG.update(settings.graeae.model_dump(mode="python"))


def reload_settings() -> Settings:
    """Rebuild the settings singleton after changing env/config inputs."""
    global _settings
    _settings = _build_settings()
    _sync_compat_exports(_settings)
    return _settings


def set_profile_override(profile_value: str) -> Settings:
    """Pin the active deployment profile and refresh settings.

    Centralised so the CLI doesn't have to write os.environ directly
    (the env-discipline lint allowlists writes only in this module).
    Sets BOTH MNEMOS_PROFILE_OVERRIDE (the takes-precedence override)
    and MNEMOS_PROFILE (the default-from-env path) so any subprocess
    spawned afterwards inherits the same selection.
    """
    os.environ["MNEMOS_PROFILE_OVERRIDE"] = profile_value
    os.environ["MNEMOS_PROFILE"] = profile_value
    return reload_settings()


def runtime_env_value(name: str, default: str = "") -> str:
    """Return a raw environment value for dynamic-name runtime accessors."""
    return os.environ.get(name, default)


def runtime_env_snapshot() -> dict[str, str]:
    """Return a copy for config objects that support an injectable env mapping."""
    return dict(os.environ)


def runtime_env_value_stripped(name: str, default: str = "") -> str:
    """Return a stripped environment value for dynamic-name runtime accessors."""
    return runtime_env_value(name, default).strip()


def runtime_env_int(name: str, default: int) -> int:
    raw = runtime_env_value_stripped(name)
    if not raw:
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def runtime_env_float(name: str, default: float) -> float:
    raw = runtime_env_value_stripped(name)
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


#: The one truthy vocabulary. ``runtime_env_bool`` and
#: ``runtime_env_bool_from`` both use it, so an env var and a config value
#: spelling "yes" cannot mean different things in different modules.
_TRUTHY_STRINGS = frozenset({"1", "true", "yes", "on"})


def runtime_env_bool(name: str, default: bool = False) -> bool:
    raw = runtime_env_value_stripped(name)
    if not raw:
        return default
    return runtime_env_bool_from(raw)


def runtime_env_bool_from(value: Any, default: bool = False) -> bool:
    """Apply the truthy vocabulary to an already-read value (env or config)."""
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    raw = str(value).strip().lower()
    if not raw:
        return default
    return raw in _TRUTHY_STRINGS


def export_stream_timeout_seconds_env() -> float:
    """Preserve the streaming export's strict float conversion semantics."""
    return max(
        1.0,
        float(runtime_env_value("MNEMOS_EXPORT_STREAM_TIMEOUT_SECONDS", "300")),
    )


def export_page_max_bytes_env() -> int:
    """Preserve the export client's strict integer conversion semantics."""
    return max(
        1,
        int(runtime_env_value("MNEMOS_EXPORT_PAGE_MAX_BYTES", str(128 * 1024 * 1024))),
    )


def import_limit_env(name: str, default: int) -> int:
    """One ``MNEMOS_IMPORT_MAX_*`` bound; a value below 1 is raised to 1."""
    return max(1, runtime_env_int(name, default))


def set_runtime_env_value(name: str, value: str) -> None:
    """Set a process environment value on behalf of a runtime accessor.

    The read helpers above keep environment access in this module; a handful of
    call sites also need to *publish* a value to a child process (for example
    handing a validated bind address to the server the CLI is about to start).
    Routing those writes here keeps every ``os.environ`` reference in one file,
    which is what the env-discipline lint enforces.
    """
    os.environ[name] = value


def embedding_dim_env() -> int:
    """The configured embedding width, or the CONFIGURED MODEL's width.

    F-6: when ``MNEMOS_EMBEDDING_DIM`` is not set, the width follows the
    embedding model instead of a hard-coded number. The old default (768)
    contradicted the default HTTP model (``bge-m3``, 1024-D), so a fresh
    deployment provisioned a column the embedder could not fill.

    An unparseable value is a configuration error the operator has to see,
    so it falls back to the model's width rather than raising here: the
    F-6 startup contract is where a genuine mismatch is reported with an
    actionable message.
    """
    raw = runtime_env_value_stripped("MNEMOS_EMBEDDING_DIM")
    if raw:
        try:
            return int(raw)
        except ValueError:
            pass
    return _default_embedding_dim()


def embedding_dim_check_env() -> str:
    """The F-6 startup contract check's switch.

    ``"off"`` (or ``0``/``false``/``no``) turns the cross-check off for
    an operator who has deliberately accepted a mismatch — for example a
    node that is mid-re-embed, where refusing to serve is worse than
    serving with a stale column. The default is on: the check exists
    because the failure it prevents is silent.
    """
    return runtime_env_value_stripped("MNEMOS_EMBEDDING_DIM_CHECK", "on")


def oracle_dsn_env() -> str:
    return runtime_env_value_stripped("ORACLE_DSN")


def db2_dsn_env() -> str:
    return runtime_env_value_stripped("DB2_DSN")


def required_capabilities_env() -> str:
    return runtime_env_value("MNEMOS_REQUIRE_CAPABILITIES", "")


def vector_dim_max_env() -> int:
    raw = runtime_env_value_stripped("MNEMOS_VECTOR_DIM_MAX")
    if not raw:
        return 4096
    try:
        parsed = int(raw)
    except ValueError:
        return 4096
    return parsed if parsed > 0 else 4096


def embed_http_model_override() -> str:
    """The stated MNEMOS_EMBED_HTTP_MODEL, or empty when it is not set or no endpoint is in use."""
    return runtime_env_value_stripped("MNEMOS_EMBED_HTTP_MODEL") if embed_uses_http() else ""


def embed_model_stated() -> bool:
    """Whether the operator named the embedding model, rather than a default standing in."""
    if embed_uses_http():
        return bool(embed_http_model_override())
    return bool(embed_model_choice_env()) or _stated_model_path() is not None


#: The ``[providers]`` keys of the embedding model, each read with
#: :func:`_embed_setting`.
_EMBED_TOML_FIELDS = frozenset(
    {
        "embed_model",
        "embed_model_path",
        "embed_model_dir",
        "embed_model_autofetch",
        "embed_model_url",
        "embed_model_sha256",
        "embed_n_ctx",
        "embed_threads",
        "embed_gpu_layers",
    }
)


def _embed_setting(field: str) -> str:
    """An embedding setting: the environment variable, else the ``[providers]`` key of the config file.

    Blank counts as not set in both places.
    """
    stated = runtime_env_value_stripped(f"MNEMOS_{field.upper()}")
    if stated:
        return stated
    value = _toml_section(_loaded_toml, "providers").get(field)
    return "" if value is None else str(value).strip()


def embed_model_choice_env() -> str:
    """The embedding model the operator chose: a preset's name, ``endpoint``, or empty."""
    return _embed_setting("embed_model").lower()


def embed_model_choice_error(*, defer_implicit: bool = False, store_width: int | None = None) -> str | None:
    """Why the embedding settings contradict each other, or ``None``.

    Compares the chosen model, the model of the backend in use, the width
    and the stated vector space. Startup defers checks for an implicit
    local producer until it has read the store.
    """
    from mnemos.core.embedding_identity import (
        can_have_width,
        known_width,
        same_space,
        vector_space,
    )
    from mnemos.core.embedding_presets import CHOICES, ENDPOINT_CHOICE, preset_named

    choice = embed_model_choice_env()
    width = store_width if store_width is not None else explicit_embedding_dim()
    preset = None
    if embed_uses_http() and vector_space(embed_http_model_env()) is None:
        return "MNEMOS_EMBED_HTTP_MODEL must name the model served by the embedding endpoint"
    if choice == ENDPOINT_CHOICE:
        backend = embed_backend_env().strip().lower()
        if backend != "http":
            return f"MNEMOS_EMBED_MODEL=endpoint contradicts MNEMOS_EMBED_BACKEND={backend}; unset one of them"
        if not runtime_env_value_stripped("MNEMOS_EMBED_HTTP_URL"):
            return "MNEMOS_EMBED_MODEL=endpoint needs MNEMOS_EMBED_HTTP_URL (and MNEMOS_EMBED_HTTP_MODEL)"
        if known_width(embed_http_model_env()) is None and width is None:
            return (
                f"the width of model {embed_http_model_env()!r} is not known; "
                "set MNEMOS_EMBEDDING_DIM to the number of dimensions it returns"
            )
    elif choice:
        preset = preset_named(choice)
        if preset is None:
            return f"unknown MNEMOS_EMBED_MODEL {choice!r}; choose one of: {', '.join(CHOICES)}"
        if not embed_uses_http() and _stated_model_path() == "":
            return f"MNEMOS_EMBED_MODEL={preset.name} needs a local model file; unset the empty MNEMOS_EMBED_MODEL_PATH"
    implicit = embed_local_model_is_implicit()
    if implicit and defer_implicit:
        producer = None
    elif implicit and store_width is not None:
        producer = _as_local_path(embed_model_path_env(store_width=store_width))
    else:
        producer = embed_producer_model_env()
    if preset is not None:
        if producer is not None and not same_space(producer, preset.name):
            return (
                f"MNEMOS_EMBED_MODEL={preset.name} contradicts the configured backend, "
                f"which uses {vector_space(producer)}; unset one of them"
            )
        if width is not None and width != preset.width:
            return (
                f"MNEMOS_EMBED_MODEL={preset.name} produces {preset.width} dimensions but the configured width "
                f"is {width}. Remove the width for a new store. An existing store keeps its model; "
                "docs/EMBEDDING_MODEL.md explains how to move it"
            )
    if producer is not None and width is not None and not embed_model_is_default():
        # Only a server can return a shortened vector of a known model.
        fits = can_have_width(producer, width) if embed_uses_http() else known_width(producer) in (None, width)
        if not fits:
            return (
                f"the embedding backend uses {vector_space(producer)}, which produces {known_width(producer)} "
                f"dimensions, but the configured width is {width}. Name the model that is really in use "
                "(MNEMOS_EMBED_HTTP_MODEL for an endpoint), or correct MNEMOS_EMBEDDING_DIM"
            )
    pin = embed_space_model_env()
    if pin:
        if producer is not None and not embed_producer_can_serve(producer, pin, exact=False):
            return (
                f"MNEMOS_EMBED_SPACE_MODEL names {vector_space(pin)} but the embedding backend uses "
                f"{vector_space(producer)}; its vectors would never be used"
            )
        if width is not None and not can_have_width(pin, width):
            return (
                f"MNEMOS_EMBED_SPACE_MODEL names {vector_space(pin)}, which produces {known_width(pin)} dimensions, "
                f"but the configured width is {width}"
            )
    return None


def embed_backend_env() -> str:
    """The configured backend; without one, the backend of the chosen model."""
    backend = runtime_env_value("MNEMOS_EMBED_BACKEND", "auto")
    choice = embed_model_choice_env()
    if not choice or backend.strip().lower() not in {"", "auto"}:
        return backend
    return "http" if choice == "endpoint" else "llamacpp"


def embed_ov_model_id_env() -> str:
    return runtime_env_value("MNEMOS_EMBED_OV_MODEL_ID", "BAAI/bge-base-en-v1.5")


def embed_ov_device_env() -> str:
    return runtime_env_value("MNEMOS_EMBED_OV_DEVICE", "AUTO")


#: Where earlier container images carried their model file.
_IMAGE_MODEL_DIR = "/opt/mnemos/models"


def embed_model_dir_env() -> str:
    """The directory downloaded model files are kept in."""
    return _embed_setting("embed_model_dir") or str(Path.home() / ".mnemos" / "models")


def embed_model_autofetch_env() -> bool:
    """Whether the server downloads a missing model file when it starts."""
    stated = _embed_setting("embed_model_autofetch").lower()
    return stated in _TRUTHY_STRINGS if stated else True


def embed_model_url_env() -> str:
    """Another source for the model file, such as a mirror; empty uses the pinned one."""
    return _embed_setting("embed_model_url")


def embed_model_sha256_env() -> str:
    """The SHA-256 of the file at ``MNEMOS_EMBED_MODEL_URL`` when it is not a pinned one."""
    return _embed_setting("embed_model_sha256").lower()


def _stated_model_path() -> str | None:
    """The configured model file; blank in the environment turns the in-process model off."""
    stated = os.environ.get("MNEMOS_EMBED_MODEL_PATH")
    if stated is not None and not stated.strip():
        return ""
    return stated if stated is not None else _embed_setting("embed_model_path") or None


def embed_model_path_env(*, store_width: int | None = None) -> str:
    """The model file the in-process backend loads, whether it is there yet or not.

    ``MNEMOS_EMBED_MODEL_PATH`` when set (an empty value turns the in-process
    model off). Otherwise the file of the chosen model; without a choice, the
    model for the width this store has, and the default model for a new store.
    """
    from mnemos.core.embedding_identity import vector_space
    from mnemos.core.embedding_presets import DEFAULT_PRESET, preset_for_file, preset_named, preset_of_width

    stated = _stated_model_path()
    if stated is not None:
        moved = preset_for_file(stated) if str(Path(stated).parent) == _IMAGE_MODEL_DIR else None
        if moved is None or Path(stated).exists():
            return stated
        preset = moved
    else:
        preset = (
            preset_named(embed_model_choice_env())
            or (preset_named(_store_embedding_space) if store_width is None else None)
            or preset_of_width(store_width if store_width is not None else _stated_embedding_dim())
            or preset_named(vector_space(embed_space_model_env()))
            or DEFAULT_PRESET
        )
    downloaded = Path(embed_model_dir_env()) / preset.filename
    in_image = Path(_IMAGE_MODEL_DIR) / preset.filename
    return str(in_image if in_image.exists() and not downloaded.exists() else downloaded)


def embed_uses_http() -> bool:
    """Whether vectors come from the HTTP endpoint."""
    # A process that has not finished loading the module is not a replica yet.
    # Importing it here would be circular: it reads its settings from this module.
    is_replica = getattr(sys.modules.get("mnemos.core.replica_mode"), "is_replica", None)
    return bool(is_replica and is_replica()) or embed_backend_selected()[0] == "http"


def embed_model_is_default() -> bool:
    """Whether no setting names the model, so only the store or the default decides."""
    return not embed_space_model_env() and embed_local_model_is_implicit()


def embed_local_model_is_implicit() -> bool:
    """Whether llama.cpp selects a preset from the store or the defaults."""
    return (
        not embed_model_choice_env()
        and _stated_model_path() is None
        and not embed_uses_http()
        and embed_backend_selected()[0] == "llamacpp"
    )


def embed_producer_stated() -> bool:
    """Whether a setting names the model of the backend in use.

    A setting counts only for the backend it configures: the GGUF path names
    the in-process llama.cpp model and says nothing about another backend.
    """
    if embed_model_choice_env() or embed_space_model_env():
        return True
    if embed_uses_http():
        return bool(embed_http_model_override())
    backend = embed_backend_selected()[0]
    if backend == "llamacpp":
        return _stated_model_path() is not None
    variable = {"openvino": "MNEMOS_EMBED_OV_MODEL_ID", "cix-npu": "MNEMOS_EMBED_CIX_MODEL_PATH"}.get(backend)
    return variable is not None and bool(runtime_env_value_stripped(variable))


def embed_historical_producer_known(width: int | None) -> bool:
    """Whether the model of vectors stored without a record is established here.

    Earlier versions kept no record. A setting that names the model or the
    backend establishes it, since each backend keeps its default model. With
    no setting, only the in-process GGUF default (768 dimensions) does: an
    accelerator found by detection may not be what wrote the store.
    """
    from mnemos.core.embedding_presets import NOMIC

    if embed_producer_stated():
        return True
    if embed_uses_http():
        return True
    requested = embed_backend_env().strip().lower()
    if requested in {"openvino", "cix-npu"}:
        return True
    return embed_backend_selected()[0] == "llamacpp" and width in (None, NOMIC.width)


def embed_producer_fits(width: int) -> bool:
    """Whether the model of the backend in use can produce vectors of ``width``.

    Only a server can return a shortened vector of a known model.
    """
    from mnemos.core.embedding_identity import can_have_width, known_width

    producer = embed_producer_model_env()
    if producer is None:
        return True
    if embed_uses_http():
        return can_have_width(producer, width)
    return known_width(producer) in (None, width)


def embed_gguf_configured() -> bool:
    """Whether the primary producer is configured to load a GGUF file."""
    return not embed_uses_http() and embed_backend_selected()[0] == "llamacpp" and bool(embed_model_path_env())


def embed_producer_can_serve(producer: str | None, space: str | None, *, exact: bool = True) -> bool:
    """Compare a space with the details the selected producer can supply."""
    from mnemos.core.embedding_identity import local_producer_can_serve, producer_can_serve

    if embed_uses_http():
        return producer_can_serve(producer, space, exact=exact)
    return local_producer_can_serve(producer, space, gguf=embed_gguf_configured(), exact=exact)


#: The claim of the opened store, read by the embedder; set while a server runs.
_store_claim_reader: Callable[[], Awaitable[tuple[str, ...]]] | None = None


def set_store_claim_reader(reader: Callable[[], Awaitable[tuple[str, ...]]] | None) -> None:
    global _store_claim_reader
    _store_claim_reader = reader


def store_claim_reader() -> Callable[[], Awaitable[tuple[str, ...]]] | None:
    return _store_claim_reader


def embed_local_model_selected() -> bool:
    """Whether the in-process GGUF backend is the one that produces vectors here."""
    return not embed_uses_http() and embed_backend_selected()[0] == "llamacpp" and _llamacpp_usable()


def _llamacpp_usable() -> bool:
    """Whether the GGUF runtime is there; an explicitly chosen one is taken at its word."""
    return embed_backend_env().strip().lower() not in {"", "auto"} or _importable("llama_cpp")


def embed_model_downloadable(path: str) -> bool:
    """Whether the server will download the missing model file ``path``."""
    from mnemos.core.embedding_presets import preset_for_file

    if not path or not embed_model_autofetch_env() or not embed_local_model_selected():
        return False
    preset = preset_for_file(path)
    width = _stated_embedding_dim()
    if preset is None:
        return bool(embed_model_url_env() and embed_model_sha256_env())
    return width is None or width == preset.width


_EMBED_BACKENDS = ("http", "openvino", "cix-npu", "llamacpp")


def embed_backend_selected(requested: str | None = None) -> tuple[str, str]:
    """The embedding backend this node uses, and why.

    The one decision: startup, the download, the federation fingerprint and
    the embedder itself all use it. ``auto`` takes the first that can run
    here: the CIX NPU, OpenVINO with a device, llama.cpp. It never selects
    ``http``, so the HTTP settings of a node on ``auto`` are not in use.
    """
    requested = (requested if requested is not None else embed_backend_env()).strip().lower()
    if requested in _EMBED_BACKENDS:
        return requested, f"explicit MNEMOS_EMBED_BACKEND={requested}"
    if requested not in {"", "auto"}:
        return "llamacpp", f"MNEMOS_EMBED_BACKEND={requested} is not known"
    if _cix_model_usable():
        return "cix-npu", "/dev/aipu + libnoe + .cix model present"
    if _importable("openvino", "optimum.intel", "transformers") and _openvino_device_present():
        return "openvino", f"openvino devices available: {list(_openvino_devices())}"
    return "llamacpp", "openvino + cix-npu unavailable; using llama-cpp-python"


def resolve_openvino_device(wanted: str, available: Sequence[str]) -> str | None:
    """The device the OpenVINO model is loaded on, or ``None`` when ``wanted`` cannot be used.

    ``AUTO`` takes the first of GPU, NPU and CPU. A bare name also means the
    first numbered device of that kind (``GPU`` for ``GPU.0``). Composite
    devices (``HETERO``, ``MULTI``, ``AUTO:...``) are not supported.
    """
    wanted = wanted.strip().upper() or "AUTO"
    for name in ("GPU", "NPU", "CPU") if wanted == "AUTO" else (wanted,):
        for device in available:
            if device.upper() == name or ("." not in name and device.upper().startswith(f"{name}.")):
                return device
    return None


def _openvino_device_present() -> bool:
    """Whether the configured OpenVINO device is one this host can load on."""
    return resolve_openvino_device(embed_ov_device_env(), _openvino_devices()) is not None


@functools.lru_cache(maxsize=1)
def _openvino_devices() -> tuple[str, ...]:
    try:
        import openvino
        from optimum.intel import OVModelForFeatureExtraction  # noqa: F401
        from transformers import AutoTokenizer  # noqa: F401

        return tuple(openvino.Core().available_devices)
    except Exception as exc:  # noqa: BLE001 - an unusable runtime is no device
        logger.debug("[EMBED] openvino unavailable (%s)", type(exc).__name__)
        return ()


def _cix_model_usable() -> bool:
    return (
        Path("/dev/aipu").exists()
        and Path(embed_cix_model_path_env()).exists()
        and _importable("libnoe", "transformers")
    )


def embed_n_ctx_env() -> int:
    return int(_embed_setting("embed_n_ctx") or 8192)


def embed_threads_env() -> int:
    """Return the llama-cpp thread count.

    ``0`` means "auto" everywhere (the ``embed_threads`` settings field
    documents it that way), so it is resolved HERE to the CPU count
    instead of being passed through: ``llama_cpp`` treats a falsy
    ``n_threads`` as its own ``max(cpu_count // 2, 1)`` default, which
    is a DIFFERENT number from the documented auto value — the same
    knob was resolving to two different thread counts.

    A negative value is not a thread count; it falls back to auto with
    a warning rather than being handed to llama-cpp.
    """
    raw = _embed_setting("embed_threads")
    if not raw:
        return max(1, os.cpu_count() or 4)
    try:
        threads = int(raw)
    except ValueError:
        logger.warning(
            "MNEMOS_EMBED_THREADS=%r is not an integer; using the auto value (%d).",
            raw,
            max(1, os.cpu_count() or 4),
        )
        return max(1, os.cpu_count() or 4)
    if threads == 0:
        return max(1, os.cpu_count() or 4)
    if threads < 0:
        logger.warning(
            "MNEMOS_EMBED_THREADS=%d is not a valid thread count; using the auto value (%d).",
            threads,
            max(1, os.cpu_count() or 4),
        )
        return max(1, os.cpu_count() or 4)
    return threads


def embed_gpu_layers_env() -> int:
    return int(_embed_setting("embed_gpu_layers") or 0)


def embed_cix_model_path_env() -> str:
    return runtime_env_value("MNEMOS_EMBED_CIX_MODEL_PATH", "/opt/mnemos/models/bge-small-zh-v1.5_256.cix")


def embed_cix_tokenizer_id_env() -> str:
    return runtime_env_value("MNEMOS_EMBED_CIX_TOKENIZER_ID", "BAAI/bge-small-zh-v1.5")


def embed_cix_max_seq_len_env() -> int:
    return int(runtime_env_value("MNEMOS_EMBED_CIX_MAX_SEQ_LEN", "256"))


def embed_trust_remote_code_env() -> bool:
    return runtime_env_bool("MNEMOS_EMBED_TRUST_REMOTE_CODE", False)


def embed_hybrid_env() -> str:
    return runtime_env_value("MNEMOS_EMBED_HYBRID", "False")


def embed_npu_threshold_chars_env() -> int:
    return int(runtime_env_value("MNEMOS_EMBED_NPU_THRESHOLD_CHARS", "1000"))


def embed_http_url_env() -> str:
    return runtime_env_value("MNEMOS_EMBED_HTTP_URL", "http://192.0.2.61:8090/v1/embeddings")


def embed_http_url_fallback_env() -> str:
    # No default: the previous default pointed at a host that no longer
    # exists, so the default is now empty. Set MNEMOS_EMBED_HTTP_URL_FALLBACK
    # to a trusted llama.cpp endpoint you configure, or to a comma-separated
    # list tried in order. An entry may end in ";max_chars=N": it is skipped
    # for longer text.
    return runtime_env_value("MNEMOS_EMBED_HTTP_URL_FALLBACK", "")


def embed_http_model_env() -> str:
    return runtime_env_value("MNEMOS_EMBED_HTTP_MODEL", "bge-m3")


def embed_http_timeout_env() -> float:
    return float(runtime_env_value("MNEMOS_EMBED_HTTP_TIMEOUT", "30.0"))


def embed_http_concurrency_env() -> int:
    """Max concurrent in-flight HTTP embedding calls across all callers.

    The HTTP backend is fully reentrant on the asyncio side (a plain httpx
    async call — no thread, no in-process state), so we don't need a
    mutex to serialize calls the way the non-reentrant llama-cpp / openvino
    / cix-npu backends do. But we still need a BOUNDED cap — an unbounded
    thundering herd to a remote GPU host (e.g. the operator's llama.cpp
    Vulkan endpoint) is its own outage mode. Default 10 mirrors the
    operator's typical concurrent-request ceiling on that host.

    Set via MNEMOS_EMBED_HTTP_CONCURRENCY. Minimum 1.
    """
    raw = runtime_env_value("MNEMOS_EMBED_HTTP_CONCURRENCY", "10")
    try:
        n = int(raw)
    except (TypeError, ValueError):
        n = 10
    return max(1, n)


def embed_http_connect_timeout_env() -> float:
    """Seconds allowed to open a connection when fallback endpoints are configured.

    Separate from ``MNEMOS_EMBED_HTTP_TIMEOUT``, which bounds the answer: a
    host that does not accept a connection is left quickly for the next
    entry, a slow batch is not.
    """
    raw = runtime_env_value("MNEMOS_EMBED_HTTP_CONNECT_TIMEOUT", "2.0")
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return 2.0
    return value if 0 < value < float("inf") else 2.0


def embed_http_fallback_batch_env() -> int:
    """Texts per request to a fallback endpoint (1 to 8, default 8)."""
    raw = runtime_env_value("MNEMOS_EMBED_HTTP_FALLBACK_BATCH", "8")
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return 8
    return max(1, min(value, 8))


def embed_space_model_env() -> str:
    """The model whose vector space this store holds; empty means the primary backend's."""
    return runtime_env_value_stripped("MNEMOS_EMBED_SPACE_MODEL")


def _importable(*modules: str) -> bool:
    """Whether every top-level module is installed, without importing any."""
    from importlib.util import find_spec

    try:
        return all(find_spec(module) is not None for module in modules)
    except (ImportError, ValueError):
        return False


def embed_producer_model_env() -> str | None:
    """The model this node's embedding backend produces vectors with.

    The model of :func:`embed_backend_selected`, without loading it: a
    published name, or the path of a local file. ``None`` when no backend can
    run here or its runtime failed to load, so no model is in use.
    """
    backend, _ = embed_backend_selected()
    if embed_uses_http():
        # A read replica uses the endpoint its operator names, and no other default.
        named = any(map(runtime_env_value_stripped, ("MNEMOS_EMBED_HTTP_URL", "MNEMOS_EMBED_HTTP_MODEL")))
        return embed_http_model_env() if backend == "http" or named else None
    if backend == "openvino":
        model = embed_ov_model_id_env()
        return _as_local_path(model) if os.path.isdir(model) else model
    if backend == "cix-npu":
        return _as_local_path(embed_cix_model_path_env())
    path = embed_model_path_env()
    return _as_local_path(path) if path and _llamacpp_usable() else None


def known_producer_width() -> int | None:
    """The one width the model in use can produce, or ``None`` when it is not known or not fixed."""
    from mnemos.core.embedding_identity import can_have_width, known_width

    producer = embed_producer_model_env()
    width = known_width(producer)
    if width is None or (embed_uses_http() and can_have_width(producer, width - 1)):
        return None
    return width


def _as_local_path(path: str) -> str:
    """``path``, written so that it cannot be read as ``publisher/model``."""
    from mnemos.core.embedding_identity import is_local_path

    return path if is_local_path(path) else f"./{path}"


def embed_model_reference() -> str | None:
    """The model whose vectors this node stores: a published name or a local path.

    Stated by ``MNEMOS_EMBED_SPACE_MODEL``, else the model in use. A node
    with no embedder that can run is known by its store's model, and when the
    store is new by the model it is configured for. ``None`` when nothing
    establishes one.
    """
    from mnemos.core.embedding_presets import preset_for_file

    known = embed_space_model_env() or embed_producer_model_env() or store_embedding_space()
    if not known and embed_backend_selected()[0] == "llamacpp":
        path = embed_model_path_env()
        known = _as_local_path(path) if path else None
    if not known:
        return None
    # A file this server chose itself is reported by the name of its model.
    preset = preset_for_file(known) if _stated_model_path() is None and not embed_uses_http() else None
    return preset.name if preset is not None else known.strip()


def embed_model_name() -> str | None:
    """:func:`embed_model_reference` for reports: never a host path."""
    from mnemos.core.embedding_identity import is_local_path

    model = embed_model_reference()
    if model and is_local_path(model):
        return os.path.basename(model.replace("\\", "/").rstrip("/")) or None
    return model


def store_key() -> str:
    """A short stable key of the configured store, without its credentials."""
    database = get_settings().database
    dsns = (getattr(database, "dsn", ""), getattr(database, "url", ""), oracle_dsn_env(), db2_dsn_env())
    parts = [re.sub(r"(?i)\b(password|pwd)\s*=\s*[^;&\s]*", "", str(dsn or "").rpartition("@")[2]) for dsn in dsns]
    parts.append(str(Path(str(getattr(database, "sqlite_path", ""))).expanduser()))
    parts += [str(getattr(database, name, "")) for name in ("backend", "host", "port", "database")]
    return hashlib.sha256("|".join(parts).encode()).hexdigest()[:12]


def explicit_embedding_dim() -> int | None:
    """The width the operator stated, in the environment or the config file, else the opened store's."""
    stated = _stated_embedding_dim()
    if stated is not None:
        return stated
    database = get_settings().database
    return database.embedding_dim if "embedding_dim" in database.model_fields_set else None


def embed_unattributed_rows_env() -> str:
    """Whether vectors with no recorded model take part in semantic search.

    ``include`` (default) searches them as before; ``exclude`` leaves them to
    lexical search until they are attributed or embedded again.
    """
    raw = runtime_env_value_stripped("MNEMOS_EMBED_UNATTRIBUTED_ROWS").lower()
    return "exclude" if raw == "exclude" else "include"


def embed_max_chars_env() -> int:
    return int(runtime_env_value("MNEMOS_EMBED_MAX_CHARS", "8000"))


def reranker_url_env() -> str:
    # No default: the previous default pointed at a host that no longer
    # exists, so the default is now empty. Set MNEMOS_RERANKER_URL to a
    # trusted llama.cpp --rerank endpoint you configure; empty means rerank
    # is disabled (caller falls back to no-rerank).
    return runtime_env_value("MNEMOS_RERANKER_URL", "")


def reranker_model_env() -> str:
    return runtime_env_value("MNEMOS_RERANKER_MODEL", "bge-reranker-v2-m3")


def reranker_timeout_secs_env() -> str | None:
    return os.environ.get("MNEMOS_RERANKER_TIMEOUT_SECS")


def morpheus_orphan_timeout_hours_env() -> str | None:
    return os.environ.get("MNEMOS_MORPHEUS_ORPHAN_TIMEOUT_HOURS")


def kronos_backend_env() -> str:
    return runtime_env_value("MNEMOS_KRONOS_BACKEND", "auto").strip().lower()


def oracle_pdb_env() -> str:
    return runtime_env_value_stripped("MNEMOS_ORACLE_PDB")


def db2_vector_index_override() -> str | None:
    """Return the raw Db2 vector-index env override, if present."""
    if "MNEMOS_DB2_VECTOR_INDEX" not in os.environ:
        return None
    return os.environ.get("MNEMOS_DB2_VECTOR_INDEX")


def db2_vector_indexing_override() -> str | None:
    """Return the raw ``DB2_VECTOR_INDEXING`` env override, if present.

    Distinguishes "unset" (``None``) from "set to a disabling value" so a caller
    can treat an explicit non-truthy value as an opt-out of vector-index DDL.
    """
    if "DB2_VECTOR_INDEXING" not in os.environ:
        return None
    return os.environ.get("DB2_VECTOR_INDEXING")


def db2_text_search_override() -> str | None:
    """Return the raw Db2 full-text-search env override, if present.

    ``MNEMOS_DB2_TEXT_SEARCH=contains`` opts into the Db2 Text Search
    ``CONTAINS()`` predicate (engages a Db2 text-search index); the default
    ``like`` keeps the stock substring scan that needs no Text Search server.
    """
    if "MNEMOS_DB2_TEXT_SEARCH" not in os.environ:
        return None
    return os.environ.get("MNEMOS_DB2_TEXT_SEARCH")


def nats_webhooks_queue_group_env() -> str:
    return runtime_env_value_stripped("MNEMOS_NATS_WEBHOOKS_QUEUE_GROUP")


def nats_federation_queue_group_env() -> str:
    return runtime_env_value_stripped("MNEMOS_NATS_FEDERATION_QUEUE_GROUP")


def nats_webhooks_enabled() -> bool:
    """Return whether webhook outbox NATS publishing/consuming is enabled."""
    return get_settings().services.resolution.enabled("nats_webhooks")


def nats_federation_enabled() -> bool:
    """Return whether federation memory NATS publishing/consuming is enabled."""
    return get_settings().services.resolution.enabled("nats_federation")


def federation_feed_include_private() -> bool:
    """Trusted-environment federation feed scope.

    When true, the ``/v1/federation/feed`` endpoint (and the NATS federation
    export predicate) expose ALL locally-authored, non-vault memories rather
    than only world-readable ones. This is intended for trusted fleet peers,
    where the whole point of federation is to replicate the full corpus.

    The Unix-style world-read bit (``permission_mode % 10 >= 4``) was added for
    enterprise multi-tenancy and must NOT wedge federation between trusted
    peers. Two guards ALWAYS apply regardless of this flag: the secret-vault
    namespace is never federated (credential boundary), and
    ``federation_source IS NULL`` prevents federation loops.

    **Defaults to TRUE.** MNEMOS is deployed as a trusted LAN fleet, where the
    whole point of federation is to replicate the full corpus between peers you
    control. Defaulting this off wedged exactly that: every memory written
    through ``create_memory`` carries ``permission_mode`` 600, ``600 % 10 == 0``
    fails the world-read gate, so the feed offered nothing and peers synced
    ``{"pulled": 0}`` -- successfully, silently, for three months.

    Set ``MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE=0`` for OFFSITE federation, or
    any deployment peering with parties you do not control, where only
    explicitly world-readable memories should leave the host.

    Two guards apply either way: the secret-vault namespace is never federated,
    and ``federation_source IS NULL`` prevents loops.
    """
    raw = runtime_env_value_stripped("MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE").lower()
    if not raw:
        return True  # unset: trusted-LAN posture
    if raw in {"no", "0", "false", "off"}:
        return False
    if raw in {"yes", "1", "true", "on"}:
        return True
    # An unrecognised value must NOT silently mean "include private rows":
    # a typo ("flase"), a stray word, or a value from another flag's
    # vocabulary would then quietly widen what leaves the host. Warn and
    # fall back to the documented default (the trusted-LAN posture).
    logger.warning(
        "MNEMOS_FEDERATION_FEED_INCLUDE_PRIVATE=%r is not a recognised value; expected "
        "1/true/yes/on or 0/false/no/off. Using the default (include private).",
        raw,
    )
    return True  # default: trusted-LAN posture


def session_secret_required() -> bool:
    """Return whether startup must fail when MNEMOS_SESSION_SECRET is unset."""
    return runtime_env_value_stripped("MNEMOS_REQUIRE_SESSION_SECRET").lower() in {"yes", "1", "true"}


def federation_replica_fence_enabled() -> bool:
    """Whether local lifecycle workers must leave federated (replica) rows alone.

    A replica row (``federation_source IS NOT NULL``) is a copy: its content,
    lifecycle and visibility belong to the peer that authored it. The local
    PERSEPHONE archival sweep, ARTEMIS content-hash dedup, MORPHEUS
    consolidation and the local deletion sweeps are all *local heuristics* --
    they must not rewrite a replica, because the source never re-sends a row
    whose journal sequence the receiver has already fenced. On a production
    replica that produced rows that answered ``404`` on the by-id path until a
    full re-seed.

    **Defaults to TRUE (the safe side).** With the fence on, a local sweep
    skips replicas, and replaying an already-fenced source sequence repairs a
    replica that an older build damaged locally (see
    ``mnemos.domain.federation._store_memories``).

    Set ``MNEMOS_FEDERATION_REPLICA_FENCE=0`` only for a deployment that
    deliberately reconciles replicas locally and has accepted that a damaged
    replica can only be recovered by a re-seed. The pre-fix selection is
    restored exactly -- this is a whole switch, not a half fence.

    An unrecognised value falls back to the safe side (fence ON) with a
    warning: a typo must never silently re-enable the damage.
    """
    raw = runtime_env_value_stripped("MNEMOS_FEDERATION_REPLICA_FENCE").lower()
    if not raw:
        return True  # unset: the safe side
    if raw in {"no", "0", "false", "off"}:
        return False
    if raw in {"yes", "1", "true", "on"}:
        return True
    logger.warning(
        "MNEMOS_FEDERATION_REPLICA_FENCE=%r is not a recognised value; expected "
        "1/true/yes/on or 0/false/no/off. Using the default (fence replica rows).",
        raw,
    )
    return True


def federation_journal_compaction_enabled() -> bool:
    """Whether the federation outbox may be compacted (F-4).

    ``federation_changes`` keeps one row per mutation, forever, while the feed
    collapses every memory's events to its current state. A local re-embed or
    a metadata backfill therefore appends dead weight that every consumer
    cursor has already passed.

    **Defaults to TRUE (the safe side).** Compaction only ever removes events
    that are (a) older than the retention window and (b) already published --
    an unpublished event has not reached any consumer yet and is never
    touched. The newest event per memory is kept, which is exactly the row the
    feed resolves to, so a compacted journal still describes the current state
    of every memory once.

    Set ``MNEMOS_FEDERATION_JOURNAL_COMPACTION=0`` for a deployment that needs
    the full mutation history retained on the host (forensic replay of a
    peer's event stream). An unrecognised value falls back to compaction
    enabled with a warning.
    """
    raw = runtime_env_value_stripped("MNEMOS_FEDERATION_JOURNAL_COMPACTION").lower()
    if not raw:
        return True
    if raw in {"no", "0", "false", "off"}:
        return False
    if raw in {"yes", "1", "true", "on"}:
        return True
    logger.warning(
        "MNEMOS_FEDERATION_JOURNAL_COMPACTION=%r is not a recognised value; expected "
        "1/true/yes/on or 0/false/no/off. Using the default (compact).",
        raw,
    )
    return True


#: ``MNEMOS_AUDIT_CHAIN`` read once at startup — here at settings-build time and
#: again on every ``reload_settings()`` — and cached, instead of being re-parsed
#: (and re-warned) on every audited mutation (M7). ``None`` means "not resolved
#: yet"; the readers below resolve on first use, so an import that never builds
#: settings still answers correctly.
def _audit_chain_mode() -> str:
    """Return the normalised ``MNEMOS_AUDIT_CHAIN`` mode.

    ``off`` (the default), ``on`` (best-effort) or ``required`` (a
    covered mutation must roll back when signing fails).

    The boolean spellings (``1`` / ``true`` / ``yes``) are accepted as
    ``on``: an operator who writes ``MNEMOS_AUDIT_CHAIN=1`` means "turn
    the chain on", and silently treating that as OFF leaves a deployment
    believing it is audited when it is not. ``MNEMOS_AUDIT_CHAIN=0`` /
    ``false`` / ``no`` mean ``off``.

    An unrecognised value is a configuration mistake, so it warns and
    falls back to ``off`` — the safe direction: an audit chain the
    operator asked for in an unclear way does not silently fail every
    covered mutation, and the warning names the accepted values.
    """
    raw = runtime_env_value_stripped("MNEMOS_AUDIT_CHAIN").lower()
    if not raw:
        return "off"
    if raw in {"off", "0", "false", "no", "none", "disabled"}:
        return "off"
    if raw in {"on", "1", "true", "yes", "enabled"}:
        return "on"
    if raw == "required":
        return "required"
    logger.warning(
        "MNEMOS_AUDIT_CHAIN=%r is not a recognised value; expected off, on, required "
        "(1/true/yes are accepted as 'on'). Treating it as 'off'.",
        raw,
    )
    return "off"


def audit_chain_key_required() -> bool:
    """Return whether a configured audit chain must have a usable root key."""
    return runtime_env_value_stripped("MNEMOS_REQUIRE_AUDIT_CHAIN_KEY").lower() in {"yes", "1", "true"}


def system_hive_url_env() -> str:
    """Hive bus URL for in-fleet system callers (triage, workers).

    The previous default pointed at .8, which is not a bus host, while the
    fanout worker hardcoded .67. With HIVE_URL unset the two halves therefore
    addressed DIFFERENT hosts and silently never saw each other's jobs. Both
    sides now read this one function, so a wrong value is wrong in one place
    instead of divergent across two.
    """
    return runtime_env_value("HIVE_URL", "http://192.0.2.67:5005")


def mcp_hive_url_env() -> str:
    return runtime_env_value("HIVE_URL", "http://127.0.0.1:5005")


def mcp_hive_brief_rules_env() -> str:
    return runtime_env_value("MNEMOS_MCP_HIVE_BRIEF_RULES", "")


def mcp_hive_tools_env() -> str:
    return runtime_env_value("MNEMOS_MCP_HIVE_TOOLS", "")


def mcp_hive_tool_url_env() -> str:
    return runtime_env_value_stripped("MNEMOS_HIVE_URL") or runtime_env_value_stripped("HIVE_URL")


def mcp_hive_csv_env(name: str) -> str | None:
    return os.environ.get(name)


def mcp_hive_max_priority_env() -> str:
    return runtime_env_value("MNEMOS_MCP_HIVE_MAX_PRIORITY", "")


def mcp_hive_timeout_env() -> str:
    return runtime_env_value("MNEMOS_HIVE_TIMEOUT", "15")


def mcp_hive_agent_host_env() -> str:
    return runtime_env_value("MNEMOS_MCP_HIVE_AGENT_HOST", "")


def mcp_hive_token_env() -> str:
    return runtime_env_value("MNEMOS_HIVE_TOKEN", "")


def agent_host_env() -> str:
    return runtime_env_value("AGENT_HOST", socket.gethostname().split(".")[0])


def heartbeat_interval_env() -> float:
    return float(runtime_env_value("HEARTBEAT_INTERVAL", "15"))


def claim_jobs_env() -> str:
    return runtime_env_value("CLAIM_JOBS", "0")


def claim_jobs_enabled_env() -> bool:
    return claim_jobs_env() == "1"


def mcp_mnemos_url_env() -> str:
    return runtime_env_value("MNEMOS_URL", "http://192.0.2.67:5002")


def mcp_mnemos_token_env() -> str:
    return runtime_env_value(
        "MNEMOS_TOKEN",
        "",  # no hardcoded fallback; set MNEMOS_TOKEN in env (leaked token, rotate server-side),
    )


def mcp_port_env() -> int:
    return int(runtime_env_value("PORT", "5006"))


def agent_bus_db_env() -> str:
    return runtime_env_value("AGENT_BUS_DB", "/srv/agent-bus/agents.db")


def default_namespace_env() -> str:
    """Return the configured ``MNEMOS_DEFAULT_NAMESPACE`` (empty when unset).

    ONE reader for the variable, so the two consumers cannot disagree
    about what it means. The semantics are:

    * **unset / blank** — no namespace is configured. The REST path
      resolves the namespace from the CALLER (the API key's joined
      ``users.namespace``, or the auth-disabled singleton's
      ``auth.default_namespace``); the MCP connector sends no
      ``namespace`` at all, so the server resolves it the same way.
    * **set** — the named namespace is used as the connector write
      stamp (MCP) and as the fallback namespace for callers that have
      no namespace of their own (the auth-disabled singleton and the
      session-cookie path).

    The two paths therefore agree on the VALUE; they differ only in
    WHEN the value applies, and that difference is deliberate: the
    connector stamp must not override a caller's own namespace, while
    the REST fallback has nothing else to fall back to.
    """
    return runtime_env_value_stripped("MNEMOS_DEFAULT_NAMESPACE")


def connector_default_namespace() -> str | None:
    """Return the MCP connector namespace override, if explicitly set.

    ``None`` means "no override": the request carries no ``namespace``
    and the server resolves it from the API key's user row. This is the
    documented behaviour of the connector gallery (unset env → no
    namespace key in the request body).
    """
    return default_namespace_env() or None


def hot_rs_enabled() -> bool:
    """Return whether optional Rust hot-path acceleration is enabled."""
    return runtime_env_bool("MNEMOS_HOT_RS_ENABLED", False)


def mcp_nats_raw_enabled() -> bool:
    """True if MNEMOS_MCP_NATS_RAW is set to a truthy value.

    Bypass for the JSON-summary path on NATS-backed MCP SSE streams —
    when set, the raw NATS message body is forwarded verbatim instead
    of being re-shaped into a {subject, summary} envelope.
    """
    return runtime_env_bool("MNEMOS_MCP_NATS_RAW", False)


def mcp_max_sessions_env() -> int:
    """Max concurrent MCP streamable-HTTP sessions (clamped >= 1)."""
    return max(1, int(runtime_env_value("MNEMOS_MCP_MAX_SESSIONS", "256")))


def mcp_max_principal_sessions_env() -> int:
    """Max concurrent MCP sessions per principal (clamped >= 1)."""
    return max(1, int(runtime_env_value("MNEMOS_MCP_MAX_PRINCIPAL_SESSIONS", "16")))


def mcp_max_initial_body_bytes_env() -> int:
    """Max initial HTTP body bytes for MCP streamable requests (clamped >= 1)."""
    return max(1, int(runtime_env_value("MNEMOS_MCP_MAX_INITIAL_BODY_BYTES", "1048576")))


def mcp_session_idle_seconds_env() -> float:
    """MCP session idle timeout in seconds (clamped >= 0.01)."""
    return max(0.01, float(runtime_env_value("MNEMOS_MCP_SESSION_IDLE_SECONDS", "900")))


def mcp_session_startup_seconds_env() -> float:
    """MCP session startup timeout in seconds (clamped >= 0.01)."""
    return max(0.01, float(runtime_env_value("MNEMOS_MCP_SESSION_STARTUP_SECONDS", "10")))


#: Path prefixes an extra streamable-MCP alias may never use: each is owned by
#: another route (``/oauth`` and ``/.well-known`` are the OAuth surface, ``/sse``
#: is the legacy SSE transport, ``/health`` and ``/healthz`` are probes).
_MCP_EXTRA_PATH_RESERVED_PREFIXES = ("/oauth", "/.well-known", "/sse")
_MCP_EXTRA_PATH_RESERVED_STEM = "/health"


def mcp_extra_paths_env(logger=None, raw: str | None = None) -> tuple[str, ...]:
    """Return the validated ``MNEMOS_MCP_EXTRA_PATHS`` path aliases.

    Comma-separated list of extra paths at which the streamable MCP handler is
    also mounted (default empty: only ``/mcp``). Each entry must start with
    ``/``, must not collide with a reserved route prefix (``/oauth``,
    ``/.well-known``, ``/sse``, ``/health*``) and must not be a duplicate of
    ``/mcp`` or another entry. Invalid entries are logged and ignored rather
    than failing startup: one typo in an optional alias list must not take the
    MCP edge down. ``logger`` is the caller's logger, passed in so this module
    stays import-light. ``raw`` is the value to validate when the caller has
    its own environment mapping (``mnemos remote status``); by default the
    process environment is read.
    """
    if raw is None:
        raw = runtime_env_value("MNEMOS_MCP_EXTRA_PATHS", "")
    if not raw.strip():
        return ()
    paths: list[str] = []
    for entry in raw.split(","):
        path = entry.strip()
        if not path:
            continue
        if not path.startswith("/"):
            if logger is not None:
                logger.warning("MNEMOS_MCP_EXTRA_PATHS: ignoring %r (must start with '/')", path)
            continue
        if path == "/":
            if logger is not None:
                logger.warning("MNEMOS_MCP_EXTRA_PATHS: ignoring %r (must not be the root path)", path)
            continue
        if path == "/mcp" or path in paths:
            if logger is not None:
                logger.warning("MNEMOS_MCP_EXTRA_PATHS: ignoring duplicate entry %r", path)
            continue
        if "?" in path or "#" in path:
            if logger is not None:
                logger.warning("MNEMOS_MCP_EXTRA_PATHS: ignoring %r (must be a path, not a URL)", path)
            continue
        if path.startswith(_MCP_EXTRA_PATH_RESERVED_STEM) or any(
            path == prefix or path.startswith(prefix + "/") for prefix in _MCP_EXTRA_PATH_RESERVED_PREFIXES
        ):
            if logger is not None:
                logger.warning("MNEMOS_MCP_EXTRA_PATHS: ignoring reserved path %r", path)
            continue
        if any(ch.isspace() for ch in path):
            if logger is not None:
                logger.warning("MNEMOS_MCP_EXTRA_PATHS: ignoring %r (contains whitespace)", path)
            continue
        paths.append(path)
    return tuple(paths)


#: The replica-mode switch vocabulary (``mnemos.core.replica_mode``).
REPLICA_MODE_AUTO = "auto"
REPLICA_MODE_ON = "on"
REPLICA_MODE_OFF = "off"


def replica_mode_env() -> str:
    """Read ``MNEMOS_REPLICA_MODE``; default ``auto``. Unknown values warn
    and fall back to ``auto`` rather than failing startup.

    An explicitly empty value (``MNEMOS_REPLICA_MODE=``) also warns: it
    means the operator touched the variable but left it blank, which is
    not the same as "unset".
    """
    if "MNEMOS_REPLICA_MODE" in os.environ and not os.environ["MNEMOS_REPLICA_MODE"].strip():
        logger.warning(
            "%s is set to an empty value; falling back to %r",
            "MNEMOS_REPLICA_MODE",
            REPLICA_MODE_AUTO,
        )
    raw = (os.environ.get("MNEMOS_REPLICA_MODE") or "").strip().lower()
    if raw in {REPLICA_MODE_AUTO, REPLICA_MODE_ON, REPLICA_MODE_OFF}:
        return raw
    if raw:
        logger.warning(
            "%s=%r is not one of %s; falling back to %r",
            "MNEMOS_REPLICA_MODE",
            raw,
            (REPLICA_MODE_AUTO, REPLICA_MODE_ON, REPLICA_MODE_OFF),
            REPLICA_MODE_AUTO,
        )
    return REPLICA_MODE_AUTO


def replica_primary_url_env() -> str | None:
    """Return ``MNEMOS_PRIMARY_URL`` when set (used for ``primary_hint``)."""
    value = (os.environ.get("MNEMOS_PRIMARY_URL") or "").strip()
    return value or None


def raw_env(name: str, default: str = "") -> str:
    """Direct, single-variable ``os.environ`` read.

    This is the chokepoint `lint:env-discipline` (``.gitlab-ci.yml``)
    expects: callers that need one external environment variable's literal
    value — not a typed MNEMOS setting — go through here instead of
    reaching for ``os.environ``/``os.getenv`` themselves. Used by
    ``mnemos/tunnels`` to look up vendor-specific variables (e.g.
    ``XDG_CONFIG_HOME``, ``NGROK_AUTHTOKEN``) that describe the host/vendor
    environment rather than MNEMOS's own configuration.
    """
    return os.environ.get(name, default)


def source_intake_enabled_env() -> str:
    """Return the source-intake switch, defaulting to the disabled value."""
    return raw_env("MNEMOS_SOURCE_INTAKE_ENABLED", "off")


def agent_identity_env(name: str) -> str:
    """Return a raw agent-identity environment value, or an empty string."""
    return raw_env(name, "")


def raw_env_subset(names: tuple[str, ...]) -> dict[str, str]:
    """Return the subset of the real process environment matching ``names``.

    Same chokepoint rationale as :func:`raw_env`, for the allow-list case:
    building a minimal, filtered environment to hand to a spawned
    subprocess (see ``mnemos/tunnels/base.py:child_env``) without touching
    ``os.environ`` outside this module.
    """
    return {name: os.environ[name] for name in names if name in os.environ}


def _reset_settings_for_tests() -> None:
    """Clear the singleton and refresh compatibility dicts.

    This is intentionally not used by application code. It exists so tests can
    exercise environment/config-file overrides without process isolation.
    """
    reload_settings()


def audit_chain_enabled_flag() -> bool:
    """Return whether MNEMOS_AUDIT_CHAIN enables audit-chain writes."""
    # Deliberately read live, not cached at startup: the mode is an operator
    # switch whose documented contract is that it takes effect without a
    # restart, and a process-wide cache breaks that contract for any caller
    # that sets the variable after the settings were built.
    return _audit_chain_mode() in {"on", "required"}


def audit_chain_required_flag() -> bool:
    """Require audited mutation callers to roll back if signing fails."""
    return _audit_chain_mode() == "required"


def pinakes_lifecycle_enabled() -> bool:
    return runtime_env_bool("MNEMOS_PINAKES_LIFECYCLE_ENABLED", False) and not runtime_env_bool(
        "MNEMOS_PINAKES_LIFECYCLE_KILL_SWITCH", False
    )


def pinakes_compiled_audit_enabled() -> bool:
    return (
        pinakes_lifecycle_enabled()
        and runtime_env_bool("MNEMOS_PINAKES_COMPILED_AUDIT_ENABLED", True)
        and audit_chain_enabled_flag()
    )


def pinakes_compile_enabled() -> bool:
    """Return whether the PINAKES compile surfaces may call a model (default off)."""
    return runtime_env_bool("MNEMOS_PINAKES_COMPILE_ENABLED", False)


def pinakes_compile_model_settings() -> dict[str, Any]:
    """The PINAKES compile model endpoint and its per-run bounds.

    ``base_url`` and ``model`` name any OpenAI-compatible server (a local
    llama.cpp or vLLM, or a hosted API). Nothing is defaulted: with either
    blank the compile refuses with a clear error. The bounds cap what one
    compile call may send and ask for.
    """
    return {
        "base_url": runtime_env_value_stripped("MNEMOS_PINAKES_COMPILE_BASE_URL"),
        "model": runtime_env_value_stripped("MNEMOS_PINAKES_COMPILE_MODEL"),
        "api_key": runtime_env_value_stripped("MNEMOS_PINAKES_COMPILE_API_KEY"),
        "max_sources": max(1, runtime_env_int("MNEMOS_PINAKES_COMPILE_MAX_SOURCES", 20)),
        "max_input_chars": max(1, runtime_env_int("MNEMOS_PINAKES_COMPILE_MAX_INPUT_CHARS", 60_000)),
        "max_output_tokens": max(1, runtime_env_int("MNEMOS_PINAKES_COMPILE_MAX_OUTPUT_TOKENS", 4096)),
        "timeout_seconds": max(1.0, runtime_env_float("MNEMOS_PINAKES_COMPILE_TIMEOUT_SECONDS", 120.0)),
    }


def pinakes_compile_endpoints() -> tuple[tuple[str, str], ...]:
    """Extra compile endpoints as ``(base_url, model)`` pairs, in rotation order.

    ``MNEMOS_PINAKES_COMPILE_ENDPOINTS`` is ``url|model;url|model``. When set, compiles
    rotate across these (each call starts on the next one and falls over to the rest on
    failure); the single ``MNEMOS_PINAKES_COMPILE_BASE_URL``/``MODEL`` pair is then ignored.
    """
    raw = runtime_env_value_stripped("MNEMOS_PINAKES_COMPILE_ENDPOINTS")
    pairs: list[tuple[str, str]] = []
    for part in raw.split(";"):
        url, _sep, model = part.strip().partition("|")
        if url.strip() and model.strip():
            pairs.append((url.strip(), model.strip()))
    return tuple(pairs)


def pinakes_scheduler_settings() -> dict[str, Any]:
    """The PINAKES upkeep scheduler's namespaces, intervals and budget.

    Whether it may run at all is decided by the lifecycle flags
    (``MNEMOS_PINAKES_LIFECYCLE_ENABLED``, ``MNEMOS_MORPHEUS_SCHEDULED_ENABLED``,
    ``MNEMOS_PINAKES_LIFECYCLE_KILL_SWITCH``). An interval of 0 turns that task
    off; with no namespaces nothing runs.
    """
    raw = runtime_env_value_stripped("MNEMOS_PINAKES_SCHEDULER_NAMESPACES")
    return {
        "namespaces": tuple(dict.fromkeys(part.strip() for part in raw.split(",") if part.strip())),
        "tick_seconds": max(1.0, runtime_env_float("MNEMOS_PINAKES_SCHEDULER_TICK_SECONDS", 30.0)),
        "morpheus_interval_seconds": max(
            0.0, runtime_env_float("MNEMOS_PINAKES_SCHEDULER_MORPHEUS_INTERVAL_SECONDS", 0.0)
        ),
        "compile_interval_seconds": max(
            0.0, runtime_env_float("MNEMOS_PINAKES_SCHEDULER_COMPILE_INTERVAL_SECONDS", 0.0)
        ),
        "compile_batch": max(1, min(50, runtime_env_int("MNEMOS_PINAKES_SCHEDULER_COMPILE_BATCH", 10))),
        "daily_token_budget": max(0, runtime_env_int("MNEMOS_PINAKES_SCHEDULER_DAILY_TOKEN_BUDGET", 200_000)),
    }


def retention_enabled() -> bool:
    """Return whether retention worker is enabled."""
    return runtime_env_bool("MNEMOS_RETENTION_ENABLED", False)


def retention_sleep_seconds() -> float:
    return runtime_env_float("MNEMOS_RETENTION_SLEEP_SECONDS", 300.0)


def retention_federation_max_age_seconds() -> int:
    return runtime_env_int("MNEMOS_RETENTION_FEDERATION_MAX_AGE_SECONDS", 2592000)  # 30 days


def retention_federation_batch_size() -> int:
    return runtime_env_int("MNEMOS_RETENTION_FEDERATION_BATCH_SIZE", 1000)


def retention_webhook_max_age_seconds() -> int:
    return runtime_env_int("MNEMOS_RETENTION_WEBHOOK_MAX_AGE_SECONDS", 2592000)


def retention_webhook_batch_size() -> int:
    return runtime_env_int("MNEMOS_RETENTION_WEBHOOK_BATCH_SIZE", 1000)


def retention_nats_max_age_seconds() -> int:
    return runtime_env_int("MNEMOS_RETENTION_NATS_MAX_AGE_SECONDS", 2592000)


def retention_nats_batch_size() -> int:
    return runtime_env_int("MNEMOS_RETENTION_NATS_BATCH_SIZE", 1000)


def retention_oauth_max_age_seconds() -> int:
    return runtime_env_int("MNEMOS_RETENTION_OAUTH_MAX_AGE_SECONDS", 7776000)  # 90 days


def retention_oauth_batch_size() -> int:
    return runtime_env_int("MNEMOS_RETENTION_OAUTH_BATCH_SIZE", 1000)


def retention_agent_nonce_max_age_seconds() -> int:
    return runtime_env_int("MNEMOS_RETENTION_AGENT_NONCE_MAX_AGE_SECONDS", 900)  # 15 minutes


def retention_agent_nonce_batch_size() -> int:
    return runtime_env_int("MNEMOS_RETENTION_AGENT_NONCE_BATCH_SIZE", 1000)


def retention_intake_max_age_seconds() -> int:
    return runtime_env_int("MNEMOS_RETENTION_INTAKE_MAX_AGE_SECONDS", 7776000)  # 90 days


def retention_intake_batch_size() -> int:
    return runtime_env_int("MNEMOS_RETENTION_INTAKE_BATCH_SIZE", 1000)


# ─── Retrieval weight (V8-O07, job J1) ──────────────────────────────────────
#
# The retrieval-weight feature is OFF by default and stays off until the
# operator names it. These accessors are the ONLY place the environment is
# read for the feature (``lint:env-discipline`` routes every runtime env
# read through this module); the domain layer in
# ``mnemos/domain/retrieval_weight/`` calls them.
#
# They are read LIVE, not cached at settings-build time, for the same
# reason ``audit_chain_enabled_flag()`` is: the mode is an operator switch
# whose documented contract is that it takes effect without a restart, and
# a process-wide cache breaks that contract for a caller that sets the
# variable after the settings were built.
#
# The SETTINGS OBJECT is the one source of truth for the resolved value.
# Reading the environment again in a second place would create a second
# answer to the same question: the settings section already resolves the
# environment against ``config.toml`` with the documented precedence
# (environment wins), and a caller that read the environment directly
# would answer differently whenever the file also names the setting.


def retrieval_weight_mode() -> str:
    """Return the normalised retrieval-weight mode: ``off``/``on``/``required``.

    The value comes from the settings object, which resolves the
    environment against ``config.toml`` with the documented precedence
    (the environment wins) and normalises the accepted spellings in one
    place. The accepted spellings are the design's vocabulary -- ``off``,
    ``on`` and ``required``, case-insensitive after strip -- and nothing
    else: a boolean or integer spelling (``1``/``true``/``yes``/
    ``enabled``/...) is NOT a mode, so an operator who exports
    ``MNEMOS_RETRIEVAL_WEIGHT_ENABLED=1`` or writes ``enabled = true`` in
    the file has not named a mode, and the feature stays OFF. A stray
    boolean must not silently enable a weight-changing feature.

    An unrecognised value warns and falls back to ``off`` -- the safe
    direction, because the feature is off by default and the warning names
    the accepted values.
    """
    return get_settings().retrieval_weight.mode


def retrieval_weight_min_env() -> str:
    """The configured lowest allowed weight, as the raw decimal string."""
    return _retrieval_weight_raw("min_weight")


def retrieval_weight_max_env() -> str:
    """The configured highest allowed weight, as the raw decimal string."""
    return _retrieval_weight_raw("max_weight")


def retrieval_weight_default_env() -> str:
    """The configured default weight, as the raw decimal string."""
    return _retrieval_weight_raw("default_weight")


def retrieval_weight_step_env() -> str:
    """The configured per-transition step cap, as the raw decimal string."""
    return _retrieval_weight_raw("step")


def retrieval_weight_decay_halflife_days_env() -> str:
    """The configured evidence-freshness half-life, in days, as a string."""
    return _retrieval_weight_raw("decay_halflife_days")


def retrieval_weight_max_per_day_env() -> str:
    """The configured per-memory daily transition cap, as a string."""
    return _retrieval_weight_raw("max_per_day")


def retrieval_weight_signal_cooldown_seconds_env() -> str:
    """The configured per-subject signal cooldown, in seconds, as a string."""
    return _retrieval_weight_raw("signal_cooldown_seconds")


def _retrieval_weight_raw(name: str) -> str:
    """Return the raw configured text for one retrieval-weight setting.

    The value comes from the environment when the operator set it there
    and from ``config.toml`` otherwise. An operator who exported the
    variable but left it EMPTY has not configured it, so the file wins
    -- an empty variable must not shadow a value the file carries with
    nothing.

    Reading it here rather than in the domain layer keeps one source of
    truth: the domain parser asks this module what the environment says
    and what the file says, and it never touches the process environment
    itself.
    """
    return runtime_env_value_stripped(_RETRIEVAL_WEIGHT_ENV_NAMES[name])


_sync_compat_exports(get_settings())
