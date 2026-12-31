"""In-process embedder — pluggable backend (OpenVINO / llama-cpp-python).

Architectural decision (mem_1779334716543_f8ebd4, operator-locked 2026-05-21):
MNEMOS embedding generation is ALWAYS in-process. No HTTP dependency on
Ollama, no external llama-server, no /pantheon/v1/embeddings round-trip.

Backends:
  openvino   optimum-intel + OVModelForFeatureExtraction.
             Picks device from MNEMOS_EMBED_OV_DEVICE in order
             GPU > NPU > CPU when AUTO (default). Phase 1B (2026-05-21,
             mem_1779332109027_8b4402): Intel Xe iGPU 49.84 rec/s, Intel
             CPU 20.86 rec/s — both significantly faster than llama-cpp
             on the same hardware.
  llamacpp   llama-cpp-python with a local GGUF. Works anywhere with a
             gguf file. Phase 1B fleet results (rec/s): RTX 4500 Ada CUDA
             523.79, RTX 5060 CUDA 479.84, x86 CPU 11.06-13.65, Cix Sky1
             ARM CPU 12.20.

Backend selection:
  MNEMOS_EMBED_BACKEND=auto|openvino|llamacpp (default auto).
  auto tries openvino first (if optimum-intel + transformers importable
  + at least one OpenVINO device available), falls back to llamacpp.

Knobs:
  MNEMOS_EMBED_BACKEND       auto|openvino|llamacpp           default auto
  MNEMOS_EMBED_OV_MODEL_ID   HF model id for openvino path    default nomic-ai/nomic-embed-text-v1.5
  MNEMOS_EMBED_OV_DEVICE     OpenVINO device (AUTO|GPU|CPU|NPU)  default AUTO
  MNEMOS_EMBED_TRUST_REMOTE_CODE allow HF remote code for custom models default false
  MNEMOS_EMBED_MODEL_PATH    .gguf for llamacpp path          default: the file of the chosen model
  MNEMOS_EMBED_MODEL         bge-m3 | nomic-embed-text-v1.5 | endpoint   default bge-m3 for a new store
  MNEMOS_EMBED_N_CTX         llama_cpp n_ctx                  default 8192
  MNEMOS_EMBED_THREADS       llama_cpp n_threads              default os.cpu_count()
  MNEMOS_EMBED_GPU_LAYERS    llama_cpp n_gpu_layers           default 0
  MNEMOS_EMBED_MAX_CHARS     per-call input truncate          default 8000
  MNEMOS_EMBED_SPACE_MODEL   model whose vector space the store holds  default the primary backend's
  MNEMOS_EMBED_HTTP_URL_FALLBACK     comma-separated endpoints tried in order after the primary;
                                     an entry may end in ;max_chars=N    default none
  MNEMOS_EMBED_HTTP_CONNECT_TIMEOUT  seconds to connect, with fallbacks  default 2
  MNEMOS_EMBED_HTTP_FALLBACK_BATCH   texts per fallback request (1-8)    default 8

One process produces vectors of one space. A fallback or sidecar whose
model differs from the primary's is not used: the call returns ``[]``, the
row stays without a vector, and the backfill embeds it later.

A new store uses bge-m3 (1024 dimensions), downloaded on the first start. An
existing store keeps its width and the model of that width. See
docs/EMBEDDING_MODEL.md.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import logging
import os
import re
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from typing import Any, Iterable

from mnemos.core.embedding_identity import (
    ProducerCheck,
    VectorIdentity,
    checked_vector,
    identity_record,
    known_width,
    local_producer_can_serve,
    producer_can_serve,
    space_satisfies,
    tag_vector,
    vector_identity,
    vector_space,
    width_only_from_name,
)
from mnemos.core.config import (
    embed_backend_env,
    embed_backend_selected,
    embed_cix_max_seq_len_env,
    embed_cix_model_path_env,
    embed_cix_tokenizer_id_env,
    embed_gpu_layers_env,
    embed_http_concurrency_env,
    embed_http_connect_timeout_env,
    embed_http_fallback_batch_env,
    embed_http_model_env,
    embed_http_timeout_env,
    embed_http_url_env,
    embed_http_url_fallback_env,
    embed_hybrid_env,
    embed_max_chars_env,
    embed_model_path_env,
    embed_n_ctx_env,
    embed_npu_threshold_chars_env,
    embed_ov_device_env,
    embed_ov_model_id_env,
    embed_space_model_env,
    embed_threads_env,
    embed_trust_remote_code_env,
    explicit_embedding_dim,
    resolve_openvino_device,
    store_claim_reader,
    store_embedding_space,
    database_width,
)

# Replica-mode item 5 (operator decision 2026-11-21/22): the CANONICAL
# replica predicate from mnemos.core.replica_mode, imported explicitly at
# module level (same pattern as lifecycle.py) and read LIVE at every
# embedder decision point — there is no cached/private replica flag, so a
# promotion observed by a health probe is honoured without rebuilding the
# embedder. On a replica the embedder is HTTP-only (the shared client the
# primary uses); a missing/dead endpoint returns [] => lexical degrade
# with the embedding_degraded flag, never a per-host local model.
from mnemos.core.replica_mode import is_replica
from mnemos.core.safe_http import PROVIDER_POLICY, read_bounded_json

logger = logging.getLogger(__name__)

DEFAULT_BACKEND = "auto"
DEFAULT_CIX_MODEL_PATH = "/opt/mnemos/models/bge-small-zh-v1.5_256.cix"
DEFAULT_CIX_TOKENIZER_ID = "BAAI/bge-small-zh-v1.5"
DEFAULT_CIX_MAX_SEQ_LEN = 256
DEFAULT_HYBRID = False
DEFAULT_NPU_THRESHOLD_CHARS = 1000  # ~256 tokens at 4 chars/token
# HTTP backend (mem_1779334716543_f8ebd4 EXCEPTION clause 2026-05-23):
# A llama.cpp endpoint is the sanctioned HTTP embed backend.
# The previous default pointed at a host that no longer exists, so the
# default is now empty: set MNEMOS_EMBED_HTTP_URL (and optionally
# MNEMOS_EMBED_HTTP_URL_FALLBACK) to a trusted endpoint you configure.
# The same memo forbids ollama or any other HTTP embed provider; a trusted
# llama-server endpoint is the sole exception. Must circuit-break + fall
# through to llamacpp on >30s outage.
DEFAULT_HTTP_URL = ""
DEFAULT_HTTP_URL_FALLBACK = ""
DEFAULT_HTTP_MODEL = "bge-m3"
DEFAULT_HTTP_TIMEOUT = 30.0
DEFAULT_HTTP_CB_THRESHOLD = 5  # consecutive failures before opening breaker
DEFAULT_HTTP_CB_COOLDOWN = 30.0  # seconds breaker stays open before half-open probe
# bge-base-en-v1.5: 768-dim, standard BERT-base, fully OpenVINO-supported.
# Schema provisioning sizes the vector column from MNEMOS_EMBEDDING_DIM.
# Nomic uses a custom nomic_bert arch that optimum-intel's OV exporter
# does not natively support, so we use BGE for the OV path. Operators
# who need to preserve the nomic vector space should set
# MNEMOS_EMBED_BACKEND=llamacpp.
DEFAULT_OV_MODEL_ID = "BAAI/bge-base-en-v1.5"
DEFAULT_OV_DEVICE = "AUTO"
DEFAULT_N_CTX = 8192
DEFAULT_N_GPU_LAYERS = 0
DEFAULT_N_THREADS = max(1, os.cpu_count() or 4)
DEFAULT_MAX_TEXT_CHARS = 8000


class _OpenVINOBackend:
    """OpenVINO + optimum-intel embedding backend.

    Loads BERT-family model on first .embed() call. CLS-pooled
    last_hidden_state is L2-normalized to match the nomic convention.
    """

    def __init__(self, model_id: str, device: str, max_chars: int, trust_remote_code: bool) -> None:
        self.model_id = model_id
        self.device = device
        self.max_chars = max_chars
        self.trust_remote_code = trust_remote_code
        self._model = None
        self._tokenizer = None
        self._embed_dim: int | None = None
        self._resolved_device: str | None = None
        self._numpy = None  # type: ignore[assignment]

    def _load_sync(self) -> None:
        if self._model is not None:
            return
        import openvino as ov  # noqa: F401  (validate import early)
        from optimum.intel import OVModelForFeatureExtraction
        from transformers import AutoTokenizer
        import numpy as np

        core = ov.Core()
        available = core.available_devices
        resolved = resolve_openvino_device(self.device, available)
        if resolved is None:
            raise RuntimeError(f"OpenVINO device {self.device!r} cannot be used; available: {available}")
        self._resolved_device = resolved
        logger.info(
            "[EMBED][ov] loading model_id=%s device=%s (available=%s)",
            self.model_id,
            resolved,
            available,
        )
        if self.trust_remote_code:
            logger.warning("[EMBED][ov] trusting remote model code for model_id=%s", self.model_id)
        self._tokenizer = AutoTokenizer.from_pretrained(
            self.model_id,
            trust_remote_code=self.trust_remote_code,
        )
        # Detect pre-exported local OpenVINO IR directory (export=False),
        # otherwise fall back to HF export path (export=True).
        _is_local_ir = os.path.isdir(self.model_id) and os.path.isfile(
            os.path.join(self.model_id, "openvino_model.xml")
        )
        self._model = OVModelForFeatureExtraction.from_pretrained(
            self.model_id,
            export=not _is_local_ir,
            device=resolved,
            trust_remote_code=self.trust_remote_code,
        )
        self._numpy = np
        # Warmup + dim probe
        warm = self._embed_sync("warmup")
        self._embed_dim = len(warm) if warm else None
        logger.info("[EMBED][ov] loaded; embed_dim=%s", self._embed_dim)

    def _embed_sync(self, text: str) -> list[float]:
        truncated = (text or "")[: self.max_chars]
        if not truncated.strip():
            return []
        np = self._numpy
        inputs = self._tokenizer(truncated, return_tensors="pt", truncation=True, max_length=512, padding=True)
        out = self._model(**inputs)
        last = out.last_hidden_state.detach().cpu().numpy()
        vec = last[0, 0, :]  # CLS pooling
        norm = np.linalg.norm(vec)
        if norm > 0:
            vec = vec / norm
        return vec.tolist()

    @property
    def loaded(self) -> bool:
        return self._model is not None

    @property
    def embed_dim(self) -> int | None:
        return self._embed_dim

    @property
    def resolved_device(self) -> str | None:
        return self._resolved_device


class _LlamaCppBackend:
    """llama-cpp-python embedding backend (GGUF, CPU/CUDA)."""

    def __init__(
        self,
        model_path: str,
        n_ctx: int,
        n_threads: int,
        n_gpu_layers: int,
        max_chars: int,
    ) -> None:
        self.model_path = model_path
        self.n_ctx = n_ctx
        self.n_threads = n_threads
        self.n_gpu_layers = n_gpu_layers
        self.max_chars = max_chars
        self._llm = None
        self._embed_dim: int | None = None

    def _load_sync(self) -> None:
        if self._llm is not None:
            return
        path = Path(self.model_path)
        if not path.is_file():
            raise FileNotFoundError(
                f"GGUF model not found at {self.model_path}. Set "
                "MNEMOS_EMBED_MODEL_PATH, or let the server download it "
                "(MNEMOS_EMBED_MODEL_AUTOFETCH)."
            )
        from llama_cpp import Llama

        logger.info(
            "[EMBED][llamacpp] loading model=%s n_ctx=%d threads=%d gpu_layers=%d",
            self.model_path,
            self.n_ctx,
            self.n_threads,
            self.n_gpu_layers,
        )
        llm = Llama(
            model_path=str(path),
            n_ctx=self.n_ctx,
            n_threads=self.n_threads,
            embedding=True,
            n_gpu_layers=self.n_gpu_layers,
            verbose=False,
        )
        try:
            warmup = llm.create_embedding("warmup")
            self._embed_dim = len(checked_vector(warmup["data"][0]["embedding"]))
        except Exception:
            llm.close()
            raise
        self._llm = llm
        logger.info("[EMBED][llamacpp] loaded; embed_dim=%d", self._embed_dim)

    def _close_sync(self) -> None:
        """Release the model while retaining its measured width."""
        llm, self._llm = self._llm, None
        if llm is not None:
            llm.close()

    def _embed_sync(self, text: str) -> list[float]:
        truncated = (text or "")[: self.max_chars]
        if not truncated.strip():
            return []
        r = self._llm.create_embedding(truncated)
        vec = list(r["data"][0]["embedding"])
        # L2-normalize to match the nomic/bge convention (see
        # _OpenVINOBackend / _CixNpuBackend, which already do this).
        # Without it, raw llama.cpp embeddings have arbitrary magnitude,
        # so a Euclidean distance computed against them is nowhere near
        # the [0, 2] range score_to_similarity()'s euclidean_unit metric
        # assumes for unit vectors -- every result silently clamps to a
        # similarity of 0.0 and gets floor-filtered, with no exception
        # anywhere in the stack (found 2026-07-10 debugging an edge host/
        # an edge host semantic search returning 0 rows despite embeddings
        # being generated and stored correctly).
        norm = sum(x * x for x in vec) ** 0.5
        if norm > 0:
            vec = [x / norm for x in vec]
        return vec

    @property
    def loaded(self) -> bool:
        return self._llm is not None

    @property
    def embed_dim(self) -> int | None:
        return self._embed_dim


class _CixNpuBackend:
    """Cix Sky1 Zhouyi V3 NPU backend via libnoe.

    Loads a precompiled .cix model on first .embed() call. The .cix file is
    a Compass NN Compiler IR + weights blob built from an ONNX source via
    the Arm-China Compass_MiniPkg toolchain (proprietary, x86 Linux only —
    see https://aijishu.com/a/1060000000215443). Available only on hosts
    that present /dev/aipu + libnoe Python wheel (an ARM edge host Sky1).

    Model conventions follow Arm-China Compass Whisper / ai_model_hub:
    fixed input shape, INT8-quantized weights, tokenizer matches the ONNX
    source. Max sequence length is baked at compile time (default 256
    tokens for BGE-style embedders) — call sites that exceed this should
    fall back to the OpenVINO/llama-cpp backend (see hybrid routing).
    """

    def __init__(
        self,
        model_path: str,
        tokenizer_id: str,
        max_seq_len: int,
        max_chars: int,
        trust_remote_code: bool,
    ) -> None:
        self.model_path = model_path
        self.tokenizer_id = tokenizer_id
        self.max_seq_len = max_seq_len
        self.max_chars = max_chars
        self.trust_remote_code = trust_remote_code
        self._engine = None
        self._tokenizer = None
        self._embed_dim: int | None = None

    def _load_sync(self) -> None:
        if self._engine is not None:
            return
        path = Path(self.model_path)
        if not path.exists():
            raise FileNotFoundError(
                f"Cix NPU .cix model not found at {self.model_path}. "
                "Compile via Compass_MiniPkg (Arm-China NN Compiler, x86 Linux) "
                "or set MNEMOS_EMBED_CIX_MODEL_PATH to a prebuilt .cix file."
            )
        if not Path("/dev/aipu").exists():
            raise RuntimeError(
                "Cix NPU device /dev/aipu not present. Driver not loaded or "
                "wrong kernel (LTS 6.18.26-cix-sky1-lts known good; NEXT 7.0.9 "
                "blocked by missing fwnode genpd patch — see "
                "mem_1779346076558_e5672e)."
            )
        from libnoe import NPU  # type: ignore[import-not-found]
        from transformers import AutoTokenizer

        logger.info(
            "[EMBED][cix-npu] loading model=%s tokenizer=%s max_seq=%d",
            self.model_path,
            self.tokenizer_id,
            self.max_seq_len,
        )
        if self.trust_remote_code:
            logger.warning("[EMBED][cix-npu] trusting remote tokenizer code for tokenizer=%s", self.tokenizer_id)
        self._tokenizer = AutoTokenizer.from_pretrained(
            self.tokenizer_id,
            trust_remote_code=self.trust_remote_code,
        )
        self._engine = NPU()
        self._engine.load_graph(str(path))
        # The .cix advertises its output dim via libnoe descriptors; warmup
        # exercises the path + captures the dim for sanity checks.
        warm = self._embed_sync("warmup")
        self._embed_dim = len(warm) if warm else None
        logger.info("[EMBED][cix-npu] loaded; embed_dim=%s", self._embed_dim)

    def _embed_sync(self, text: str) -> list[float]:
        truncated = (text or "")[: self.max_chars]
        if not truncated.strip():
            return []
        import numpy as np

        enc = self._tokenizer(
            truncated,
            return_tensors="np",
            padding="max_length",
            truncation=True,
            max_length=self.max_seq_len,
        )
        inputs = [
            enc["input_ids"].astype(np.int32),
            enc["attention_mask"].astype(np.int32),
            enc["token_type_ids"].astype(np.int32),
        ]
        # libnoe returns a list of output tensors; convention from Arm-China
        # ai_model_hub inference_npu.py: the second tensor [1] is the
        # pooled embedding for BGE-family models.
        outputs = self._engine.forward(inputs)
        if len(outputs) > 1:
            vec = np.asarray(outputs[1]).reshape(-1)
        else:
            vec = np.asarray(outputs[0]).reshape(-1)
        # L2-normalize to match nomic/bge convention
        n = float(np.linalg.norm(vec))
        if n > 0:
            vec = vec / n
        return [float(x) for x in vec.tolist()]

    @property
    def loaded(self) -> bool:
        return self._engine is not None

    @property
    def embed_dim(self) -> int | None:
        return self._embed_dim


def _provider_body_limit():
    """:data:`PROVIDER_POLICY`'s body bound for one provider answer.

    The provider client streams, and the bound is applied as the body is
    decoded, so a provider that answers with a compressed body cannot
    expand past the cap and a multi-GB answer never lands in memory.
    """
    return PROVIDER_POLICY.body_limit(decoded=True)


def _endpoint_origin(url: str) -> str:
    from urllib.parse import urlsplit

    if not url:
        return ""
    try:
        parsed = urlsplit(url)
        host = parsed.hostname
        if not host or parsed.scheme not in ("http", "https"):
            return "(invalid endpoint)"
        if ":" in host:
            host = f"[{host}]"
        port = f":{parsed.port}" if parsed.port is not None else ""
        return f"{parsed.scheme}://{host}{port}"
    except ValueError:
        return "(invalid endpoint)"


@dataclass(frozen=True)
class HttpFallbackEntry:
    """One endpoint of ``MNEMOS_EMBED_HTTP_URL_FALLBACK``."""

    url: str
    #: Longest text the endpoint takes; ``None`` for no limit of its own.
    max_chars: int | None = None


def parse_http_fallbacks(raw: str | None, *, primary: str = "") -> list[HttpFallbackEntry]:
    """Parse the fallback list, in order.

    Entries are separated by commas. A comma counts as a separator only
    when another ``http(s)://`` URL follows, so one URL that contains a
    comma is still one URL. Repeats, and entries equal to ``primary``, are
    dropped. An entry whose option is not understood is skipped with a
    warning, not used without its limit.
    """
    entries: list[HttpFallbackEntry] = []
    seen = {primary}
    for position, item in enumerate(re.split(r",\s*(?=https?://)", (raw or "").strip()), start=1):
        url, option = item.strip().rstrip(","), ""
        # Only a trailing ``;name=value`` is an option; any other ``;`` is part of the URL.
        match = re.fullmatch(r"(.+);\s*([A-Za-z_]+\s*=[^/?&;]*)", url)
        if match:
            url, option = match.groups()
        limit: int | None = None
        if option:
            name, _, value = option.partition("=")
            if name.strip().lower() != "max_chars" or not value.strip().isdecimal() or int(value) < 1:
                logger.warning(
                    "[EMBED][http] MNEMOS_EMBED_HTTP_URL_FALLBACK entry %d has an option that is not "
                    "max_chars=<positive number>; the entry is not used",
                    position,
                )
                continue
            limit = int(value)
        url = url.strip()
        if not url or url in seen:
            continue
        seen.add(url)
        entries.append(HttpFallbackEntry(url, limit))
    return entries


class _HttpBackend:
    """OpenAI-compatible /v1/embeddings HTTP backend.

    Operator-locked decision (mem_1779334716543_f8ebd4 EXCEPTION clause
    2026-05-23) restricts this backend to a trusted llama-server endpoint
    (an OpenAI-compatible ``/v1/embeddings`` URL). The previous default
    pointed at a host that no longer exists, so no endpoint is hardcoded
    here — set MNEMOS_EMBED_HTTP_URL to the endpoint you configure.
    ollama at any host remains forbidden — the 2026-05-21 90-day silent-stall
    incident was caused by a stale podman-compose service alias and this
    backend MUST guard against the same failure mode.

    Defenses:
      * Per-call timeout (DEFAULT_HTTP_TIMEOUT, 30s).
      * Consecutive-failure circuit breaker (DEFAULT_HTTP_CB_THRESHOLD,
        5 failures → open for DEFAULT_HTTP_CB_COOLDOWN, 30s).
      * Caller-side fall-through: HybridHttpEmbedder wraps this with an
        in-process llama-cpp fallback so embedder.embed_text never
        returns silently-stale.
      * Per-call latency + status logging so /v1/admin/embed_stats can
        surface degradation within minutes (vs the original 90 days).
    """

    def __init__(
        self,
        url: str,
        model: str,
        timeout: float,
        max_chars: int,
        cb_threshold: int = DEFAULT_HTTP_CB_THRESHOLD,
        cb_cooldown: float = DEFAULT_HTTP_CB_COOLDOWN,
        connect_timeout: float | None = None,
        text_limit: int | None = None,
        expected_width: int | None = None,
        producer: ProducerCheck | None = None,
    ) -> None:
        self.url = url
        #: The model and width every answer must have, shared by the endpoints of one embedder.
        self.producer = producer or ProducerCheck(model, width=expected_width)
        #: Seconds to open a connection; ``None`` leaves ``timeout`` in charge.
        self.connect_timeout = connect_timeout
        #: Longest text this endpoint is sent; ``None`` for no limit.
        self.text_limit = text_limit
        self._refusal_logged = False
        self.model = model
        self.timeout = timeout
        self.max_chars = max_chars
        self._cb_threshold = cb_threshold
        self._cb_cooldown = cb_cooldown
        self._consecutive_failures = 0
        self._breaker_opened_at: float | None = None
        self._breaker_probe_in_flight = False
        # Non-reentrant lock over circuit-breaker state (Lock, not RLock:
        # _breaker_open, _record_success and _record_failure never call each
        # other; mirrors Reranker). These methods mutate _breaker_opened_at,
        # _breaker_probe_in_flight and _consecutive_failures together; the
        # half-open "claim the slot" transition must be atomic so exactly one
        # concurrent caller probes. A threading Lock is used (not
        # asyncio.Lock) because the backend is shared across worker threads
        # and the request path; the critical sections are pure CPU work with
        # no await inside, so holding it across them does not block the
        # event loop.
        self._breaker_lock = Lock()
        self._embed_dim: int | None = None
        self._client = None  # lazy httpx.AsyncClient
        self._disabled_logged = False

    def _log_disabled(self) -> None:
        """Report an unconfigured HTTP backend once.

        Without this the empty-URL guard returned ``[]`` silently on every
        call, which is indistinguishable from a genuine embed failure. The
        INFO line names the env var the operator has to set, so a
        misconfigured deployment is diagnosable from the log alone instead
        of from empty vectors.
        """
        if not self._disabled_logged:
            logger.info(
                "[EMBED][http] backend disabled: no URL configured (set "
                "MNEMOS_EMBED_HTTP_URL, or MNEMOS_EMBED_HTTP_URL_FALLBACK for "
                "the fallback backend); returning empty embeddings so the "
                "caller falls through to the local backend"
            )
            self._disabled_logged = True

    def _disabled(self, result: list[list[float]]) -> list[list[float]]:
        """Log the disabled-backend notice once and pass ``result`` through."""
        self._log_disabled()
        return result

    def _build_client_sync(self) -> None:
        if self._client is not None:
            return
        # Defense in depth: embed_async, embed_batch_async, and _load_sync
        # all guard ``if not self.url`` before calling here, so this should
        # never fire in practice. Belt and braces so a future caller that
        # forgets the outer guard cannot silently build an httpx client
        # with an empty base URL.
        if not self.url:
            return
        from mnemos.core.safe_http import make_provider_client

        # ``self.url`` is operator configuration (MNEMOS_EMBED_HTTP_URL),
        # not request data, so the provider policy applies rather than
        # the peer fence: no URL validation or DNS pin, and the response
        # body is read under PROVIDER_POLICY's byte bound.
        timeout: Any = self.timeout
        if self.connect_timeout is not None:
            import httpx

            timeout = httpx.Timeout(self.timeout, connect=min(self.connect_timeout, self.timeout))
        self._client = make_provider_client(timeout=timeout)
        logger.info(
            "[EMBED][http] backend ready: url=%s model=%s timeout=%.1fs",
            _endpoint_origin(self.url),
            self.model,
            self.timeout,
        )

    def _load_sync(self) -> None:
        # No model file to load; just instantiate the client. Dim is
        # discovered on the first successful embed call.
        #
        # An unconfigured backend must NOT build a client: `loaded` is
        # derived from `_client is not None`, so instantiating one would
        # report the backend as ready and make callers skip the local
        # fall-through, leaving them with empty embeddings and no signal.
        #
        # =====================================================================
        # PUBLIC-CALL-SITE EMPTY-URL GUARD. MUST run before any client
        # construction. The INFO line fires exactly once via the
        # ``_disabled_logged`` flag; subsequent calls skip the log. The
        # empty fallback (``MNEMOS_EMBED_HTTP_URL_FALLBACK``) is already
        # skipped at the HybridHttpEmbedder construction site, so only the
        # primary needs this guard. This guard is the FIRST line of
        # defence at the public call site — the defense-in-depth
        # check in _build_client_sync() below is a belt-and-braces
        # backup, NOT a substitute for this guard.
        # =====================================================================
        if not self.url:
            self._log_disabled()
            return
        self._build_client_sync()

    @property
    def loaded(self) -> bool:
        return self._client is not None

    @property
    def is_disabled(self) -> bool:
        """True iff the HTTP backend has no URL configured.

        Distinct from ``not loaded`` — a backend can be unconfigured (URL
        empty) before ``_load_sync()`` has been called. Callers that want
        to avoid even logging the disabled-notice (e.g. health probes) can
        check this without triggering ``_log_disabled``.
        """
        return not self.url

    @property
    def embed_dim(self) -> int | None:
        return self._embed_dim

    def accepts(self, text: str) -> bool:
        """Whether ``text`` is within this endpoint's own length limit."""
        return self.text_limit is None or len(text) <= self.text_limit

    @property
    def expected_width(self) -> int | None:
        """The width every answer must have; ``None`` accepts the first one seen."""
        return self.producer.width

    def _accepted(self, data: Any, embeddings: list[Any]) -> list[Any]:
        """The vectors of one answer, checked as a whole and tagged with their model.

        Raises ``ValueError`` when the endpoint serves another model or any
        vector cannot be stored. An empty list is a text the endpoint did not
        embed; an answer with no vector at all is refused. Nothing is
        remembered from a refused answer.
        """
        answered = data.get("model") if isinstance(data, dict) else None
        try:
            identity = self.producer.check(answered)
            vectors: list[Any] = [
                [] if isinstance(item, list) and not item else checked_vector(item) for item in embeddings
            ]
            widths = {len(vector) for vector in vectors if vector}
            if not widths:
                raise ValueError("the endpoint returned no vector")
            if any(vector and identity_record(vector, identity) is None for vector in vectors):
                raise ValueError("the model record of its vectors cannot be stored")
            stated_width = known_width(answered) if width_only_from_name(answered) else None
            expected = self.expected_width or stated_width or min(widths)
            if widths != {expected}:
                raise ValueError(
                    f"the endpoint returned {', '.join(map(str, sorted(widths)))} dimensions "
                    f"where {expected} are expected"
                )
            if self.expected_width is None:
                self.producer.check_width(answered, identity.model, expected)
        except ValueError as exc:
            if not self._refusal_logged:
                self._refusal_logged = True
                logger.error("[EMBED][http] %s: %s; its vectors are not used", _endpoint_origin(self.url), exc)
            raise
        self.producer.settle(answered, identity, expected)
        if self._embed_dim is None:
            self._embed_dim = expected
            logger.info("[EMBED][http] embed_dim=%d (discovered)", expected)
        return [tag_vector(vector, identity) if vector else [] for vector in vectors]

    def _breaker_open(self) -> bool:
        """Return True iff breaker is currently open (block calls).

        All reads and the half-open slot claim happen under ``_breaker_lock``
        so that concurrent callers see a consistent state and exactly one of
        them claims the probe slot.
        """
        import time as _t

        with self._breaker_lock:
            if self._breaker_opened_at is None:
                return False
            if self._breaker_probe_in_flight:
                return True
            if _t.monotonic() - self._breaker_opened_at >= self._cb_cooldown:
                # Claim the half-open slot before returning so other callers
                # continue to see the breaker as open until this probe completes.
                self._breaker_probe_in_flight = True
                logger.info("[EMBED][http] circuit breaker half-open; probing %s", _endpoint_origin(self.url))
                return False
            return True

    def _record_success(self) -> None:
        with self._breaker_lock:
            self._consecutive_failures = 0
            self._breaker_opened_at = None
            self._breaker_probe_in_flight = False

    def _record_failure(self, *, probe_only: bool = False) -> None:
        import time as _t

        with self._breaker_lock:
            if self._breaker_probe_in_flight:
                self._breaker_probe_in_flight = False
                self._consecutive_failures = self._cb_threshold
                self._breaker_opened_at = _t.monotonic()
                logger.warning(
                    "[EMBED][http] circuit breaker OPEN after probe failure; cooling down %.1fs (url=%s)",
                    self._cb_cooldown,
                    _endpoint_origin(self.url),
                )
                return
            if probe_only:
                return
            self._consecutive_failures += 1
            if self._consecutive_failures >= self._cb_threshold and self._breaker_opened_at is None:
                self._breaker_opened_at = _t.monotonic()
                logger.warning(
                    "[EMBED][http] circuit breaker OPEN after %d consecutive failures; cooling down %.1fs (url=%s)",
                    self._consecutive_failures,
                    self._cb_cooldown,
                    _endpoint_origin(self.url),
                )

    async def embed_async(self, text: str) -> list[float]:
        """Async embed; respects breaker. Returns [] on failure (caller falls
        through to the wrapping HybridHttpEmbedder's local backend).

        Short-circuit order (cheapest first):

        1. ``not text`` → return ``[]`` (no work to do).
        2. ``if not self.url`` (the public-call-site guard; see the
           inline block at the top of this method) → log once at INFO
           that ``MNEMOS_EMBED_HTTP_URL`` is unset and return ``[]``.
           Without this guard, every call would build an httpx client
           with an empty base URL and POST to it, generating a
           continuous stream of connect-failure warnings until the
           circuit breaker opened. This short-circuit is the
           **public call site** guard: it fires BEFORE any client
           construction, BEFORE any breaker accounting, and BEFORE any
           network I/O. Verified by
           ``tests/test_inprocess_embedder.py::test_http_embed_async_short_circuits_before_httpx_post``.
        3. ``self._breaker_open()`` → return ``[]`` (transient outage).
        """
        if not text or not text.strip():
            return []
        # Public-call-site empty-URL guard. MUST run before any client
        # construction, before any breaker accounting, and before any
        # network I/O. The ``_disabled_logged`` flag makes the INFO line
        # fire exactly once; subsequent calls skip the log. The empty
        # fallback (``MNEMOS_EMBED_HTTP_URL_FALLBACK``) is already skipped
        # at the HybridHttpEmbedder construction site, so only the primary
        # needs this guard.
        if not self.url:
            self._log_disabled()
            return []
        if self._client is None:
            self._build_client_sync()
        if self._breaker_open():
            return []
        truncated = text[: self.max_chars]
        import time as _t

        t0 = _t.monotonic()
        try:
            async with self._client.stream(
                "POST",
                self.url,
                json={"model": self.model, "input": truncated},
            ) as response:
                dt_ms = (_t.monotonic() - t0) * 1000.0
                if response.status_code != 200:
                    logger.warning(
                        "[EMBED][http] status=%d latency_ms=%.1f url=%s",
                        response.status_code,
                        dt_ms,
                        _endpoint_origin(self.url),
                    )
                    self._record_failure()
                    return []
                data = await read_bounded_json(response, _provider_body_limit())
            rows = data["data"]
            if not isinstance(rows, list) or len(rows) != 1:
                raise ValueError("Invalid embedding count")
            index = rows[0].get("index", 0)
            if type(index) is not int or index != 0:
                raise ValueError("Invalid embedding index")
            vec = self._accepted(data, [rows[0]["embedding"]])[0]
            self._record_success()
            logger.debug("[EMBED][http] ok latency_ms=%.1f dim=%d", dt_ms, len(vec))
            return vec
        except asyncio.CancelledError:
            self._record_failure(probe_only=True)
            raise
        except Exception as exc:
            dt_ms = (_t.monotonic() - t0) * 1000.0
            logger.warning(
                "[EMBED][http] exception=%s latency_ms=%.1f url=%s",
                type(exc).__name__,
                dt_ms,
                _endpoint_origin(self.url),
            )
            self._record_failure()
            return []

    async def embed_batch_async(self, texts: list[str]) -> list[list[float]]:
        """Batch embed; one POST per call with `input` as a list. Returns
        per-text [] on partial failure modes (length mismatch).

        Short-circuit order (cheapest first):

        1. No nonempty inputs → return ``[[] for _ in texts]`` (no work to do).
        2. ``if not self.url`` (the public-call-site guard; see the
           inline block at the top of this method) → log once at INFO
           that ``MNEMOS_EMBED_HTTP_URL`` is unset and return per-text ``[]``.
           Without this guard, every call would build an httpx client
           with an empty base URL and POST to it, generating a
           continuous stream of connect-failure warnings until the
           circuit breaker opened. This short-circuit is the
           **public call site** guard: it fires BEFORE any client
           construction, BEFORE any breaker accounting, and BEFORE any
           network I/O. Verified by
           ``tests/test_inprocess_embedder.py::test_http_embed_batch_async_short_circuits_before_httpx_post``.
        3. ``self._breaker_open()`` → return ``[[] for _ in texts]``
           (transient outage).
        """
        cleaned = [(t or "")[: self.max_chars] for t in texts]
        nonempty = [c for c in cleaned if c.strip()]
        if not nonempty:
            return [[] for _ in texts]
        # Public-call-site empty-URL guard. MUST run before any client
        # construction, before any breaker accounting, and before any
        # network I/O. The ``_disabled_logged`` flag makes the INFO line
        # fire exactly once; subsequent calls skip the log. The empty
        # fallback (``MNEMOS_EMBED_HTTP_URL_FALLBACK``) is already skipped
        # at the HybridHttpEmbedder construction site, so only the primary
        # needs this guard.
        if not self.url:
            self._log_disabled()
            return [[] for _ in texts]
        if self._client is None:
            self._build_client_sync()
        if self._breaker_open():
            return [[] for _ in texts]
        import time as _t

        t0 = _t.monotonic()
        try:
            async with self._client.stream(
                "POST",
                self.url,
                json={"model": self.model, "input": cleaned},
            ) as response:
                dt_ms = (_t.monotonic() - t0) * 1000.0
                if response.status_code != 200:
                    logger.warning(
                        "[EMBED][http] batch status=%d count=%d latency_ms=%.1f",
                        response.status_code,
                        len(cleaned),
                        dt_ms,
                    )
                    self._record_failure()
                    return [[] for _ in texts]
                data = await read_bounded_json(response, _provider_body_limit())
            rows = data["data"]
            if not isinstance(rows, list) or len(rows) != len(texts):
                raise ValueError("Invalid embedding count")
            indexed = any("index" in row for row in rows)
            vecs: list[list[float]] = [[] for _ in texts]
            seen: set[int] = set()
            for position, row in enumerate(rows):
                index = row["index"] if indexed else position
                if type(index) is not int or not 0 <= index < len(texts) or index in seen:
                    raise ValueError("Invalid embedding index")
                seen.add(index)
                if not isinstance(row["embedding"], list):
                    raise ValueError("Invalid embedding vector")
                vecs[index] = row["embedding"]
            vecs = self._accepted(data, vecs)
            self._record_success()
            logger.info(
                "[EMBED][http] batch ok count=%d latency_ms=%.1f rate=%.1f emb/s",
                len(vecs),
                dt_ms,
                len(vecs) / max(0.001, dt_ms / 1000.0),
            )
            return vecs
        except asyncio.CancelledError:
            self._record_failure(probe_only=True)
            raise
        except Exception as exc:
            dt_ms = (_t.monotonic() - t0) * 1000.0
            logger.warning(
                "[EMBED][http] batch exception=%s count=%d latency_ms=%.1f",
                type(exc).__name__,
                len(cleaned),
                dt_ms,
            )
            self._record_failure()
            return [[] for _ in texts]


#: The backends that can name their model (see :func:`backend_vector_identity`).
_BACKEND_CLASSES = (_HttpBackend, _LlamaCppBackend, _OpenVINOBackend, _CixNpuBackend)


def _cix_npu_available() -> bool:
    """Whether the CIX NPU is usable on this host (device, library and model)."""
    return embed_backend_selected("auto")[0] == "cix-npu"


def _select_backend(requested: str) -> tuple[str, str]:
    """Resolve the backend choice; returns ``(backend_name, reason)``.

    The decision is :func:`mnemos.core.config.embed_backend_selected`, the
    same one startup, the download and the federation fingerprint use.

    When MNEMOS_EMBED_HYBRID=true, cix-npu + (openvino|llamacpp) wrap into a
    HybridEmbedder that routes short inputs (<= MNEMOS_EMBED_NPU_THRESHOLD_CHARS,
    default 1000) to the NPU and longer ones to the fallback backend, so the NPU's
    fixed max-seq-len doesn't silently truncate.
    """
    return embed_backend_selected(requested)


def _file_label(path: Any) -> str | None:
    """The file or directory name of a local model, never its host path."""
    text = str(path or "").replace("\\", "/").rstrip("/")
    return text.rsplit("/", 1)[-1] or None


def backend_vector_identity(backend: Any) -> VectorIdentity | None:
    """Which model a backend's vectors come from, or ``None`` when not known.

    HTTP: the configured model, with the version its endpoint states. In-process models: the
    model's file name (a hub id is kept as written). The version is the
    one the model file states; none of these backends reports another.
    """
    if isinstance(backend, _HttpBackend):
        return backend.producer.identity
    elif isinstance(backend, _LlamaCppBackend):
        model = _file_label(backend.model_path)
        metadata = getattr(backend._llm, "metadata", None)
        version = metadata.get("general.version") if isinstance(metadata, dict) else None
    elif isinstance(backend, _OpenVINOBackend):
        model_id = str(backend.model_id or "")
        model = _file_label(model_id) if os.path.isdir(model_id) else model_id
        version = None
    elif isinstance(backend, _CixNpuBackend):
        model, version = _file_label(backend.model_path), None
    else:
        return None
    if not isinstance(model, str) or not model.strip():
        return None
    return VectorIdentity(model=model.strip(), model_version=version if isinstance(version, str) else None)


def _tagged(vector: Any, backend: Any) -> Any:
    """``vector`` carrying the identity of the backend that produced it.

    An endpoint's vectors are tagged with the identity of their own answer already.
    """
    if not vector or vector_identity(vector) is not None:
        return vector
    return tag_vector(vector, backend_vector_identity(backend))


class InProcessEmbedder:
    """Process-resident embedder with pluggable backend (openvino|llamacpp).

    Lazy-loads on first .embed() call so the import is cheap. The
    underlying backend is NOT reentrant in either implementation
    (llama_cpp.Llama nor optimum-intel forward), so all calls serialize
    through an asyncio.Lock and run on the default executor.

    The ``backend`` argument (or MNEMOS_EMBED_BACKEND env) picks the
    runtime: ``openvino`` for optimum-intel, ``llamacpp`` for GGUF, or
    ``auto`` to try openvino first and fall back to llamacpp.
    """

    def __init__(
        self,
        backend: str | None = None,
        # openvino knobs
        ov_model_id: str | None = None,
        ov_device: str | None = None,
        # llamacpp knobs
        model_path: str | None = None,
        n_ctx: int | None = None,
        n_threads: int | None = None,
        n_gpu_layers: int | None = None,
        # cix-npu knobs
        cix_model_path: str | None = None,
        cix_tokenizer_id: str | None = None,
        cix_max_seq_len: int | None = None,
        # http knobs (mem_1779334716543_f8ebd4 EXCEPTION clause 2026-05-23)
        http_url: str | None = None,
        http_url_fallback: str | None = None,
        http_model: str | None = None,
        http_timeout: float | None = None,
        http_concurrency: int | None = None,
        # hybrid knobs
        hybrid: bool | None = None,
        npu_threshold_chars: int | None = None,
        # shared
        max_text_chars: int | None = None,
        trust_remote_code: bool | None = None,
    ) -> None:
        requested = backend or embed_backend_env()
        self.backend_choice = requested

        self.ov_model_id = ov_model_id or embed_ov_model_id_env()
        self.ov_device = (ov_device or embed_ov_device_env()).upper()
        self.trust_remote_code = trust_remote_code if trust_remote_code is not None else embed_trust_remote_code_env()

        self.model_path = embed_model_path_env() if model_path is None else model_path
        self.cix_model_path = cix_model_path or embed_cix_model_path_env()
        self.cix_tokenizer_id = cix_tokenizer_id or embed_cix_tokenizer_id_env()
        self.cix_max_seq_len = int(cix_max_seq_len if cix_max_seq_len is not None else embed_cix_max_seq_len_env())
        hybrid_env = embed_hybrid_env()
        self.hybrid = hybrid if hybrid is not None else hybrid_env.lower() in ("1", "true", "yes")
        self.npu_threshold_chars = int(
            npu_threshold_chars if npu_threshold_chars is not None else embed_npu_threshold_chars_env()
        )
        self.n_ctx = int(n_ctx if n_ctx is not None else embed_n_ctx_env())
        self.n_threads = int(n_threads if n_threads is not None else embed_threads_env())
        self.n_gpu_layers = int(n_gpu_layers if n_gpu_layers is not None else embed_gpu_layers_env())
        # ``http_url`` is honoured verbatim when supplied (including "" to
        # mean "no HTTP endpoint configured"); the env is consulted only when
        # the argument is omitted. ``or`` would turn an explicit "" back into
        # the env default and make the empty-URL state unreachable.
        self.http_url = embed_http_url_env() if http_url is None else http_url
        # Fallback URL: empty string disables; default = a fallback host so the primary
        # a GPU host outage path falls to a fallback host before in-process llamacpp.
        self.http_url_fallback = http_url_fallback if http_url_fallback is not None else embed_http_url_fallback_env()
        self.http_model = http_model or embed_http_model_env()
        self.http_timeout = float(http_timeout if http_timeout is not None else embed_http_timeout_env())
        self.http_concurrency = int(http_concurrency if http_concurrency is not None else embed_http_concurrency_env())
        if self.http_concurrency < 1:
            self.http_concurrency = 1
        self.max_text_chars = int(max_text_chars if max_text_chars is not None else embed_max_chars_env())
        self._backend = None  # type: ignore[assignment]
        self._backend_name: str | None = None
        # Hybrid sidecar: when self.hybrid + cix-npu available, route short
        # texts to NPU and long to the primary backend.
        self._npu_sidecar: _CixNpuBackend | None = None
        self._lock = asyncio.Lock()
        # Bounded concurrency for the HTTP (httpx async) path. The HTTP
        # backend is fully reentrant on the asyncio side, so a mutex would
        # be pointlessly serializing concurrent calls — but UNBOUNDED
        # concurrency to a remote GPU host is its own outage mode. A
        # semaphore caps in-flight HTTP calls at `http_concurrency` (env
        # MNEMOS_EMBED_HTTP_CONCURRENCY, default 10). This is independent
        # of ``_lock``: ``_lock`` protects non-reentrant local-backend
        # serialization (F15); the semaphore only caps the HTTP path.
        self._http_semaphore = asyncio.Semaphore(self.http_concurrency)
        # F15: dedicated single-worker thread pool for the non-reentrant
        # in-process backend (llamacpp / openvino / cix-npu). Even if two
        # `.embed()` coroutines race past `_lock` because the awaiter is
        # cancelled mid-call, the executor serializes the actual backend
        # work. Without this, two `_embed_sync` calls can run on parallel
        # default-pool threads and hit the non-reentrant backend
        # concurrently.
        self._serial_executor: concurrent.futures.ThreadPoolExecutor | None = None
        # One-shot latch for the "http backend with no endpoint at all"
        # ERROR line emitted by embed() (see its HTTP short-circuit).
        self._http_unconfigured_logged = False
        self.http_connect_timeout = embed_http_connect_timeout_env()
        self.http_fallback_batch = embed_http_fallback_batch_env()
        #: The space every vector must be in: as configured, else the opened store's.
        self.space_model = embed_space_model_env() or store_embedding_space()
        #: The width the operator configured, or ``None``.
        self.stated_width = explicit_embedding_dim()
        #: What the endpoints must serve; the primary and its fallbacks are held to one model.
        self._producer = ProducerCheck(
            self.http_model,
            store_space=vector_space(store_embedding_space()),
            pinned_space=vector_space(embed_space_model_env()),
            width=(
                self.stated_width or database_width() or known_width(self.space_model) or known_width(self.http_model)
            ),
        )
        self._http_fallback_remotes: list[_HttpBackend] = []
        self._http_fallback: _LlamaCppBackend | None = None
        self._refusals_logged: set[str] = set()
        #: The one space all tiers of an HTTP deployment are held to, once the
        #: store or the first accepted vector has established it. A store that
        #: already records its model starts with that exact space, so no tier
        #: can settle another one.
        self._claim: str | None = vector_space(store_embedding_space())
        #: Whether the store's own recorded model has been seen.
        self._claim_read = store_embedding_space() is not None
        #: Whether the model failed to load or pass verification.
        self.load_failed = False
        #: The verification error for a GGUF this process has refused.
        self._gguf_refusal: str | None = None

    @property
    def _http_fallback_remote(self) -> _HttpBackend | None:
        """The first remote fallback, or ``None``."""
        return self._http_fallback_remotes[0] if self._http_fallback_remotes else None

    @property
    def vector_space(self) -> str | None:
        """The one space this embedder's vectors belong to, or ``None`` when not known."""
        if self._claim is not None:
            return self._claim
        identity = backend_vector_identity(self._backend)
        actual = vector_space(identity.model, identity.model_version) if identity is not None else None
        pinned = vector_space(self.space_model)
        # A pin may leave out the version the primary's model file states.
        return actual if pinned is None or space_satisfies(actual, pinned) else pinned

    def _in_space(self, backend: Any, role: str) -> bool:
        """Whether ``backend`` produces vectors of this embedder's space.

        A backend of another class (a test double) is accepted. One of this
        module's own that names no model is not when the space is pinned.
        """
        identity = backend_vector_identity(backend)
        expected = self.vector_space
        if expected is None:
            return True
        if isinstance(self._backend, _HttpBackend) and not producer_can_serve(
            self._backend.producer.configured, expected, exact=self._claim is not None
        ):
            return self._refuse_space(vector_space(self._backend.producer.configured), role)
        if identity is None:
            if not self.space_model or not isinstance(backend, _BACKEND_CLASSES):
                return True
        actual = vector_space(identity.model, identity.model_version) if identity is not None else None
        if actual == expected:
            return True
        if isinstance(backend, _HttpBackend) and not backend.producer.settled:
            return True  # its answer states the version; each vector is checked again
        if (
            isinstance(backend, _LlamaCppBackend)
            and not backend.loaded
            and local_producer_can_serve(actual, expected, gguf=True)
        ):
            return True  # its file states the version once loaded; checked again then
        return self._refuse_space(actual, role)

    def _refuse_space(self, actual: str | None, role: str) -> bool:
        expected = self.vector_space
        if role not in self._refusals_logged:
            self._refusals_logged.add(role)
            logger.warning(
                "[EMBED] %s not used: its model %s is not in the vector space %s of this store. "
                "Rows it would have embedded stay pending for the backfill.",
                role,
                actual,
                expected,
            )
        return False

    @property
    def expected_width(self) -> int | None:
        """The width this store's vectors have: as configured, else the model's, else as first seen."""
        return (
            self.stated_width
            or database_width()
            or known_width(self.vector_space)
            or getattr(self._backend, "embed_dim", None)
        )

    def _usable(self, vector: Any, backend: Any) -> Any:
        """``vector`` tagged with its model, or ``[]`` when this store cannot use it."""
        if not vector:
            return []
        try:
            tagged = _tagged(checked_vector(vector), backend)
        except ValueError as exc:
            if "value" not in self._refusals_logged:
                self._refusals_logged.add("value")
                logger.error("[EMBED] %s; the vector is not used", exc)
            return []
        width = self.expected_width
        if width and len(tagged) != width:
            if "width" not in self._refusals_logged:
                self._refusals_logged.add("width")
                logger.error(
                    "[EMBED] a backend returned %d dimensions where %s has %d; its vectors are not used",
                    len(tagged),
                    self.vector_space,
                    width,
                )
            return []
        identity = vector_identity(tagged)
        if identity is not None and identity_record(tagged) is None:
            if "record" not in self._refusals_logged:
                self._refusals_logged.add("record")
                logger.error(
                    "[EMBED] the model record of a vector cannot be stored (the model's name or a value is too "
                    "long); the vector is not used"
                )
            return []
        pinned = vector_space(self.space_model)
        if pinned is not None and identity is not None:
            actual = vector_space(identity.model, identity.model_version)
            if not space_satisfies(actual, pinned):
                self._refuse_space(actual, "an answer")
                return []
        if identity is not None and isinstance(self._backend, _HttpBackend):
            actual = vector_space(identity.model, identity.model_version)
            if self._claim is None:
                # The first usable vector of any tier settles the model for all.
                self._claim = actual
                self._backend.producer.claim(actual)
            elif actual != self._claim:
                self._refuse_space(actual, "an answer")
                return []
        return tagged

    async def _read_store_claim(self) -> None:
        """Take up the model the store's vectors are claimed by, once there is one.

        Another process may have recorded the first vector since this one
        looked. Read until a claim is seen; a store that cannot be read
        leaves the decision to admission.
        """
        reader = store_claim_reader()
        if self._claim_read or reader is None or not isinstance(self._backend, _HttpBackend):
            return
        try:
            spaces = await asyncio.wait_for(reader(), timeout=2.0)
        except Exception as exc:  # noqa: BLE001 - the vector is still checked when it is stored
            logger.debug("[EMBED] the store's recorded model could not be read (%s)", type(exc).__name__)
            return
        if len(spaces) != 1:
            return
        # A claim made by another worker binds every tier, including a
        # fallback prepared before this worker read the claim.
        self._claim = spaces[0]
        self._backend.producer.claim(spaces[0])
        self._claim_read = True

    async def _embed_remote_fallbacks(self, texts: list[str], vectors: list[Any]) -> None:
        """Fill the empty rows of ``vectors`` from the remote fallbacks, in order.

        Requests carry at most ``http_fallback_batch`` texts. An endpoint
        that returns nothing for a whole request is left for the next one.
        """
        for position, backend in enumerate(self._http_fallback_remotes, start=1):
            missing = [
                i
                for i, vector in enumerate(vectors)
                if not vector and texts[i].strip() and backend.accepts(texts[i][: self.max_text_chars])
            ]
            if not missing:
                continue
            logger.warning(
                "[EMBED][http] %d/%d text(s) without a vector; trying remote-fallback %d %s",
                len(missing),
                len(vectors),
                position,
                _endpoint_origin(backend.url),
            )
            for start in range(0, len(missing), self.http_fallback_batch):
                rows = missing[start : start + self.http_fallback_batch]
                async with self._http_semaphore:
                    answers = await backend.embed_batch_async([texts[i] for i in rows])
                filled = False
                for i, answer in zip(rows, answers):
                    vectors[i] = self._usable(answer, backend)
                    filled = filled or bool(vectors[i])
                if not filled:
                    break

    async def _embed_local_fallback(self, text: str) -> Any:
        """One text through the in-process fallback. The caller holds ``_lock``."""
        backend = self._http_fallback
        if backend is None:
            return []
        if not backend.loaded:
            await self._run_serial_sync(backend._load_sync)
        # The model file states its version only once it is loaded, and the
        # primary's may be stated after that: compared on every use.
        if not self._in_space(backend, "in-process fallback"):
            return []
        vector = await self._run_serial_sync(backend._embed_sync, text)
        return self._usable(vector, backend)

    def _awaiting_download(self) -> bool:
        """Whether this embedder's own model file is still being downloaded.

        Rows written meanwhile get their vector from the backfill that follows.
        """
        if self.loaded:
            return False
        from mnemos.runtime.embed_model_fetch import awaiting_model

        return awaiting_model(self.model_path)

    def _make_backend(self, name: str):
        if name == "openvino":
            return _OpenVINOBackend(
                model_id=self.ov_model_id,
                device=self.ov_device,
                max_chars=self.max_text_chars,
                trust_remote_code=self.trust_remote_code,
            )
        if name == "cix-npu":
            return _CixNpuBackend(
                model_path=self.cix_model_path,
                tokenizer_id=self.cix_tokenizer_id,
                max_seq_len=self.cix_max_seq_len,
                max_chars=self.max_text_chars,
                trust_remote_code=self.trust_remote_code,
            )
        if name == "http":
            # Use the RESOLVED URL (env + constructor arg), never the
            # module-level DEFAULT_HTTP_URL. Reading the module constant
            # here ignored ``InProcessEmbedder(http_url="")`` and every
            # MNEMOS_EMBED_HTTP_URL change made after import: a deliberately
            # blank primary URL silently became the baked-in default host,
            # and with no local fallback the embed() chain (primary ->
            # remote-fallback -> local) re-POSTed to that host, logging a
            # connect-failure warning, returning [], and repeating on every
            # call — exactly the dead-endpoint spin the previous default
            # caused. With both URLs empty, _HttpBackend.embed_async now
            # short-circuits and embed() surfaces a single clear error.
            return _HttpBackend(
                url=self.http_url,
                model=self.http_model,
                timeout=self.http_timeout,
                max_chars=self.max_text_chars,
                connect_timeout=self.http_connect_timeout if self._http_fallback_entries() else None,
                producer=self._producer,
            )
        return _LlamaCppBackend(
            model_path=self.model_path,
            n_ctx=self.n_ctx,
            n_threads=self.n_threads,
            n_gpu_layers=self.n_gpu_layers,
            max_chars=self.max_text_chars,
        )

    def _http_fallback_entries(self) -> list[HttpFallbackEntry]:
        return parse_http_fallbacks(self.http_url_fallback, primary=self.http_url)

    def _build_backend(self) -> None:
        if self._backend is not None:
            return
        resolved, reason = _select_backend(self.backend_choice)
        if is_replica() and resolved != "http":
            # Replica hosts have no per-host embedder: force the shared
            # HTTP client (same endpoint configuration the primary uses)
            # regardless of MNEMOS_EMBED_BACKEND / accelerator detection.
            logger.info(
                "[EMBED][replica] read-only standby: forcing http backend "
                "(was %s); no local embedder is started on a replica",
                resolved,
            )
            resolved, reason = "http", "replica mode: shared HTTP embedder only"
        logger.info("[EMBED] backend=%s (%s)", resolved, reason)
        self._backend = self._make_backend(resolved)
        self._backend_name = resolved
        # Hybrid: if primary != cix-npu but NPU is available, attach a sidecar
        # for short-input routing. If primary IS cix-npu, no sidecar — caller
        # explicitly asked for NPU-only. Never on a replica: the NPU sidecar
        # is a local embedder.
        if self.hybrid and resolved != "cix-npu" and _cix_npu_available() and not is_replica():
            logger.info(
                "[EMBED] hybrid mode: NPU sidecar active, threshold=%d chars",
                self.npu_threshold_chars,
            )
            self._npu_sidecar = _CixNpuBackend(
                model_path=self.cix_model_path,
                tokenizer_id=self.cix_tokenizer_id,
                max_seq_len=self.cix_max_seq_len,
                max_chars=self.max_text_chars,
                trust_remote_code=self.trust_remote_code,
            )
            if not self._in_space(self._npu_sidecar, "hybrid NPU sidecar"):
                self._npu_sidecar = None
        # HTTP fallback chain (mem_1779334716543_f8ebd4 EXCEPTION clause):
        # the http backend falls through PRIMARY -> REMOTE-SECONDARY -> in-
        # process llamacpp when the remote endpoint is unreachable. Each
        # fallback is constructed lazily so missing GGUF on hosts that
        # intentionally have only http available doesn't fail startup.
        self._http_fallback_remotes = []
        self._http_fallback = None
        if resolved == "http":
            for entry in self._http_fallback_entries():
                self._http_fallback_remotes.append(
                    _HttpBackend(
                        url=entry.url,
                        model=self.http_model,
                        timeout=self.http_timeout,
                        max_chars=self.max_text_chars,
                        connect_timeout=self.http_connect_timeout,
                        text_limit=entry.max_chars,
                        producer=self._producer,
                    )
                )
                logger.info(
                    "[EMBED] http remote-fallback %d prepared: %s max_chars=%s",
                    len(self._http_fallback_remotes),
                    _endpoint_origin(entry.url),
                    entry.max_chars or "(no limit)",
                )
            try:
                if self.model_path and Path(self.model_path).is_file():
                    self._http_fallback = _LlamaCppBackend(
                        model_path=self.model_path,
                        n_ctx=self.n_ctx,
                        n_threads=self.n_threads,
                        n_gpu_layers=self.n_gpu_layers,
                        max_chars=self.max_text_chars,
                    )
                    if self._in_space(self._http_fallback, "in-process fallback"):
                        logger.info("[EMBED] http local-fallback prepared: %s", self.model_path)
                    else:
                        self._http_fallback = None
                elif self.model_path:
                    logger.warning(
                        "[EMBED] http backend has NO local fallback (%s missing); "
                        "%d remote fallback(s) will be tried, then [] embeddings",
                        self.model_path,
                        len(self._http_fallback_remotes),
                    )
            except Exception:
                logger.exception("[EMBED] http backend local-fallback prep failed")

    def _load_sync(self) -> None:
        self._build_backend()
        self._backend._load_sync()

    @property
    def loaded(self) -> bool:
        return self._backend is not None and self._backend.loaded

    @property
    def embed_dim(self) -> int | None:
        return self._backend.embed_dim if self._backend else None

    @property
    def backend_name(self) -> str | None:
        return self._backend_name

    async def _ensure_loaded(self) -> None:
        # F15: use the serial executor so the non-reentrant backend's
        # load is co-serialized with subsequent embed calls. Without
        # this, the default thread pool would let a load run in parallel
        # with an embed that already passed _lock via a cancellation.
        #
        # Double-checked locking: HTTP-primary callers reach here WITHOUT
        # holding ``_lock`` (they only acquire ``_http_semaphore`` around
        # the actual call), so two concurrent HTTP-first callers must not
        # race past the ``self._backend is None`` check and double-init.
        # We re-check inside the lock so already-loaded embedders skip
        # the lock acquisition entirely on the hot path.
        if self._backend and self._backend.loaded and (self._npu_sidecar is None or self._npu_sidecar.loaded):
            return
        async with self._lock:
            if self._gguf_refusal is None:
                await self._load_locked()

    async def _load_locked(self) -> None:
        """Load the backends while the caller holds the inference lock."""
        if not (self._backend and self._backend.loaded):
            try:
                await self._run_serial_sync(self._load_sync)
            except Exception as exc:
                backend = self._backend
                # An unavailable GGUF leaves the store's recorded space usable.
                unavailable = isinstance(backend, _LlamaCppBackend) and (
                    (isinstance(exc, FileNotFoundError) and not Path(backend.model_path).exists())
                    or (isinstance(exc, ModuleNotFoundError) and exc.name == "llama_cpp")
                )
                self.load_failed = not unavailable
                raise
            self.load_failed = False
        if self._npu_sidecar and not self._npu_sidecar.loaded:
            try:
                await self._run_serial_sync(self._npu_sidecar._load_sync)
            except Exception:
                logger.warning("[EMBED] hybrid NPU sidecar failed to load; falling back to primary backend")
                self._npu_sidecar = None

    def _ensure_serial_executor(self) -> concurrent.futures.ThreadPoolExecutor:
        """Return the single-worker executor used for non-reentrant backends.

        Created lazily on first call so the embedder does not allocate a
        thread at import-time. The pool only runs one task at a time, so
        concurrent `.embed()` callers serialize at the executor even if
        their awaiting coroutine gets cancelled mid-call (F15: the
        bare ``asyncio.Lock`` does not hold across cancellation; the
        single-worker executor does — it serializes the actual backend
        work regardless of how the asyncio-side cancellation lands).
        """
        if self._serial_executor is None:
            self._serial_executor = concurrent.futures.ThreadPoolExecutor(
                max_workers=1,
                thread_name_prefix=f"mnemos-embed-{id(self):x}",
            )
        return self._serial_executor

    async def _run_serial_sync(self, sync_fn, *args):
        """Run a sync callable on the serial executor.

        The returned coroutine completes only when the underlying
        thread-pool work finishes, even if the awaiting task is cancelled
        before then. We ``asyncio.shield`` the underlying future so
        cancellation of the awaiting task doesn't cancel the thread; the
        ``finally`` then re-awaits the real future so the lock is only
        released after the work is truly done.

        Returns the callable's return value, or re-raises its exception
        (including ``CancelledError`` propagating out of the shielded
        await so callers can still observe cancellation on a future
        round-trip).
        """
        loop = asyncio.get_running_loop()
        future = loop.run_in_executor(self._ensure_serial_executor(), sync_fn, *args)
        try:
            return await asyncio.shield(future)
        except asyncio.CancelledError:
            # Awaiter cancelled; do NOT cancel the underlying work.
            # Wait for the executor future to actually finish before
            # propagating so the surrounding ``async with self._lock:``
            # releases only after the backend call returns (F15).
            try:
                await future
            except Exception:
                # Work raised; we're cancelling anyway, swallow here so
                # the CancelledError the awaiter observed still wins.
                pass
            raise
        except BaseException:
            # Non-cancellation exception from sync_fn: surface it, but
            # make sure the underlying future is consumed before we
            # return control to the caller so the executor doesn't
            # hold a dangling reference.
            if not future.done():
                try:
                    await future
                except Exception:
                    pass
            raise

    async def embed(self, text: str) -> list[float]:
        """Embed a single string. Returns [] on error or empty input.

        In hybrid mode with a working NPU sidecar, inputs shorter than
        npu_threshold_chars are routed to the NPU (Cix Sky1 fixed-shape
        graph at max_seq_len=256 tokens, low-latency). Longer inputs go
        to the primary backend (OV / llama-cpp) which has flexible
        max_length. This avoids silent truncation on the NPU's fixed shape.

        For the http backend, the call is async (httpx) — no executor
        thread. On empty result the optional local fallback is invoked
        per mem_1779334716543_f8ebd4 EXCEPTION clause.

        Concurrency:
          * HTTP-primary path: capped by ``_http_semaphore`` (default 10,
            env MNEMOS_EMBED_HTTP_CONCURRENCY). Two concurrent calls run
            in parallel up to that bound, not serialized to one-at-a-time.
          * Non-reentrant local backend (llamacpp / openvino / cix-npu /
            http-local-fallback): ``_run_serial_sync`` dispatches their
            ``_embed_sync`` / ``_load_sync`` to a dedicated single-worker
            thread pool so concurrent callers serialize at the executor
            regardless of asyncio-side cancellation (F15).
        """
        truncated = (text or "")[: self.max_text_chars]
        if not truncated.strip() or self._gguf_refusal is not None or self._awaiting_download():
            return []
        # Lazy backend construction is gated on ``self._backend is None``;
        # ``_ensure_loaded`` re-checks inside a narrow ``_lock`` to avoid
        # two coroutines racing past the ``None`` check and
        # double-initializing. Once the backend is built, the HTTP
        # primary path goes through ``_http_semaphore`` — NOT ``_lock``
        # — so concurrent HTTP calls run in parallel up to the
        # configured cap.
        #
        # ``_ensure_loaded()`` is inside the ``try`` so a missing-GGUF
        # FileNotFoundError (or any other load failure) is caught and
        # returned as ``[]`` — preserving the pre-fix behaviour where
        # ``embed()`` swallows backend-construction errors.
        try:
            # Replica safety net: if the singleton was constructed before
            # the replica flag was set and resolved to a LOCAL backend,
            # refuse it before _ensure_loaded() can load a per-host model.
            # (_build_backend forces http for replicas, so this only fires
            # for a pre-existing singleton.) [] => lexical degrade.
            if is_replica() and self._backend is not None and not isinstance(self._backend, _HttpBackend):
                logger.warning(
                    "[EMBED][replica] local backend %s refused on read-only "
                    "standby; returning empty embedding (lexical degrade)",
                    self._backend_name,
                )
                return []
            await self._ensure_loaded()
            await self._read_store_claim()
            if not self._in_space(self._backend, "primary backend"):
                return []
            if isinstance(self._backend, _HttpBackend):
                # Nothing configured at all: primary URL empty AND no remote
                # fallback AND no in-process GGUF fallback. Every tier would
                # return [] without doing any work, so skip the chain (and
                # the warning-per-call logging) and report once at ERROR.
                # Without this, a caller that opts into ``http`` with no
                # URL gets an empty vector for every row and an identical
                # "primary failed -> ..." warning on every call, which is
                # the dead-endpoint spin signature. See
                # tests/test_inprocess_embedder.py::
                # test_http_embed_all_urls_empty_short_circuits_with_error.
                if self._backend.is_disabled and self._http_fallback_remote is None and self._http_fallback is None:
                    if not self._http_unconfigured_logged:
                        logger.error(
                            "[EMBED][http] no embedding endpoint configured: "
                            "MNEMOS_EMBED_HTTP_URL and MNEMOS_EMBED_HTTP_URL_FALLBACK "
                            "are both unset and no local GGUF fallback exists at %s; "
                            "returning empty embeddings (set MNEMOS_EMBED_HTTP_URL)",
                            self.model_path,
                        )
                        self._http_unconfigured_logged = True
                    return []
                # HTTP primary + remote-fallback: bounded concurrency via
                # the semaphore. The semaphore is independent of ``_lock``
                # so we don't serialize these calls to one-at-a-time.
                async with self._http_semaphore:
                    vec = await self._backend.embed_async(truncated)
                vec = self._usable(vec, self._backend)
                if vec:
                    return vec
                # Empty -> breaker open or remote failed; try remote-fallback first.
                for backend in self._http_fallback_remotes:
                    if not backend.accepts(truncated):
                        continue
                    logger.warning(
                        "[EMBED][http] primary failed -> remote-fallback %s",
                        _endpoint_origin(backend.url),
                    )
                    async with self._http_semaphore:
                        vec = await backend.embed_async(truncated)
                    vec = self._usable(vec, backend)
                    if vec:
                        return vec
                # Then in-process local llamacpp — non-reentrant, must run
                # under _lock so the single-worker executor (F15)
                # serializes any concurrent callers. NEVER on a replica:
                # replica hosts have no per-host embedder; a missing/dead
                # HTTP endpoint degrades to lexical search ([]) instead of
                # loading a local GGUF.
                if self._http_fallback is not None and not is_replica():
                    logger.warning("[EMBED][http] remote+fallback failed -> llamacpp local")
                    async with self._lock:
                        return await self._embed_local_fallback(truncated)
                return []
            # Non-HTTP path: the primary backend (or NPU sidecar) is
            # non-reentrant, so the whole serialize-and-dispatch lives
            # under ``_lock`` exactly as F15 left it.
            async with self._lock:
                if self._gguf_refusal is not None:
                    return []
                use_npu = (
                    self._npu_sidecar is not None
                    and self._npu_sidecar.loaded
                    and len(truncated) <= self.npu_threshold_chars
                )
                backend = self._npu_sidecar if use_npu else self._backend
                vec = await self._run_serial_sync(backend._embed_sync, truncated)
                return self._usable(vec, backend)
        except asyncio.CancelledError:
            # Awaiter cancelled mid-call; the serial executor will
            # still finish the in-flight backend work before our lock
            # is released. Surface cancellation, don't swallow it.
            raise
        except Exception:
            logger.exception("[EMBED] failed to embed text len=%d", len(truncated))
            # On hybrid NPU failure, retry on primary backend
            if self._npu_sidecar and self._backend and self._in_space(self._backend, "primary backend"):
                async with self._lock:
                    if self._gguf_refusal is not None:
                        return []
                    try:
                        vec = await self._run_serial_sync(self._backend._embed_sync, truncated)
                        return self._usable(vec, self._backend)
                    except Exception:
                        logger.exception("[EMBED] primary backend retry also failed")
            return []

    async def embed_batch(self, texts: Iterable[str]) -> list[list[float]]:
        """Embed multiple strings. For the http backend, sends one POST
        with input=list[str] (a fallback host llama.cpp handles batch). For
        local backends, falls back to per-text sequential calls since
        neither in-process backend is reentrant.

        The HTTP primary + remote-fallback batch calls go through
        ``_http_semaphore`` (bounded concurrency); the local-fallback
        per-row ``_run_serial_sync`` calls stay under ``_lock`` so the
        single-worker executor (F15) serializes entries into the
        non-reentrant local backend.
        """
        texts_list = list(texts)
        if isinstance(self._backend, _HttpBackend) or self.backend_choice == "http":
            # ``_ensure_loaded()`` is inside the ``try`` so a missing-GGUF
            # FileNotFoundError (or any other load failure) is caught and
            # falls through to the per-text fallback path — preserving
            # the pre-fix behaviour where the load-failure exception
            # was caught by the surrounding ``async with self._lock``
            # block.
            try:
                await self._ensure_loaded()
                await self._read_store_claim()
                if not self._in_space(self._backend, "primary backend"):
                    return [[] for _ in texts_list]
                if isinstance(self._backend, _HttpBackend):
                    if self._backend.is_disabled and self._http_fallback_remote is None and self._http_fallback is None:
                        # Same no-endpoint-at-all condition embed() handles:
                        # skip the batch chain, log the configuration ERROR
                        # once, and return per-text [] (never POST). One
                        # shared latch so the message fires once no matter
                        # which entry point is called first.
                        if not self._http_unconfigured_logged:
                            logger.error(
                                "[EMBED][http] no embedding endpoint configured: "
                                "MNEMOS_EMBED_HTTP_URL and MNEMOS_EMBED_HTTP_URL_FALLBACK "
                                "are both unset and no local GGUF fallback exists at %s; "
                                "returning empty embeddings (set MNEMOS_EMBED_HTTP_URL)",
                                self.model_path,
                            )
                            self._http_unconfigured_logged = True
                        return [[] for _ in texts_list]
                    # HTTP batch: bounded concurrency, NOT serialized to
                    # one-at-a-time. Two concurrent embed_batch() callers
                    # run in parallel up to ``http_concurrency``.
                    async with self._http_semaphore:
                        vecs = await self._backend.embed_batch_async(texts_list)
                    # Each row remembers the backend that produced it.
                    vecs = [self._usable(v, self._backend) for v in vecs]
                    # Remote fallbacks first for the failed rows only, in
                    # small requests, each bounded by the semaphore.
                    if any(not v for v in vecs) and self._http_fallback_remotes:
                        await self._embed_remote_fallbacks([t or "" for t in texts_list], vecs)
                    # Local fallback for any rows still empty — touches the
                    # non-reentrant local backend, so it goes back under
                    # ``_lock`` (and the single-worker executor serializes).
                    # Never on a replica: no per-host embedder; empty rows
                    # stay empty and search degrades to lexical.
                    if any(not v for v in vecs) and self._http_fallback is not None and not is_replica():
                        async with self._lock:
                            for i, (v, t) in enumerate(zip(vecs, texts_list)):
                                if not v and t and t.strip():
                                    logger.warning("[EMBED][http] batch local-fallback idx=%d", i)
                                    try:
                                        vecs[i] = await self._embed_local_fallback(t[: self.max_text_chars])
                                    except Exception:
                                        logger.exception("[EMBED][http] local fallback failed for row %d", i)
                                        if not self._http_fallback.loaded:
                                            break  # Keep the remote results and retry loading on the next request.
                    return vecs
            except Exception:
                logger.exception("[EMBED] http batch failed; per-text fallback")
        return [await self.embed(t) for t in texts_list]


_embedder: InProcessEmbedder | None = None


def get_embedder() -> InProcessEmbedder:
    """Return the process-wide embedder singleton. Lazy-constructs on first call."""
    global _embedder
    if _embedder is None:
        _embedder = InProcessEmbedder()
    return _embedder


async def verify_gguf_space(space: str | None, *, required_width: int, model_path: str | None = None) -> None:
    """Check the loaded file's width and identity against the store and configured pin."""
    path = embed_model_path_env() if model_path is None else model_path
    if not path or not Path(path).exists():
        return  # The loaded identity is checked when the file becomes available.
    if not Path(path).is_file():
        raise RuntimeError(f"the GGUF model path is not a file: {path}")
    if model_path is None:
        embedder = get_embedder()
        async with embedder._lock:
            if embedder._gguf_refusal is not None:
                raise RuntimeError(embedder._gguf_refusal)
            await embedder._load_locked()
            backend = embedder._backend
            try:
                _check_gguf_space(backend_vector_identity(backend), embedder.embed_dim, space, required_width)
            except RuntimeError as exc:
                embedder._gguf_refusal = str(exc)
                embedder.load_failed = True
                if isinstance(backend, _LlamaCppBackend):
                    try:
                        await embedder._run_serial_sync(backend._close_sync)
                    except Exception:
                        logger.exception("[EMBED] could not close the refused GGUF model")
                raise
        return

    def read_model() -> tuple[VectorIdentity | None, int | None]:
        backend = InProcessEmbedder(model_path=path)._make_backend("llamacpp")
        try:
            backend._load_sync()
            return backend_vector_identity(backend), backend.embed_dim
        finally:
            backend._close_sync()

    try:
        identity, measured_width = await asyncio.to_thread(read_model)
    except ModuleNotFoundError as exc:
        if exc.name != "llama_cpp":
            raise
        return  # The installer can run before the runtime is installed.
    _check_gguf_space(identity, measured_width, space, required_width)


def _check_gguf_space(
    identity: VectorIdentity | None, measured_width: int | None, space: str | None, required_width: int
) -> None:
    if measured_width != required_width:
        raise RuntimeError(
            f"the GGUF file produces {measured_width} dimensions but this store requires {required_width}"
        )
    actual = vector_space(identity.model, identity.model_version) if identity is not None else None
    if identity is None or (space is not None and actual != space) or _contradicts_pin(identity):
        expected = space or vector_space(embed_space_model_env())
        raise RuntimeError(
            f"the GGUF file produces {actual or 'an unknown space'} but this store requires {expected}. "
            "Configure that model, or move the store with `mnemos db reembed`"
        )


def producer_identity() -> VectorIdentity | None:
    """The model and version of the running embedder, or ``None`` before it has stated them."""
    embedder = _embedder
    if embedder is None or embedder._gguf_refusal is not None:
        return None
    backend = embedder._backend
    # An HTTP primary with no URL can still have a working fallback.
    if not isinstance(backend, _HttpBackend) and not embedder.loaded:
        return None
    if isinstance(backend, _HttpBackend) and not backend.producer.settled:
        # The endpoint has not answered. The store, or a fallback whose vector
        # was accepted, may have established the space every tier is held to.
        claim = embedder._claim
        identity = VectorIdentity(claim) if claim and producer_can_serve(backend.producer.configured, claim) else None
    else:
        identity = backend_vector_identity(backend)
    if identity is None or _contradicts_space(embedder, identity):
        return None
    return identity


def _contradicts_pin(identity: VectorIdentity) -> bool:
    pin = vector_space(embed_space_model_env())
    return pin is not None and not space_satisfies(vector_space(identity.model, identity.model_version), pin)


def _contradicts_space(embedder: InProcessEmbedder, identity: VectorIdentity) -> bool:
    measured = embedder.embed_dim
    return (
        (measured is not None and measured != embedder.expected_width)
        or _contradicts_pin(identity)
        or (embedder._claim is not None and vector_space(identity.model, identity.model_version) != embedder._claim)
    )


def producer_unresolved() -> bool:
    """Whether the running embedder shows that the configured name must not be trusted.

    An error other than GGUF unavailability stopped the load, or the loaded
    model contradicts the store's space or pin.
    """
    embedder = _embedder
    if embedder is None:
        return False
    if embedder.load_failed:
        return True
    backend = embedder._backend
    if not embedder.loaded or (isinstance(backend, _HttpBackend) and not backend.producer.settled):
        return False
    identity = backend_vector_identity(backend)
    return identity is not None and _contradicts_space(embedder, identity)


async def embed_text(text: str) -> list[float]:
    """Convenience: embed via the process-wide singleton."""
    return await get_embedder().embed(text)


def reset_embedder() -> None:
    """Drop the process-wide singleton. Test-helper; not for production use."""
    global _embedder
    _embedder = None


# ---------------------------------------------------------------------------
# F-6 — the embedding-dimension contract.
#
# The contract itself lives in ``mnemos.runtime.embedding_contract`` (it
# needs the runtime's own model table, and the persistence layer must be
# able to import it without a layer inversion). It is re-exported HERE
# because ``mnemos.runtime.embedder`` is the module every embedder caller
# already imports, so the resolved identity and the startup check are one
# import away from the code that writes vectors.
# ---------------------------------------------------------------------------

from mnemos.runtime.embedding_contract import (  # noqa: E402
    FLEET_EMBEDDING_DIM,
    FLEET_EMBEDDING_MODEL,
    KNOWN_MODEL_WIDTHS,
    EmbeddingContractReport,
    EmbeddingIdentity,
    check_embedding_contract,
    embedding_identity,
    embedding_identity_from_settings,
    known_model_width,
    verify_startup_embedding_contract,
)

__all__ = [
    "EmbeddingContractReport",
    "EmbeddingIdentity",
    "FLEET_EMBEDDING_DIM",
    "FLEET_EMBEDDING_MODEL",
    "KNOWN_MODEL_WIDTHS",
    "InProcessEmbedder",
    "check_embedding_contract",
    "embed_text",
    "embedding_identity",
    "embedding_identity_from_settings",
    "get_embedder",
    "known_model_width",
    "reset_embedder",
    "verify_startup_embedding_contract",
]
