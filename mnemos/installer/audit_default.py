"""Audit chain default for NEW installs.

A fresh install generates the chain signing key once and turns the chain
on. An existing install is never touched: the chain stays whatever the
operator left it, and no key is generated.

The chain is configured only from the process environment
(``MNEMOS_AUDIT_CHAIN`` and ``MNEMOS_AUDIT_ROOT_PRIVKEY``), so the values
are written to the service environment file the unit loads, never to
``config.toml``.
"""

from __future__ import annotations

import base64
import os
import secrets
from collections.abc import Callable, Iterable

CHAIN_ENV = "MNEMOS_AUDIT_CHAIN"
PRIVKEY_ENV = "MNEMOS_AUDIT_ROOT_PRIVKEY"
REQUIRE_KEY_ENV = "MNEMOS_REQUIRE_AUDIT_CHAIN_KEY"
#: Entries are signed with keys derived from the session secret, so a chain
#: without a stable session secret signs nothing.
SESSION_SECRET_ENV = "MNEMOS_SESSION_SECRET"

#: Variables an operator may set to choose the audit behavior themselves.
#: Presence of any of them (even empty) means the operator decided.
EXPLICIT_ENV_VARS = (CHAIN_ENV, PRIVKEY_ENV, REQUIRE_KEY_ENV, SESSION_SECRET_ENV)

#: Lines carried over when the installer rewrites an existing service env file.
PRESERVED_ENV_VARS = EXPLICIT_ENV_VARS


def new_root_secret() -> str:
    """A new base64 32-byte seed from the OS CSPRNG. Never log or print it."""
    return base64.b64encode(secrets.token_bytes(32)).decode("ascii")


def explicit_setting_present(environ: dict[str, str] | None = None) -> bool:
    env = os.environ if environ is None else environ
    return any(name in env for name in EXPLICIT_ENV_VARS)


def _absent(path: str) -> bool:
    """True only when the path is positively known not to exist.

    Any other outcome (permission error, I/O error, odd path) is ambiguous
    and counts as present, so an unreadable state never reads as fresh.
    """
    try:
        os.lstat(path)
    except (FileNotFoundError, NotADirectoryError):
        return True
    except (OSError, ValueError):
        return False
    return False


def is_fresh_install(
    marker_paths: Iterable[str],
    *,
    database_exists: Callable[[], bool | None] | None = None,
) -> bool:
    """True only when no durable trace of an earlier install is found.

    ``marker_paths`` are config, service env, unit and database files.
    ``database_exists`` answers for a server database that cannot be
    checked as a file: True or None (unknown) both mean not fresh.
    Call this before the installer writes anything.
    """
    try:
        if not all(_absent(path) for path in marker_paths):
            return False
        if database_exists is not None and database_exists() is not False:
            return False
    except Exception:
        return False
    return True


def plan_audit_chain(cfg, *, fresh: bool, service_wired: bool, environ: dict[str, str] | None = None) -> bool:
    """Set the chain fields on ``cfg`` for a fresh, wired, non-explicit install.

    Generates the root signing key and the session secret the entry keys
    derive from, once, from the OS CSPRNG.

    Returns True when the chain was planned. Nothing is generated for an
    existing install, an explicit operator setting, or an install whose
    service would not load the env file (so the key could not reach it).
    """
    if not fresh or not service_wired or explicit_setting_present(environ):
        return False
    cfg.audit_chain = "on"
    cfg.audit_root_privkey = new_root_secret()
    cfg.session_secret = secrets.token_hex(32)
    return True


def preserved_env_lines(existing_text: str) -> list[str]:
    """Audit lines of an existing env file, to keep when it is rewritten."""
    keep = []
    for line in existing_text.splitlines():
        name = line.split("=", 1)[0].strip()
        if name in PRESERVED_ENV_VARS and "=" in line:
            keep.append(line.rstrip())
    return keep
