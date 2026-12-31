"""Service installation for systemd (Linux) and launchd (macOS)."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from .audit_default import preserved_env_lines
from .wizard import Config

#: The systemd EnvironmentFile and unit the installer manages.
SYSTEMD_ENV_PATH = "/etc/mnemos/mnemos.env"
SYSTEMD_UNIT_PATH = "/etc/systemd/system/mnemos.service"
SYSTEM_CONFIG_PATH = "/etc/mnemos/config.toml"

#: Downloaded embedding models, in the unit's own state directory.
SYSTEMD_MODEL_DIR = "/var/lib/mnemos/models"


#: Embedding settings of the installing shell that the service needs as well.
_EMBED_SERVICE_SETTINGS = (
    "MNEMOS_EMBED_MODEL",
    "MNEMOS_EMBED_MODEL_PATH",
    "MNEMOS_EMBED_MODEL_URL",
    "MNEMOS_EMBED_MODEL_SHA256",
    "MNEMOS_EMBED_MODEL_AUTOFETCH",
    "MNEMOS_EMBED_BACKEND",
    "MNEMOS_EMBED_SPACE_MODEL",
    "MNEMOS_EMBED_UNATTRIBUTED_ROWS",
    "MNEMOS_EMBED_HTTP_URL",
    "MNEMOS_EMBED_HTTP_URL_FALLBACK",
    "MNEMOS_EMBED_HTTP_MODEL",
    "MNEMOS_EMBED_OV_MODEL_ID",
    "MNEMOS_EMBED_OV_DEVICE",
    "MNEMOS_EMBED_CIX_MODEL_PATH",
    "MNEMOS_EMBED_CIX_TOKENIZER_ID",
)


def _run(cmd: list[str], timeout: int = 30) -> tuple[int, str, str]:
    """Run a command, return (returncode, stdout, stderr). Never raises."""
    try:
        r = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        return r.returncode, r.stdout.strip(), r.stderr.strip()
    except Exception as exc:
        return 1, "", str(exc)


def create_service_user(username: str) -> bool:
    """Create a system user for the service. Idempotent. Linux only."""
    if sys.platform == "darwin":
        print(f"[service] macOS: skipping system user creation for '{username}'")
        return True

    # Check if user already exists
    rc, _, _ = _run(["id", username])
    if rc == 0:
        print(f"[service] User '{username}' already exists.")
        return True

    print(f"[service] Creating system user '{username}'...")
    rc, _, err = _run(
        [
            "sudo",
            "/usr/sbin/useradd",
            "--system",
            "--no-create-home",
            "--shell",
            "/usr/sbin/nologin",
            username,
        ]
    )
    if rc != 0:
        print(f"[service] ERROR creating user '{username}': {err}", file=sys.stderr)
        return False
    print(f"[service] User '{username}' created.")
    return True


def _read_existing_audit_lines(env_path: str) -> list[str]:
    """Audit lines of the env file about to be rewritten (empty if none).

    A rewrite must not drop the chain mode or signing key of an earlier
    run. When the file exists but cannot be read, raise: the caller
    refuses to rewrite rather than lose them.
    """
    try:
        with open(env_path, encoding="utf-8") as fh:
            return preserved_env_lines(fh.read())
    except FileNotFoundError:
        return []
    except OSError:
        pass
    rc, out, _ = _run(["sudo", "cat", env_path])
    if rc != 0:
        if _run(["sudo", "test", "-e", env_path])[0] != 0:
            return []
        raise RuntimeError(f"cannot read existing {env_path} to preserve its audit settings")
    return preserved_env_lines(out)


def _embedding_service_env(config: Config, default_model_dir: str) -> dict[str, str]:
    """The embedding settings every managed service gets."""
    env = {
        "MNEMOS_EMBEDDING_DIM": str(config.embedding_dim),
        "MNEMOS_EMBED_MODEL_DIR": os.environ.get("MNEMOS_EMBED_MODEL_DIR") or default_model_dir,
    }
    # An explicit empty or false value is a choice too.
    env.update({name: os.environ[name] for name in _EMBED_SERVICE_SETTINGS if name in os.environ})
    return env


def _write_env_file(config: Config, env_path: str) -> bool:
    """Write environment variables to /etc/mnemos/mnemos.env."""
    env_dir = Path(env_path).parent
    try:
        # /etc/mnemos requires root — try sudo mkdir first
        if not env_dir.exists():
            rc, _, err = _run(["sudo", "mkdir", "-p", str(env_dir)])
            if rc != 0:
                # Last resort: try direct (may work if running as root)
                env_dir.mkdir(parents=True, exist_ok=True)

        lines = [
            "# MNEMOS environment — managed by installer",
            f"MNEMOS_PROFILE={config.profile}",
        ]
        if getattr(config, "selected_components", ()):
            lines.append(f"MNEMOS_SELECTED_COMPONENTS={','.join(config.selected_components)}")
        managed_services = getattr(config, "profile_services_enabled", False)
        if managed_services:
            lines.append("MNEMOS_PROFILE_SERVICES_ENABLED=true")
            for key, enabled in getattr(config, "service_flags", {}).items():
                from mnemos.core.services import SERVICE_ENV_OVERRIDES

                env_names = SERVICE_ENV_OVERRIDES.get(key, ())
                if env_names:
                    lines.append(f"{env_names[0]}={'true' if enabled else 'false'}")
        lines.extend(
            [
                f"PG_HOST={config.db_host}",
                f"PG_PORT={config.db_port}",
                f"PG_DATABASE={config.db_name}",
                f"PG_USER={config.db_user}",
                f"PG_PASSWORD={config.db_password}",
                f"MNEMOS_SQLITE_PATH={config.sqlite_path}",
                f"MNEMOS_LISTEN_PORT={config.listen_port}",
                f"MNEMOS_SERVICE_USER={config.service_user}",
                f"INFERENCE_EMBED_HOST={config.inference_embed_host}",
                f"MNEMOS_EMBEDDING_DIM={config.embedding_dim}",
            ]
        )
        embedding = _embedding_service_env(config, SYSTEMD_MODEL_DIR)
        embedding.pop("MNEMOS_EMBEDDING_DIM")  # listed above
        lines.extend(f"{name}={value}" for name, value in embedding.items())
        for provider, key in config.graeae_providers.items():
            lines.append(f"{provider.upper()}_API_KEY={key}")
        if config.audit_chain:
            lines.append(f"MNEMOS_AUDIT_CHAIN={config.audit_chain}")
        if config.audit_root_privkey:
            lines.append(f"MNEMOS_AUDIT_ROOT_PRIVKEY={config.audit_root_privkey}")
        if config.session_secret:
            lines.append(f"MNEMOS_SESSION_SECRET={config.session_secret}")
        if not (config.audit_chain or config.audit_root_privkey):
            lines.extend(_read_existing_audit_lines(env_path))

        import tempfile

        _tmp = None
        try:
            with tempfile.NamedTemporaryFile(mode="w", suffix=".mnemos.env", delete=False) as _tf:
                _tmp = _tf.name
                _tf.write("\n".join(lines) + "\n")
            # Restrict temp file immediately before moving
            os.chmod(_tmp, 0o600)
            # Atomically install with correct owner/mode (sudo install is atomic)
            install_cmd = ["sudo", "install", "-m", "640", "-o", "root"]
            # Try to set group to service_user for read access
            rc_grp, grp_name, _ = _run(["getent", "group", config.service_user])
            if rc_grp == 0 and grp_name.strip():
                install_cmd += ["-g", config.service_user]
            install_cmd += [_tmp, env_path]
            rc_mv, _, err_mv = _run(install_cmd)
            if rc_mv != 0:
                # Fallback: plain sudo mv + chmod
                rc_mv2, _, err_mv2 = _run(["sudo", "mv", _tmp, env_path])
                if rc_mv2 != 0:
                    print(f"[service] ERROR: failed to write env file: {err_mv2}", file=sys.stderr)
                    return False
                _run(["sudo", "chmod", "640", env_path])
                _run(["sudo", "chown", f"root:{config.service_user}", env_path])
                _tmp = None  # mv succeeded, no cleanup needed
        finally:
            # Clean up temp file if it still exists (e.g. mv/install failed)
            if _tmp and os.path.exists(_tmp):
                try:
                    os.unlink(_tmp)
                except OSError:
                    pass

        return True
    except Exception as exc:
        print(f"[service] ERROR writing env file: {exc}", file=sys.stderr)
        return False


def install_systemd(
    config: Config,
    repo_path: str,
    *,
    env_path: str | None = None,
    service_path: str | None = None,
) -> bool:
    """Write systemd unit file and environment file. Return True on success."""
    env_path = env_path or SYSTEMD_ENV_PATH
    service_path = service_path or SYSTEMD_UNIT_PATH
    repo = Path(repo_path)
    venv_mnemos = repo / "venv" / "bin" / "mnemos"

    print("[service] Installing systemd service...")

    # Write environment file first
    if not _write_env_file(config, env_path):
        return False

    host = "0.0.0.0" if config.auth_enabled else "127.0.0.1"
    unit_content = f"""[Unit]
Description=MNEMOS Memory System API
Documentation=https://gitlab.com/ncz-os/mnemos
After=network.target postgresql.service
Wants=postgresql.service

[Service]
Type=simple
User={config.service_user}
Group={config.service_user}
WorkingDirectory={repo_path}
EnvironmentFile={env_path}
ExecStart={venv_mnemos} serve --profile ${{MNEMOS_PROFILE}} --host {host} --port {config.listen_port}
Restart=on-failure
RestartSec=5
StandardOutput=journal
StandardError=journal
SyslogIdentifier=mnemos

# Hardening
NoNewPrivileges=yes
PrivateTmp=yes
ProtectSystem=strict
ReadWritePaths={repo_path} /etc/mnemos /tmp
StateDirectory=mnemos

[Install]
WantedBy=multi-user.target
"""

    try:
        import tempfile

        with tempfile.NamedTemporaryFile(mode="w", suffix=".mnemos.service", delete=False) as _tf:
            _tf.write(unit_content)
            _tmp = _tf.name
        rc_mv, _, err_mv = _run(["sudo", "mv", _tmp, service_path])
        if rc_mv != 0:
            print(f"[service] ERROR: sudo mv failed: {err_mv}", file=sys.stderr)
            return False
        _run(["sudo", "chmod", "644", service_path])
        print(f"[service] Wrote {service_path}")
    except Exception as exc:
        print(f"[service] ERROR writing service file: {exc}", file=sys.stderr)
        return False

    # Reload daemon
    rc, _, err = _run(["sudo", "systemctl", "daemon-reload"])
    if rc != 0:
        print(f"[service] WARNING: daemon-reload failed: {err}", file=sys.stderr)

    return True


def install_launchd(config: Config, repo_path: str) -> bool:
    """Write launchd plist for macOS. Return True on success."""
    import plistlib

    repo = Path(repo_path)
    venv_python = str(repo / "venv" / "bin" / "python")

    home = Path.home()
    launch_agents = home / "Library" / "LaunchAgents"
    launch_agents.mkdir(parents=True, exist_ok=True)
    plist_path = launch_agents / "ai.mnemos.plist"

    print("[service] Installing launchd plist...")

    # Write credentials to a separate 0600 env file instead of embedding
    # them in the plist (which is user-readable but avoids inline exposure)
    mnemos_dir = home / ".mnemos"
    mnemos_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    env_file = mnemos_dir / "mnemos.env"

    env_vars = {
        "MNEMOS_PROFILE": config.profile,
        "PG_HOST": config.db_host,
        "PG_PORT": str(config.db_port),
        "PG_DATABASE": config.db_name,
        "PG_USER": config.db_user,
        "PG_PASSWORD": config.db_password,
        "MNEMOS_SQLITE_PATH": config.sqlite_path,
        "MNEMOS_LISTEN_PORT": str(config.listen_port),
        "INFERENCE_EMBED_HOST": config.inference_embed_host,
    }
    env_vars.update(_embedding_service_env(config, str(mnemos_dir / "models")))
    if getattr(config, "selected_components", ()):
        env_vars["MNEMOS_SELECTED_COMPONENTS"] = ",".join(config.selected_components)
    managed_services = getattr(config, "profile_services_enabled", False)
    if managed_services:
        env_vars["MNEMOS_PROFILE_SERVICES_ENABLED"] = "true"
        for service, enabled in getattr(config, "service_flags", {}).items():
            from mnemos.core.services import SERVICE_ENV_OVERRIDES

            env_names = SERVICE_ENV_OVERRIDES.get(service, ())
            if env_names:
                env_vars[env_names[0]] = "true" if enabled else "false"
    for provider, key in config.graeae_providers.items():
        env_vars[f"{provider.upper()}_API_KEY"] = key

    # Write env file with restrictive permissions
    try:
        if any("\n" in str(v) or "\r" in str(v) for v in env_vars.values()):
            raise ValueError("Expected single-line environment values")
        fd = os.open(str(env_file), os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "w") as fh:
            os.fchmod(fh.fileno(), 0o600)
            fh.write("# MNEMOS environment — managed by installer\n")
            for k, v in env_vars.items():
                fh.write(f"{k}={v}\n")
        print(f"[service] Wrote env file: {env_file}")
    except Exception as exc:
        print(f"[service] ERROR writing env file: {exc}", file=sys.stderr)
        return False

    # Read literal KEY=value pairs before importing application settings.
    launcher = """
import os, sys
with open(os.environ["MNEMOS_ENV_FILE"], encoding="utf-8") as stream:
    for line in stream:
        if line.strip() and not line.startswith("#"):
            key, value = line.rstrip("\\n").split("=", 1)
            os.environ[key] = value
os.execv(sys.argv[1], sys.argv[1:])
"""
    # Build plist using plistlib (properly escapes all values)
    plist_data = {
        "Label": "ai.mnemos",
        "ProgramArguments": [
            venv_python,
            "-c",
            launcher,
            str(repo / "venv/bin/mnemos"),
            "serve",
            "--profile",
            config.profile,
            "--host",
            "0.0.0.0" if config.auth_enabled else "127.0.0.1",
            "--port",
            str(config.listen_port),
        ],
        "WorkingDirectory": repo_path,
        # Only non-secret env vars in plist; secrets in env_file
        "EnvironmentVariables": {
            "MNEMOS_ENV_FILE": str(env_file),
        },
        "RunAtLoad": True,
        "KeepAlive": {"Crashed": True},
        "StandardOutPath": str(home / "Library" / "Logs" / "mnemos.log"),
        "StandardErrorPath": str(home / "Library" / "Logs" / "mnemos.error.log"),
    }

    try:
        plist_bytes = plistlib.dumps(plist_data, fmt=plistlib.FMT_XML)
        # Write with 0o600 so only the owner can read credentials context
        fd = os.open(str(plist_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "wb") as fh:
            fh.write(plist_bytes)
        print(f"[service] Wrote {plist_path}")
        return True
    except Exception as exc:
        print(f"[service] ERROR writing plist: {exc}", file=sys.stderr)
        return False


def enable_service(service_name: str) -> bool:
    """Enable the service to start on boot."""
    if sys.platform == "darwin":
        plist_path = Path.home() / "Library" / "LaunchAgents" / f"{service_name}.plist"
        rc, _, err = _run(["launchctl", "load", "-w", str(plist_path)])
        if rc != 0:
            print(f"[service] WARNING enabling launchd service: {err}", file=sys.stderr)
            return False
        return True

    rc, _, err = _run(["sudo", "systemctl", "enable", service_name])
    if rc != 0:
        print(f"[service] WARNING enabling service: {err}", file=sys.stderr)
        return False
    return True


def start_service(service_name: str) -> bool:
    """Start the service now."""
    if sys.platform == "darwin":
        Path.home() / "Library" / "LaunchAgents" / f"{service_name}.plist"
        rc, _, err = _run(["launchctl", "start", service_name])
        if rc != 0:
            print(f"[service] WARNING starting launchd service: {err}", file=sys.stderr)
            return False
        return True

    rc, _, err = _run(["sudo", "systemctl", "start", service_name])
    if rc != 0:
        print(f"[service] WARNING starting service: {err}", file=sys.stderr)
        return False
    return True


# #187: removed `service_status` — defined but never called.
# Also removed `_which_exists`, its only call site. Verified across
# mnemos/+tests/+docs/+scripts/+systemd/+console_scripts. Installer
# __main__ imports create_service_user / enable_service /
# install_launchd / install_systemd / start_service from this
# module but NOT service_status. Operators use `systemctl is-active
# mnemos` (Linux) or `launchctl list ai.mnemos` (macOS) directly
# when post-install status is needed.
