# STYX — per-host encrypted backup of MNEMOS data

STYX backs up one host's MNEMOS data. On its schedule it exports the host's
own store, encrypts the export to an `age` recipient, uploads it to a
configured destination, reads the uploaded object back to confirm size and
digest, and prunes older artifacts on a grandfather-father-son schedule.

See [`docs/STYX.md`](../../docs/STYX.md) for the full guide: install, the age
keypair, destination setup, source modes, the systemd units, verification,
restore, and alerting. This file covers the short version and the details that
apply only when deploying from this directory.

## Shape of a run

1. Export — the host's own store, vault namespace included.
2. Archive — tar+gzip of the bundle.
3. Encrypt — `age` to the public recipient; the artifact is checked for the
   age header before it can be uploaded.
4. Upload — Google Drive (service account), Cloudflare R2, or an `rclone`
   remote.
5. Verify — re-read the uploaded object; its size and digest must match what
   was sent.
6. Prune — only after step 5 passes.

A run exits non-zero if any step fails and prunes nothing in that case. The
previous backup set is left untouched.

## Keypair

Generate the age keypair on a machine that is not a MNEMOS host and keep the
private identity there:

```bash
python -m mnemos.tools.styx keygen
```

Set the public `age1...` recipient as `MNEMOS_STYX_AGE_RECIPIENT`. The
service refuses to start if that variable holds a private
`AGE-SECRET-KEY-1...` identity.

## Configuration

`styx.env.example` lists every setting with a comment. Copy it to
`/etc/mnemos/styx.env`, keep it readable by the service user only, and fill
in the destination block you chose.

## Install

```bash
install -m 0640 -o root -g mnemos styx.env.example /etc/mnemos/styx.env
$EDITOR /etc/mnemos/styx.env
install -m 0644 mnemos-styx.service mnemos-styx.timer \
                mnemos-styx-alert@.service /etc/systemd/system/
systemctl daemon-reload

# Prove the pipeline before arming the timer: exports and encrypts, uploads
# nothing.
(set -a; . /etc/mnemos/styx.env; MNEMOS_STYX_DRY_RUN=1 /opt/mnemos/venv/bin/python -m mnemos.tools.styx backup)

systemctl enable --now mnemos-styx.timer
systemctl list-timers mnemos-styx.timer
```

The timer runs at 02:40 with `Persistent=true` and `RandomizedDelaySec=600`.
The service runs as `User=mnemos`, keeps its work directory under `/run`, and
writes its receipts to `/var/lib/styx`.

The `rclone` binary is only needed when the destination is `rclone`; install
it from your distribution package or from <https://rclone.org/install/>.

## Verify

```bash
python -m mnemos.tools.styx verify
```

It prints what the destination holds for this host and which artifacts
retention would keep or prune. It changes nothing.

## Restore

Create the destination with mode 700 so the decrypted tree is private,
then decrypt and extract:

```bash
install -d -m 700 restored
age -d -i identity.txt mnemos-example-host-2026-12-01T020000.mif.tar.gz.age | tar xzf - -C ./restored
find restored -maxdepth 2 -type f
```

A restore can contain vault data, so the destination directory must not be
world-readable.

- `MNEMOS_STYX_SOURCE_MODE=backend` — the archive holds a MIF bundle.
  `mif-manifest.json` records `vault_included` and `vault_redacted`, so you
  can confirm the vault is present before relying on it. Import with
  `mnemos.portability.charon.import_bundle_to_backend(backend, "./restored", preserve_owner=True, redact_vault=False)`.
  `redact_vault=False` is the consent to restore vault memories; without it
  they are left out and counted in the report as `vault_memories_skipped`.
- `MNEMOS_STYX_SOURCE_MODE=http` — the archive holds `export.mpf.json`.
  Import it with `python -m mnemos.tools.memory_import json`
  (`docs/RESTORE-DRILL.md` walks through the full procedure).

## Alerting

`mnemos-styx-alert@.service` is fired by `OnFailure=` on the service and
writes one line to the system log. Point it at the alerting the host already
uses before you rely on the timer unattended.
