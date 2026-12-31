# STYX — encrypted per-host backup of NCZ MNEMOS data

STYX is a backup tool that ships with `mnemos-core`. On each host it exports
that host's own MNEMOS store, encrypts the export, uploads it to a destination
the operator configures, and prunes older artifacts on a
grandfather-father-son schedule. A run exits non-zero on any failed check and
never reports a partial success.

This page is the single entry point for STYX. It covers:

- [Install](#install)
- [The age keypair](#the-age-keypair)
- [Configure a destination](#configure-a-destination)
- [Choose a source mode](#choose-a-source-mode)
- [Schedule it with systemd](#schedule-it-with-systemd)
- [Run it by hand](#run-it-by-hand)
- [What a run checks](#what-a-run-checks)
- [Verify a destination](#verify-a-destination)
- [Restore](#restore)
- [Alerting](#alerting)
- [Running two destinations from one host](#running-two-destinations-from-one-host)

Code: `mnemos/tools/styx/` — `config.py`, `crypto.py`, `destination.py`,
`drive.py`, `errors.py`, `retention.py`, `runner.py`, `source.py`,
`__main__.py`. Deploy assets: `deploy/styx/` —
`styx.env.example`, `mnemos-styx.service`, `mnemos-styx.timer`,
`mnemos-styx-alert@.service`. There is also a short deployment note in
`deploy/styx/README.md`.

STYX is part of the base `mnemos-core` distribution; it is not an optional
extra. The enterprise container image includes it. Its Python dependencies
(`pyrage` for encryption, `boto3` for the R2 destination, the Google client
libraries for the Drive destinations) are resolved at call time and report a
clear error when missing.

## Install

STYX ships with `mnemos-core`, so a host that already runs `mnemos serve`
has the code. Two things still have to be provided per host:

1. The Python interpreter that runs STYX must be able to import `mnemos`.
   The shipped unit calls `/opt/mnemos/venv/bin/python -m mnemos.tools.styx
   backup`; change `ExecStart` if the install lives elsewhere.
2. The `rclone` binary, only when `MNEMOS_STYX_DESTINATION=rclone`. Get it
   from your distribution package or from <https://rclone.org/install/>.
   STYX reports a config error when the destination is `rclone` and the
   binary is not on `PATH`.

Copy the configuration template and the units:

```bash
install -m 0640 -o root -g mnemos deploy/styx/styx.env.example /etc/mnemos/styx.env
$EDITOR /etc/mnemos/styx.env
install -m 0644 deploy/styx/mnemos-styx.service \
                  deploy/styx/mnemos-styx.timer \
                  deploy/styx/mnemos-styx-alert@.service \
                  /etc/systemd/system/
systemctl daemon-reload
```

The configuration file holds destination credentials, so keep it readable by
the service user only (`chown root:mnemos`, `chmod 0640`). The age value in
it is a public recipient and is not itself sensitive.

## The age keypair

STYX encrypts with `age` through `pyrage`. Only the **public** recipient is
ever present on a host; the private identity is generated once, offline, and
kept off any host that runs STYX.

Generate a keypair on a machine that is not a MNEMOS host:

```bash
python -m mnemos.tools.styx keygen
```

It prints two values:

- `AGE-SECRET-KEY-1...` — the private identity. Store it in at least two
  physically separate places. It is the only thing that can decrypt a STYX
  artifact; without it the artifacts cannot be restored.
- `age1...` — the public recipient. Set it as
  `MNEMOS_STYX_AGE_RECIPIENT` in `styx.env` on every host.

Configuration validation refuses to start if
`MNEMOS_STYX_AGE_RECIPIENT` is set to an `AGE-SECRET-KEY-1...` value or to
anything that does not begin with `age1`
(`mnemos/tools/styx/config.py`, `StyxConfig.__post_init__`).

Check the round trip before trusting the pair:

```bash
echo canary | age -e -r age1YOUR_RECIPIENT | age -d -i identity.txt
```

If that does not print `canary`, fix the keypair before scheduling anything.

## Configure a destination

`MNEMOS_STYX_DESTINATION` selects the upload target. Three values are
accepted; the default is `gdrive-service-account`.

| Destination | `MNEMOS_STYX_DESTINATION` | Required settings | One-time setup |
|---|---|---|---|
| Google Drive with a GCP service account | `gdrive-service-account` (default) | `MNEMOS_STYX_GDRIVE_FOLDER_ID`, `MNEMOS_STYX_GDRIVE_CREDENTIALS_JSON` | GCP project, Drive API enabled, service account key, folder shared with the service account |
| Cloudflare R2 (S3-compatible) | `r2` | `MNEMOS_STYX_R2_ACCOUNT_ID`, `MNEMOS_STYX_R2_BUCKET`, `MNEMOS_STYX_R2_ACCESS_KEY_ID`, `MNEMOS_STYX_R2_SECRET_ACCESS_KEY`; optional `MNEMOS_STYX_R2_PREFIX` | R2 bucket plus a scoped API token |
| An existing `rclone` remote | `rclone` | `MNEMOS_STYX_RCLONE_REMOTE` (for example `gdrive-personal:mnemos-backups`) | `rclone config`, run once |

`MNEMOS_STYX_GDRIVE_CREDENTIALS_JSON` accepts either the JSON document or a
path to a file that contains it. Prefer the path form so the credential does
not appear in `systemctl show` output.

### Google Drive with a service account

STYX uses service-account credentials with the `drive.file` scope
(`mnemos/tools/styx/drive.py`, `DRIVE_SCOPES`). `drive.file` limits access to
files the service account itself created.

1. Create or choose a GCP project and enable the Google Drive API.
2. Create a service account and add a JSON key. No project-level IAM role is
   needed; access is granted by sharing the folder.
3. Create a folder in the target Drive and share it with the service
   account's address with edit access.
4. Copy the folder id from the folder URL into `MNEMOS_STYX_GDRIVE_FOLDER_ID`.

A folder id is required, not defaulted: a service account has no useful
"My Drive" of its own, so an upload with no explicit folder is a config
error.

### Cloudflare R2

1. Create a bucket dedicated to STYX backups. Do not point STYX at a bucket
   that serves another purpose; a shared bucket makes it easy to prune the
   wrong objects.
2. Create an R2 API token scoped to object read and write on that one bucket.
   Note the access key id and secret access key.
3. Set `MNEMOS_STYX_R2_ACCOUNT_ID` to the Cloudflare account id and
   `MNEMOS_STYX_R2_BUCKET` to the bucket name.
4. Optionally set `MNEMOS_STYX_R2_PREFIX` to keep STYX artifacts under a key
   prefix. Listing and pruning stay inside that prefix.

STYX uploads each bundle with a single-part `PUT` and compares the returned
object's `ETag` against the local MD5 of the artifact it sent
(`CloudflareR2Destination` in `mnemos/tools/styx/destination.py`).

### rclone remote

`rclone` owns the OAuth flow and token storage for the remote. STYX never
reads that configuration itself; it shells out to the `rclone` binary with a
fixed argument list.

1. Run `rclone config` on a machine that has a browser (or use
   `rclone authorize` for a headless flow) and create a remote.
2. Copy `rclone.conf` to the host if you configured it elsewhere.
3. Create a folder for the backups, for example
   `rclone mkdir gdrive-personal:mnemos-backups`.
4. Set `MNEMOS_STYX_RCLONE_REMOTE=gdrive-personal:mnemos-backups`.

STYX reads the artifact back with `rclone lsjson --hash` and compares the
remote md5 with the local one (`RcloneDestination` in the same module).

## Choose a source mode

`MNEMOS_STYX_SOURCE_MODE` selects how the host's data is exported. Both modes
export only the host's own store.

| Value | Use it for | Settings |
|---|---|---|
| `backend` (default) | A host whose store is SQLite | `MNEMOS_STYX_SQLITE_PATH` — path to the store file |
| `http` | A host running a pooled backend (Oracle, PostgreSQL, Db2, MySQL, MariaDB) | `MNEMOS_STYX_HTTP_ENDPOINT` — the host's own `/v1/export`; optional `MNEMOS_STYX_HTTP_TOKEN` |

- **`backend`** opens the SQLite store in process and exports it through
  `mnemos.portability.charon.export_bundle_from_backend` with the vault
  namespace and archived memories included. The export refuses to continue if
  the manifest reports `vault_included: false`, a redacted vault, a missing
  sidecar, a `truncated` one, or archived memories without their text.
- **`http`** streams this host's own export route. The endpoint must be
  loopback (`127.0.0.1`, `::1`, or `localhost`); a non-loopback endpoint is
  rejected unless `backup --allow-remote-http` is passed. The client requests
  the streaming export, including graph rows that belong to no memory,
  validates every page against the completion marker, refuses an archived
  memory that arrives without its text,
  and writes a restorable MPF envelope before encryption.
  For a full backup, use the export URL without owner, namespace, category
  or deletion-log filters. STYX preserves these filters when present and
  reports a warning in the receipt. If a filter is present or any memory
  page lacks confirmation that secrets were included, STYX keeps older
  artifacts on that run.

The endpoint is required to be loopback by default so that a mistyped
address cannot turn a per-host backup into a pull of another instance. Set
`MNEMOS_STYX_HTTP_TOKEN` to the local API token the export route requires.

## Schedule it with systemd

The shipped units are:

| Unit | Role |
|---|---|
| `mnemos-styx.service` | `Type=oneshot`; runs `python -m mnemos.tools.styx backup` as `User=mnemos` with `EnvironmentFile=/etc/mnemos/styx.env` |
| `mnemos-styx.timer` | `OnCalendar=*-*-* 02:40:00`, `Persistent=true`, `RandomizedDelaySec=600` |
| `mnemos-styx-alert@.service` | Instanced unit fired by `OnFailure=` on the service |

Enable the timer:

```bash
systemctl enable --now mnemos-styx.timer
systemctl list-timers mnemos-styx.timer
```

The service unit already sets the hardening STYX relies on:
`PrivateTmp=true`, `StateDirectory=styx` with mode `0700`,
`RuntimeDirectory=styx`, `MNEMOS_STYX_WORK_DIR=/run/styx`,
`MNEMOS_STYX_RECEIPT_DIR=/var/lib/styx`, `ProtectSystem=strict`,
`ProtectHome=true`, `UMask=0077`, and `NoNewPrivileges=true`. The work
directory holds the cleartext bundle between export and encryption, which is
why it lives under `/run`.

`Persistent=true` means a host that was powered off at the scheduled time
runs one backup after it comes back instead of skipping the day.

To change the schedule for one host, use a drop-in rather than editing the
packaged unit:

```bash
systemctl edit mnemos-styx.timer
```

## Run it by hand

The CLI is `python -m mnemos.tools.styx` with three subcommands:

| Subcommand | What it does |
|---|---|
| `backup` | Runs one full backup (export, encrypt, upload, verify, prune) |
| `keygen` | Prints a new age keypair |
| `verify` | Lists the artifacts the destination holds for this host and shows what retention would keep and prune |

Options:

- `-v` / `--verbose` — debug-level logging.
- `backup --keep-workdir` — leave the cleartext work directory in place.
  It contains secrets; remove it once you are done.
- `backup --allow-remote-http` — permit a non-loopback http source endpoint.

Process exit codes are the interface the scheduler reads: `0` only for a
fully verified backup (or a completed dry run), `1` for any failure. A `backup`
prints its JSON receipt to standard output.

A first run should be a dry run. In `styx.env` set `MNEMOS_STYX_DRY_RUN=1`;
the run then exports and encrypts but never uploads or prunes. Check the
journal, and when the receipt reports `ok`, remove the flag and run once by
hand:

```bash
systemctl start mnemos-styx.service
journalctl -u mnemos-styx.service -f
```

## What a run checks

`run_backup` (`mnemos/tools/styx/runner.py`) performs these steps in order,
and each gate must pass before the next step starts:

1. The export produced at least `MNEMOS_STYX_MIN_RECORDS` records.
2. The archive is not zero bytes.
3. The encrypted artifact begins with the age header (`age-encryption.org/v1`).
   This proves the artifact is ciphertext, not the cleartext bundle.
4. The encrypted artifact is at least `MNEMOS_STYX_MIN_BYTES` bytes.
5. After upload, a re-read of the destination reports a non-zero size equal
   to the bytes sent, a digest is present, and the digest equals the local
   MD5.

Pruning runs only after gate 5 passes, so a failed run leaves the existing
backup set untouched. Every run, successful or not, writes
`styx-last-run.json` into `MNEMOS_STYX_RECEIPT_DIR` (or the work directory
when that is unset). A failed receipt records `ok: false` and
`error: backup_failed`.

Setting `MNEMOS_STYX_MIN_RECORDS` close to the host's real record count is
the check that catches a truncated export. An export that suddenly returns a
handful of records instead of thousands is a broken export, and only the
floor will fail it.

### Retention

Retention keeps the newest artifact in each of the most recent day, week, and
month buckets (`mnemos/tools/styx/retention.py`, `plan_retention`):

| Variable | Default | Meaning |
|---|---|---|
| `MNEMOS_STYX_RETAIN_DAILY` | 14 | Day buckets kept |
| `MNEMOS_STYX_RETAIN_WEEKLY` | 8 | ISO-week buckets kept |
| `MNEMOS_STYX_RETAIN_MONTHLY` | 12 | Month buckets kept |

Bucketing by day, week, and month rather than counting files means several
runs on one day still use one daily slot. Artifacts whose names carry no
recognisable timestamp are always kept. Only objects named
`mnemos-<host>-<timestamp>.mif.tar.gz.age` are counted and pruned.

## Verify a destination

`verify` reads the destination, plans retention with the configured limits,
and prints a JSON object with `host_label`, `destination`, `total`,
`would_keep`, and `would_prune`. It changes nothing. When the destination is
Google Drive, the output keeps the top-level `folder_id` field.

```bash
python -m mnemos.tools.styx verify
```

It exits `1` and prints a message on standard error when it finds no
artifacts for this host. A container deployment can run it inside the
container with the same environment variables the service uses.
For the [production container](DEPLOY_PRODUCTION.md), run
`docker exec mnemos python -m mnemos.tools.styx verify` with STYX configured.

## Restore

A STYX artifact is an age file wrapping a gzipped tar. Create the destination
with mode 700 so the decrypted tree is private, then decrypt and extract it:

```bash
install -d -m 700 restored
age -d -i identity.txt mnemos-example-host-2026-12-01T020000.mif.tar.gz.age | tar xzf - -C ./restored
find restored -maxdepth 2 -type f
```

A restore can contain vault data, so the destination directory must not be
world-readable.

What the archive contains depends on the source mode that produced it.

- **`backend` mode** produces a MIF bundle: concept Markdown files grouped by
  type plus a `mif-manifest.json` index. The manifest records
  `vault_included` and `vault_redacted`. Import it with
  `mnemos.portability.charon.import_bundle_to_backend`, which takes a backend
  object and the extracted directory:

  ```python
  from mnemos.portability import charon

  report = await charon.import_bundle_to_backend(
      backend,
      "./restored",
      preserve_ids=True,
      preserve_owner=True,
      redact_vault=False,
  )
  ```

  `preserve_owner=True` keeps the recorded owners, groups and modes; without it
  every row is written for the caller.
  `redact_vault=False` is the consent to restore the vault namespace. It is
  honored only together with `preserve_owner=True` and a manifest that records
  `vault_included: true` and `vault_redacted: false`. Without it vault
  memories are left out and the report counts them in
  `vault_memories_skipped`; check that the key is absent after a full restore.
  `preserve_ids=True` keeps the original ids. A re-import of the same bundle
  skips rows that already exist instead of failing.

  A full bundle carries the deletion records in its scope, and a trusted
  restore writes them to the target's deletion log. Memories deleted
  before the backup are not in the bundle. Deletion requests still in progress
  are not carried.

  A backup warns, and prunes no older artifact, while archived memories have
  their text but no archive entry: such a memory cannot be unarchived after a
  restore. Unarchive cannot be repaired by the restore itself; either restore
  the missing `memory_archive` rows from an earlier store, or clear
  `archived_at` on those rows to keep them as live memories.

- **`http` mode** produces `export.mpf.json`, an MPF envelope. Import it with
  the standard portability tool:

  ```bash
  python -m mnemos.tools.memory_import json \
    --file ./restored/export.mpf.json \
    --preserve-metadata \
    --endpoint http://mnemos-target:5002 \
    --api-key "$MNEMOS_API_TOKEN"
  ```

  Replace `http://mnemos-target:5002` with the base URL of the instance you
  are importing into. Keep it one shell word: if the URL contains characters
  such as `&`, `<`, `>`, or `?`, wrap the whole value in single quotes
  (`--endpoint 'https://...'`).

  `--preserve-metadata` keeps ids, owners, namespaces, and timestamps, and
  needs a root token. A file over the request limit (4 MiB, below the server's
  5 MiB `MAX_BODY_BYTES`) is sent in several requests. Independent deletions
  go first. Consolidated memories travel with their targets, and each memory
  travels with its history, graph, compression rows and related deletions.
  Each request is its own transaction. A group over the limit stops
  the restore before anything is sent. Raise `MAX_BODY_BYTES` on the server and
  `MNEMOS_IMPORT_REQUEST_BYTES` for the command. A trusted restore also puts
  back tags, consolidation, derivation and replica state. Vectors and recall
  counters are not carried: vectors are computed again and counters start over.
  In the deletion log, each entry is added to the target's deletion log unless it is
  already there or a memory still holds that id, including during the
  deletion grace period. The restore reports conflicts and leaves the memory in place.
  The command can be run again; rows that already match are skipped.

Do a restore drill against a non-production target before you need one in
earnest. `docs/RESTORE-DRILL.md` is the runbook for importing an export into
a target instance, checking counts, spot-checking records, and cleaning up
test imports.

## Alerting

`mnemos-styx.service` declares `OnFailure=mnemos-styx-alert@%n.service`. The
shipped `mnemos-styx-alert@.service` is a minimal unit: it writes one line to
the system log with `logger -p daemon.err`. Wire it to the alerting the host
already uses (mail, a webhook, a monitoring system) before you rely on the
timer unattended. Replace its `ExecStart` and keep the `%i` instance name so
the failing unit is named in the alert.

Two other signals are available without changing the unit:

- `systemctl list-timers mnemos-styx.timer` shows the last and next run.
- The receipt file named in the previous section records whether the last run
  succeeded and, on failure, that it failed.

`mnemos-styx.service` also carries `After=mnemos-api.service` for hosts in
`http` source mode. `After=` only orders startup; it does not start the API or
prove it is ready. Ensure the API is running and healthy before the backup
runs.

## Running two destinations from one host

The packaged service and timer assume one destination per host. To back up
to two destinations from one host, run two independent pairs:

- two environment files, for example `/etc/mnemos/styx-r2.env` and
  `/etc/mnemos/styx-rclone.env`, each using the same keys as
  `styx.env.example` with one `MNEMOS_STYX_DESTINATION` value;
- two service and timer pairs with different `OnCalendar` times so the runs
  do not overlap, each pointing `EnvironmentFile=` at its own file.

If MNEMOS runs in a container on that host, the service can run STYX inside
the container with `podman exec`. Pass each required variable as a bare
`-e VARNAME` so the value comes from the unit's `EnvironmentFile=`. For the
`rclone` destination, mount the host's `rclone.conf` into the container so
the container's `rclone` binary can see the configured remote.

## Related pages

- `deploy/styx/README.md` — short deployment note: key ceremony, install
  commands, restore commands.
- [Production deployment](DEPLOY_PRODUCTION.md) covers container configuration and rollback.
- `docs/RESTORE-DRILL.md` — import, validation, and cleanup procedure for
  restoring an export into a target instance.
- `docs/MEMORY_EXPORT_FORMAT.md` — MIF and MPF format reference.
