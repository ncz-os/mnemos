# Deploy NCZ MNEMOS in production

Use the versioned enterprise image on amd64 or arm64. Db2 requires amd64.
Pull the exact image before scheduling downtime. A source tag alone does
not guarantee that an image was published.

```sh
image=ghcr.io/ncz-os/mnemos-enterprise:8.0.2
docker pull "$image"
```

## Choose storage and prepare the environment

Create a private `mnemos.env` file readable only by the operator. Keep it
out of version control. This example stores SQLite data in a named volume
mounted at the image's data directory.

```dotenv
MNEMOS_PROFILE=server
MNEMOS_AUTH_ENABLED=true
MNEMOS_WORKERS=1
MNEMOS_DATABASE_DSN=sqlite:////data/mnemos.db
```

For an external database, replace the DSN with the connection string
for the provisioned database. For example, use
`postgres://<user>:<password>@db.example.com:5432/mnemos` for PostgreSQL
with pgvector. The [install guide](INSTALL.md) also lists the MySQL,
MariaDB, Oracle and Db2 schemes. Confirm the database account can apply
startup migrations. Preserve the environment file and any [audit signing
keys](AUDIT_CHAIN.md) separately from the database backup.

## Start and verify

```sh
docker run -d --name mnemos --restart unless-stopped \
  --env-file mnemos.env -v mnemos-data:/data \
  -p 127.0.0.1:5002:5002 "$image"
docker logs mnemos
curl -fsS http://localhost:5002/health
docker exec mnemos mnemos doctor
```

Allow provisioning to finish. Check the startup logs for the selected
backend and the health response for the expected `version` and
`database_connected` set to `true`. Use `mnemos doctor` to check installed
extras. Test an authenticated read of a known record before routing traffic. Keep the published port on loopback and
configure [remote access](REMOTE_ACCESS.md) separately if needed.

## Schedule upkeep in exactly one API process

Scheduling defaults to off. To enable it, add these settings only to the
environment of one API instance running with `MNEMOS_WORKERS=1`. Leave
scheduling disabled everywhere else. The example queues hourly discovery
for the example namespace. Confirm with `mnemos doctor` that the MORPHEUS
extra is installed. Discovery skips unavailable queues.

```dotenv
MNEMOS_PINAKES_LIFECYCLE_ENABLED=true
MNEMOS_MORPHEUS_SCHEDULED_ENABLED=true
MNEMOS_PINAKES_SCHEDULER_NAMESPACES=example
MNEMOS_PINAKES_SCHEDULER_MORPHEUS_INTERVAL_SECONDS=3600
```

For compilation, first configure an approved [model endpoint](PINAKES.md#compiling-raw-memories-with-a-model).
The model receives source text. Set
`MNEMOS_PINAKES_SCHEDULER_DAILY_TOKEN_BUDGET` and a positive
`MNEMOS_PINAKES_SCHEDULER_COMPILE_INTERVAL_SECONDS`. Leave either interval
at zero to skip that task. Recreate the container after changing the file
and check the logs for the namespace and outcome. Each process tracks its
own schedule, so overlapping schedulers can duplicate model calls.

## Upgrade

1. Read the [changelog](../CHANGELOG.md) and rehearse startup and restore
   on a database copy with scheduling disabled. Save the previous image
   locally, its exact reference, the environment file and the volume mapping.
   Older image tags may no longer be available.
2. Pull the target version. Drain traffic and stop writes, including the
   scheduler. Run `docker stop mnemos`. Back up the stopped SQLite volume
   or take a consistent external database backup. Verify the restore point.
3. Run `docker rename mnemos mnemos-previous` and keep it stopped. Disable
   scheduling in the new environment file. Set `image` to the pulled version and repeat the start and verification steps.
   Startup can apply migrations. Check the logs and a representative search
   before allowing writes. After validation, restore its settings on one process and recreate that container.

## Roll back

Stop traffic and run `docker stop mnemos`. Preserve the failed database and
logs. Account for writes since the backup before restoring, since restoring
an earlier snapshot loses later changes. Restore the matching pre-upgrade
database or volume, configuration and keys before starting the previous
container. Builds older than 8.0 cannot verify version 3 audit payloads.

```sh
docker rename mnemos mnemos-failed
docker rename mnemos-previous mnemos
docker start mnemos
```

Repeat the health, backend and authenticated read checks. Confirm only one
scheduler is active before reopening traffic.
