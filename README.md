> **[GitLab](https://gitlab.com/ncz-os/mnemos) is the primary public source.**
> [GitHub](https://github.com/ncz-os/mnemos) hosts the release mirror,
> [releases](https://github.com/ncz-os/mnemos/releases) and the
> `ghcr.io/ncz-os/mnemos-enterprise` container image.

<p align="center">
  <img src="docs/images/logo.png" alt="MNEMOS" width="400" />
</p>

# MNEMOS

MNEMOS v8.0.2 is a memory service for applications and agents that need
to carry context across sessions. Developers can store notes, search them
and trace an answer back to its sources through the [API](API_DOCUMENTATION.md)
or [MCP tools](docs/MCP_TOOLS.md). Operators choose where the data lives,
which model can read it and when background work runs.

## Start locally

Choose one installation path. The container includes the add-ons and uses
a named volume for SQLite. Pin an exact version (`:8.0.2`) for repeatable starts.

```sh
docker run --rm -p 127.0.0.1:5002:5002 -v mnemos-data:/data \
  -e MNEMOS_DATABASE_DSN=sqlite:////data/mnemos.db \
  ghcr.io/ncz-os/mnemos-enterprise:8.0.2
```

For a core installation with SQLite, use pip in a Python 3.13 or newer
virtual environment. Install `mnemos-core` from the GitLab checkout.

```sh
git clone --branch v8.0.2 https://gitlab.com/ncz-os/mnemos.git
cd mnemos
python -m pip install -e '.[sqlite]'
MNEMOS_SQLITE_PATH=mnemos.db mnemos serve --profile edge --host 127.0.0.1
```

From another terminal, run `curl -fsS http://localhost:5002/health`.
Keep the edge profile on loopback because authentication defaults to off.
See [installation](docs/INSTALL.md), [client connections](docs/connectors/README.md)
and [production deployment](docs/DEPLOY_PRODUCTION.md).

## Storage tested for 8.0

Set `MNEMOS_DATABASE_DSN` at runtime to select one of six engines.
These are test targets. See [live database setup](docs/TESTING.md) and
[backend coverage](docs/BACKEND_PARITY.md) for details.

| Engine | Test configuration |
|---|---|
| SQLite | Local database with sqlite-vec |
| PostgreSQL | 19 with pgvector |
| MySQL | 9.1. Vector distance requires Enterprise or HeatWave |
| MariaDB | 11.8 locally and 12.3 in CI |
| Oracle AI Database | 26ai |
| IBM Db2 | 12.1 on amd64 |

## Working with memory

- [PINAKES](docs/PINAKES.md) compiles notes into records with source citations.
  Enable compilation and supply an OpenAI-compatible base URL and model.
  Compilation leaves records unpublished. Wiki pages go through draft,
  verification and publication, with a confidence check at publication.
- [Scheduled upkeep](docs/PINAKES.md#scheduled-upkeep) can compile uncited notes
  and queue [MORPHEUS](docs/MORPHEUS_JOBS.md) discovery runs by namespace.
  Each task has its own interval. Recompile changed sources manually.
- [Agent packs](docs/design/AGENT_PACK_EXPORT.md) move selected compiled records
  between installations. Import checks the manifest and content hashes and
  brings records in as `compiled`.
- Record a memory's origin, sign its [audit history](docs/AUDIT_CHAIN.md)
  and request [signed recall receipts](docs/RECALL_RECEIPTS.md) to verify
  which results a search returned and in what order.
- [Federation](docs/federation-sleeping-peers.md) backs off retries for
  unreachable peers and can mark power-managed peers as sleeping.
- [KRONOS](docs/KRONOS.md) detects unusual recall patterns and forecasts recall load.
- [GRAEAE](docs/GRAEAE_FEATURES.md) coordinates model consultations.
  [PANTHEON](docs/PANTHEON.md) provides a common interface to model providers.
- [CHARON](docs/CHARON.md) handles MIF and MPF import and export.
  [STYX](docs/STYX.md) backs up exports and verifies stored artifacts.
  Both ship in core.

Browse the [documentation index](docs/README.md) or read the
[release and upgrade notes](CHANGELOG.md).
