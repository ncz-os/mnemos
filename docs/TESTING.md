# Live engine databases

Run `scripts/dev/test-databases.sh up` to start disposable test databases.
Use `status` to inspect them and `down` to remove them. Pass engine names
after the command to select a subset. The script binds the services to
loopback and writes a private environment file. Load the DSNs before
running pytest. Live suites skip an engine when its DSN is missing.

| Argument | Local test target | Variable |
|---|---|---|
| `postgres` | PostgreSQL 19 with pgvector | `MNEMOS_TEST_POSTGRES_DSN` |
| `mysql` | MySQL 9.1 | `MNEMOS_TEST_MYSQL_DSN` |
| `mariadb` | MariaDB 11.8 | `MNEMOS_TEST_MARIADB_DSN` |
| `oracle` | Oracle Database Free | `MNEMOS_TEST_ORACLE_DSN` |
| `db2` | Db2 Community 12.1.5 | `MNEMOS_TEST_DB2_DSN` |

SQLite needs no container. The [journal CI job](../.gitlab-ci.yml) also
tests MariaDB 12.3. The local script configures MySQL with
`utf8mb4_unicode_ci`. MySQL Community lacks `VECTOR_DISTANCE`, so use
Enterprise or HeatWave for vector search. Db2 requires rootful Podman
and a database with 32K pages.
