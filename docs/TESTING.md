
## Live engine databases

`scripts/dev/test-databases.sh up|down|status [mariadb|mysql|oracle|db2]` starts disposable
MariaDB 11.8, MySQL 9.1, Oracle Free and Db2 Community 12.1.5 containers bound to loopback and writes
`MNEMOS_TEST_MARIADB_DSN`, `MNEMOS_TEST_MYSQL_DSN`, `MNEMOS_TEST_ORACLE_DSN` and `MNEMOS_TEST_DB2_DSN` to
`~/.config/mnemos-testdbs/dsn.env` (mode 600; source it before running pytest). SQLite needs
nothing. Db2 runs as a rootful container because its setuid binaries fail under rootless
podman, and its database must use 32K pages. MySQL needs 9.0+ (8.4 has no VECTOR type); its server default collation must be `utf8mb4_unicode_ci` (the 9.x default `utf8mb4_0900_ai_ci` fails provisioning with error 1267), which the script sets. MySQL Community lacks VECTOR_DISTANCE, so vector search is Enterprise/HeatWave only. Live suites skip an engine whose DSN is unset.
