#!/usr/bin/env bash
# MNEMOS test databases (MariaDB 11.8, MySQL 9.1, Oracle Free, Db2 Community 12.1.5, PostgreSQL 19 + pgvector) as loopback containers. Usage: test-databases.sh up|down|status [mariadb|mysql|oracle|db2|postgres ...]
# Passwords are generated once into $MNEMOS_TESTDB_ENV (default ~/.config/mnemos-testdbs/dsn.env, mode 600). Never print it;
# source it to get MNEMOS_TEST_{MARIADB,MYSQL,ORACLE,DB2,POSTGRES}_DSN (postgres also sets MNEMOS_TEST_DB and MNEMOS_TEST_PG_DSN, the names older tests read). Db2 needs passwordless sudo podman (setuid binaries, SQL1641N rootless).
set -u
ENVF="${MNEMOS_TESTDB_ENV:-$HOME/.config/mnemos-testdbs/dsn.env}"; mkdir -p "$(dirname "$ENVF")"  # outside any git worktree
ENGINES=("${@:2}"); [ ${#ENGINES[@]} -eq 0 ] && ENGINES=(mariadb mysql oracle db2 postgres)
pw(){ printf 'Aa1%s' "$(head -c 24 /dev/urandom | base64 | tr -dc 'A-Za-z0-9' | head -c 16)"; }
touch "$ENVF"; chmod 600 "$ENVF"
getv(){ grep "^$1=" "$ENVF" | head -1 | cut -d= -f2-; }
setv(){ grep -q "^$1=" "$ENVF" || echo "$1=$2" >> "$ENVF"; }
setv MARIADB_PW "$(pw)"; setv MYSQL_PW "$(pw)"; setv ORACLE_PW "$(pw)"; setv DB2_PW "$(pw)"; setv POSTGRES_PW "$(pw)"
wait_log(){ local c=$1 pat=$2 max=$3; for i in $(seq 1 "$max"); do podman logs "$c" 2>&1 | grep -q "$pat" && return 0; sleep 5; done; return 1; }
up_mariadb(){
  podman rm -f lcdb-mariadb >/dev/null 2>&1
  podman run -d --name lcdb-mariadb -p 127.0.0.1:53306:3306 -e MARIADB_ROOT_PASSWORD="$(getv MARIADB_PW)" -e MARIADB_DATABASE=mnemos_test \
    -e MARIADB_USER=mnemos -e MARIADB_PASSWORD="$(getv MARIADB_PW)" docker.io/library/mariadb:11.8 >/dev/null 2>&1
  wait_log lcdb-mariadb "port: 3306" 60 || { echo "mariadb: not ready"; return 1; }
  # Contract tests create per-test scratch databases, so the test user needs server-wide rights (loopback-only test container).
  podman exec lcdb-mariadb mariadb -uroot -p"$(getv MARIADB_PW)" -e "GRANT ALL ON *.* TO mnemos@\"%\"" >/dev/null 2>&1 || { echo "mariadb: grant failed"; return 1; }
  sed -i '/^MNEMOS_TEST_MARIADB_DSN=/d' "$ENVF"; echo "MNEMOS_TEST_MARIADB_DSN=mariadb://mnemos:$(getv MARIADB_PW)@127.0.0.1:53306/mnemos_test" >> "$ENVF"
  echo "mariadb: up ($(podman exec lcdb-mariadb mariadb --version 2>/dev/null | cut -c1-60))"
}
up_mysql(){
  podman rm -f lcdb-mysql >/dev/null 2>&1
  podman run -d --name lcdb-mysql -p 127.0.0.1:53307:3306 -e MYSQL_ROOT_PASSWORD="$(getv MYSQL_PW)" -e MYSQL_DATABASE=mnemos_test \
    -e MYSQL_USER=mnemos -e MYSQL_PASSWORD="$(getv MYSQL_PW)" docker.io/library/mysql:9.1 --character-set-server=utf8mb4 --collation-server=utf8mb4_unicode_ci >/dev/null 2>&1
  wait_log lcdb-mysql "ready for connections.*port: 3306" 60 || { echo "mysql: not ready"; return 1; }
  # Contract tests create per-test scratch databases, so the test user needs server-wide rights (loopback-only test container).
  podman exec lcdb-mysql mysql -uroot -p"$(getv MYSQL_PW)" -e "GRANT ALL ON *.* TO mnemos@\"%\"" >/dev/null 2>&1 || { echo "mysql: grant failed"; return 1; }
  sed -i "/^MNEMOS_TEST_MYSQL_DSN=/d" "$ENVF"; echo "MNEMOS_TEST_MYSQL_DSN=mysql://mnemos:$(getv MYSQL_PW)@127.0.0.1:53307/mnemos_test" >> "$ENVF"
  echo "mysql: up ($(podman exec lcdb-mysql mysql --version 2>/dev/null | cut -c1-60))"
}
up_oracle(){
  podman rm -f lcdb-oracle >/dev/null 2>&1
  podman run -d --name lcdb-oracle -p 127.0.0.1:51521:1521 -e ORACLE_PWD="$(getv ORACLE_PW)" container-registry.oracle.com/database/free:latest >/dev/null 2>&1
  wait_log lcdb-oracle "DATABASE IS READY TO USE" 120 || { echo "oracle: not ready"; return 1; }
  podman exec -i lcdb-oracle sqlplus -s "sys/$(getv ORACLE_PW)@//localhost:1521/FREEPDB1 as sysdba" >/dev/null 2>&1 <<SQL
CREATE USER MNEMOS IDENTIFIED BY "$(getv ORACLE_PW)" QUOTA UNLIMITED ON USERS;
GRANT CONNECT, RESOURCE, CREATE VIEW, CREATE SEQUENCE, CREATE TRIGGER, CREATE PROCEDURE, DB_DEVELOPER_ROLE TO MNEMOS;
GRANT CREATE USER, DROP USER TO MNEMOS;
GRANT SELECT ON DBA_USERS TO MNEMOS;
GRANT CREATE SESSION, CREATE TABLE TO MNEMOS WITH ADMIN OPTION;
EXIT;
SQL
  sed -i '/^MNEMOS_TEST_ORACLE_DSN=/d' "$ENVF"; echo "MNEMOS_TEST_ORACLE_DSN=oracle://MNEMOS:$(getv ORACLE_PW)@127.0.0.1:51521/FREEPDB1" >> "$ENVF"
  echo "oracle: up"
}
up_db2(){
  # Db2 needs setuid binaries (SQL1641N under rootless podman): run rootful.
  sudo -n podman rm -f lcdb-db2 >/dev/null 2>&1
  sudo -n podman run -d --name lcdb-db2 --privileged -p 127.0.0.1:55000:50000 -e LICENSE=accept -e DB2INSTANCE=db2inst1 -e DB2INST1_PASSWORD="$(getv DB2_PW)" \
    -e DBNAME=MNEMOS -e BLU=false -e ENABLE_ORACLE_COMPATIBILITY=false -e UPDATEAVAIL=NO -e TO_CREATE_SAMPLEDB=false -e REPODB=false \
    icr.io/db2_community/db2:12.1.5.0 >/dev/null 2>&1
  for i in $(seq 1 120); do
    sudo -n podman logs lcdb-db2 2>&1 | grep -q "Setup has completed" && break; sleep 5
  done
  # The image creates MNEMOS on 4K pages; MNEMOS needs 32K tablespaces (SQL0286N otherwise).
  sudo -n podman exec lcdb-db2 su - db2inst1 -c "db2start >/dev/null 2>&1; db2 force application all >/dev/null 2>&1; db2 drop database MNEMOS >/dev/null 2>&1; db2 \"CREATE DATABASE MNEMOS USING CODESET UTF-8 TERRITORY US PAGESIZE 32768\"" >/dev/null 2>&1 \
    || { echo "db2: create 32K database failed"; return 1; }
  sed -i '/^MNEMOS_TEST_DB2_DSN=/d' "$ENVF"; echo "MNEMOS_TEST_DB2_DSN=db2://db2inst1:$(getv DB2_PW)@127.0.0.1:55000/MNEMOS" >> "$ENVF"
  echo "db2: up (rootful)"
}
up_postgres(){
  podman rm -f lcdb-postgres >/dev/null 2>&1
  podman run -d --name lcdb-postgres -p 127.0.0.1:55432:5432 -e POSTGRES_USER=mnemos_user -e POSTGRES_PASSWORD="$(getv POSTGRES_PW)" -e POSTGRES_DB=mnemos_test \
    docker.io/pgvector/pgvector:pg19 >/dev/null 2>&1
  wait_log lcdb-postgres "database system is ready to accept connections" 24 || { echo "postgres: not ready"; return 1; }
  sleep 3
  podman exec lcdb-postgres psql -U mnemos_user -d mnemos_test -c "CREATE EXTENSION IF NOT EXISTS vector; CREATE ROLE mnemos NOLOGIN; GRANT mnemos TO mnemos_user" >/dev/null 2>&1 || { echo "postgres: pgvector extension failed"; return 1; }
  local dsn="postgresql://mnemos_user:$(getv POSTGRES_PW)@127.0.0.1:55432/mnemos_test"
  sed -i '/^MNEMOS_TEST_POSTGRES_DSN=/d;/^MNEMOS_TEST_DB=/d;/^MNEMOS_TEST_PG_DSN=/d' "$ENVF"
  printf 'MNEMOS_TEST_POSTGRES_DSN=%s\nMNEMOS_TEST_DB=%s\nMNEMOS_TEST_PG_DSN=%s\n' "$dsn" "$dsn" "$dsn" >> "$ENVF"
  echo "postgres: up ($(podman exec lcdb-postgres postgres --version 2>/dev/null | cut -c1-50))"
}
case "${1:-status}" in
  up) rc=0; for e in "${ENGINES[@]}"; do up_$e || rc=1; done; exit $rc ;;
  down) for e in "${ENGINES[@]}"; do podman rm -f lcdb-$e >/dev/null 2>&1; sudo -n podman rm -f lcdb-$e >/dev/null 2>&1; sed -i "/^MNEMOS_TEST_$(echo $e | tr a-z A-Z)_DSN=/d" "$ENVF"; [ "$e" = postgres ] && sed -i "/^MNEMOS_TEST_DB=/d;/^MNEMOS_TEST_PG_DSN=/d" "$ENVF"; echo "$e: removed"; done ;;
  status) { podman ps -a --format '{{.Names}} {{.Status}}' 2>/dev/null; sudo -n podman ps -a --format '{{.Names}} {{.Status}}' 2>/dev/null; } | grep '^lcdb-' || true ;;
esac
