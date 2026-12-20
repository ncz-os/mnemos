#!/usr/bin/env bash
# V8-G03: rehearse the pgvector 0.8.7 (PostgreSQL 16) to 1.0.0 (PostgreSQL 19) move.
# Builds an HNSW cosine index on 0.8.7, dumps it, restores into PostgreSQL 19 with
# pgvector 1.0.0, and checks nearest-neighbour results, plan and REINDEX. Uses two
# disposable podman containers, removed on exit. Needs docker.io/pgvector/pgvector:pg16 and :pg19.
set -u
P=podman; N16=lcg03-pg16; N19=lcg03-pg19
cleanup(){ $P rm -f $N16 $N19 >/dev/null 2>&1; rm -f "${TMPDIR:-$HOME}/mnemos_pgvector_rehearsal_dump.sql"; }
trap cleanup EXIT
$P run -d --name $N16 -e POSTGRES_PASSWORD=x docker.io/pgvector/pgvector:pg16 >/dev/null 2>&1
$P run -d --name $N19 -e POSTGRES_PASSWORD=x docker.io/pgvector/pgvector:pg19 >/dev/null 2>&1
for nm in $N16 $N19; do for i in $(seq 60); do $P exec $nm pg_isready -U postgres >/dev/null 2>&1 && break; sleep 1; done; done; sleep 3
sql(){ $P exec -i $1 psql -U postgres -X -A -t -q -v ON_ERROR_STOP=1 -d ${3:-postgres} -c "$2"; }
must(){ [ -n "$2" ] || { echo "FAIL (empty): $1"; exit 1; }; }
sql $N16 "CREATE EXTENSION vector; CREATE TABLE memories(id int primary key, embedding vector(64)); INSERT INTO memories SELECT g, (SELECT array_agg(random()::real) FROM generate_series(1,64) WHERE g>0)::vector FROM generate_series(1,4000) g; CREATE INDEX idx_memories_embedding ON memories USING hnsw (embedding vector_cosine_ops) WITH (m = 16, ef_construction = 64); ANALYZE memories;" >/dev/null || { echo SETUP FAIL; exit 1; }
v16=$(sql $N16 "select extversion from pg_extension where extname='vector'"); must v16 "$v16"; echo "source pg16 pgvector: $v16 ($(sql $N16 "show server_version"))"
QX="SELECT string_agg(id::text, ',' ORDER BY d) FROM (SELECT id, embedding <=> (SELECT embedding FROM memories WHERE id=7) d FROM memories ORDER BY embedding <=> (SELECT embedding FROM memories WHERE id=7) LIMIT 10) s"
exact(){ $P exec -i $1 psql -U postgres -X -A -t -q -d postgres -c "SET enable_indexscan=off; SET enable_bitmapscan=off; $QX" | tail -1; }
idx(){ $P exec -i $1 psql -U postgres -X -A -t -q -d postgres -c "SET hnsw.ef_search=400; SET enable_seqscan=off; $QX" | tail -1; }
s_ex=$(exact $N16); s_ix=$(idx $N16); must s_ex "$s_ex"; must s_ix "$s_ix"
echo "pg16/0.8.7 hnsw top10 == exact: $([ "$s_ex" = "$s_ix" ] && echo YES || echo NO) -> $s_ex"
D=${TMPDIR:-$HOME}/mnemos_pgvector_rehearsal_dump.sql
$P exec $N16 pg_dump -U postgres -d postgres --no-owner > $D; [ -s $D ] || { echo dump empty; exit 1; }
sed -n '/CREATE EXTENSION/p;/USING hnsw/p' $D
$P exec -i $N19 psql -U postgres -X -q -v ON_ERROR_STOP=1 -d postgres < $D 2>&1 | grep -i error | head
v19=$(sql $N19 "select extversion from pg_extension where extname='vector'"); must v19 "$v19"; echo "restored pg19 pgvector: $v19 ($(sql $N19 "show server_version"))"
echo "row count: $(sql $N19 'select count(*) from memories')"
d_ex=$(exact $N19); d_ix=$(idx $N19); must d_ex "$d_ex"; must d_ix "$d_ix"
echo "pg16 exact == pg19 exact: $([ "$s_ex" = "$d_ex" ] && echo YES || echo NO)"
echo "pg19/1.0.0 hnsw top10 == exact: $([ "$d_ix" = "$d_ex" ] && echo YES || echo NO)"
echo "plan uses index: $($P exec -i $N19 psql -U postgres -X -A -t -q -d postgres -c "SET enable_seqscan=off; EXPLAIN SELECT id FROM memories ORDER BY embedding <=> (SELECT embedding FROM memories WHERE id=7) LIMIT 10" | grep -c idx_memories_embedding)"
echo "iterative_scan GUC on 1.0.0: $($P exec -i $N19 psql -U postgres -X -A -t -q -d postgres -c "SET hnsw.iterative_scan='strict_order'; SHOW hnsw.iterative_scan" | tail -1)"
sql $N19 "REINDEX INDEX idx_memories_embedding" >/dev/null && echo "REINDEX on 1.0.0 ok; top10 == exact: $([ "$(idx $N19)" = "$d_ex" ] && echo YES || echo NO)"
echo "SQL update path files in pg16 image: $($P exec $N16 sh -c 'ls /usr/share/postgresql/16/extension | grep -c "vector--0.8.7--1.0.0"')  (0.8.7--1.0.0 script is shipped only in pg17+ images)"
