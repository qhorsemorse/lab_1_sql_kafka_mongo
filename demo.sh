#!/usr/bin/env bash
# End-to-end demonstration of the Lab 1 sync pipeline:
#
#   SQL Database -> Producer -> Kafka Topic -> Consumer -> MongoDB
#
# It runs the two background services, then exercises the two operations the lab
# asks to demonstrate:
#   1. INSERT a new row in SQL -> appears in MongoDB
#   2. UPDATE an existing row (bump updated_at) -> MongoDB document is updated,
#      with NO duplicate created
#   3. (dedup) re-emit an already-seen message -> MongoDB document count unchanged
#
# Usage: ./demo.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# The Python deps (confluent-kafka, psycopg2, pymongo) live in the project
# virtualenv, not the system interpreter. Use its python for every script below.
PY="$SCRIPT_DIR/.venv/bin/python3"

BOOT="localhost:9092"
PGPASSWORD="postgres"
PSQL="psql -h ${PSQL_HOST:-localhost} -p ${PSQL_PORT:-5433} -U postgres -d shopdb -v ON_ERROR_STOP=1"
export PGPASSWORD

export PYTHONUNBUFFERED=1

wait_for() {  # wait_for <n> <cond...>   waits up to n*2s for cond to succeed
    local n="$1"; shift
    for i in $(seq 1 $((n*2))); do
        if "$@" >/dev/null 2>&1; then return 0; fi
        sleep 0.5
    done
    return 1
}

mongo_docs() { "$PY" - <<'PY'
from store import make_store
s = make_store("mongo","mongodb://localhost:27017")
for d in sorted(s._coll.find({}).sort("id"), key=lambda x: x.get("id")):
    print("   Mongo id=%s name=%r price=%s updated=%s" % (
        d["id"], d.get("name"), d.get("price"), d.get("updatedAt")))
print("   => %d document(s)" % s._coll.count_documents({}))
PY
}

echo "############################################################"
echo "# Lab 1 demo: SQL -> Producer -> Kafka -> Consumer -> MongoDB"
echo "############################################################"

# Fresh application state. The stack itself is assumed to already be up
# (start it with ./setup.sh or `docker compose up -d`). We only reset the
# things that make a run repeatable: the producer watermark, consumer offsets,
# the topic, and the sink/state dirs.
running_count=$(docker compose -f docker-compose.yml ps --status running --services 2>/dev/null | wc -l)
if [ "${running_count:-0}" -lt 3 ]; then
    echo "    stack not running; start it first: ./setup.sh" >&2; exit 1
fi
# (re)create the topic empty so both consumer offsets and any stale messages
# are cleared, giving a deterministic first-run seed flow.
"$PY" create_topic.py --topic products --partitions 1 --recreate --reset-group --group products-consumer >/dev/null
rm -rf producer_state mongodata
mkdir -p producer_state mongodata

# The Postgres data volume and Mongo volume persist across restarts, so reset
# the destinations too (SQL rows + Mongo docs) to make the demo repeatable from
# any state. keep the seed rows id=1 (Keyboard,1200) and id=2 (Monitor,3500).
echo "==> Resetting application state (SQL rows + MongoDB docs)"
$PSQL -c "DELETE FROM products;" >/dev/null
$PSQL -c "DELETE FROM product_deletes;" >/dev/null
$PSQL -c "INSERT INTO products (id, name, price, updated_at) VALUES (1,'Keyboard',1200.00,CURRENT_TIMESTAMP),(2,'Monitor',3500.00,CURRENT_TIMESTAMP);" >/dev/null
"$PY" - <<'PY' >/dev/null
from store import make_store
make_store("mongo", "mongodb://localhost:27017")._coll.delete_many({})
PY

echo "==> Starting Consumer (Kafka -> MongoDB)"
"$PY" consumer.py "${BOOT}" products products-consumer mongo "mongodb://localhost:27017" \
    > consumer.log 2>&1 &
CONSUMER=$!
echo "==> Starting Producer (PostgreSQL -> Kafka)"
"$PY" producer.py "host=${PSQL_HOST:-localhost} port=${PSQL_PORT:-5433} dbname=shopdb user=postgres password=postgres" \
    "${BOOT}" products 2000 > producer.log 2>&1 &
PRODUCER=$!

cleanup() {
    echo
    echo "==> Stopping services (producer pid=${PRODUCER}, consumer pid=${CONSUMER})"
    kill ${PRODUCER} ${CONSUMER} 2>/dev/null || true
    wait ${PRODUCER} 2>/dev/null || true
    wait ${CONSUMER} 2>/dev/null || true
}
trap cleanup EXIT

# Let the seeds flow through the pipeline.
echo "==> Waiting for seed rows (id 1, 2) to reach MongoDB..."
if wait_for 20 "$PY" -c 'from store import make_store; import sys; sys.exit(0 if make_store("mongo","mongodb://localhost:27017").count()==2 else 1)'
then
    echo "    ok"
else
    echo "    seeds did not arrive; producer.log:" >&2
    cat producer.log >&2
    exit 1
fi
echo "    documents in MongoDB:"; mongo_docs

# Operation 1: INSERT a new row in SQL
echo
echo "==> [Test 1] INSERT new row id=99 in SQL"
$PSQL -c "INSERT INTO products (id, name, price) VALUES (99, 'Widget', 500);" >/dev/null

# Operation 2: UPDATE an existing row (bump updated_at)
echo "==> [Test 2] UPDATE row id=1 (price=999, bump updated_at)"
$PSQL -c "UPDATE products SET price=999.00, updated_at = updated_at + interval '1 second' WHERE id=1;" >/dev/null

# Wait for both changes to propagate.
wait_for 20 "$PY" -c 'from store import make_store; import sys; c=make_store("mongo","mongodb://localhost:27017")._coll; d99=c.find_one({"id":99}); d1=c.find_one({"id":1}); sys.exit(0 if (d99 and d1 and float(d1.get("price"))==999.0) else 1)'

echo "    documents in MongoDB after insert + update:"; mongo_docs

# Operation 3: dedup - re-emit an already-seen message (id=99).
echo
echo "==> [Test 3] Re-emit message id=99 (simulate at-least-once re-delivery)"
"$PY" - <<'PY'
from confluent_kafka import Producer
p = Producer({"bootstrap.servers":"localhost:9092"})
p.produce("products", key="99", value='{"id":99,"name":"Widget","price":500.0,"updatedAt":"REPLAY"}')
p.flush(5)
p.close()
print("    replayed message for id=99")
PY
sleep 2

echo
echo "==> FINAL MongoDB state (must have exactly 3 documents, id 1,2,99):"
mongo_docs
COUNT=$("$PY" -c "from store import make_store; print(make_store('mongo','mongodb://localhost:27017').count())")
if [ "$COUNT" -eq 3 ]; then
    echo
    echo "==> SUCCESS: 3 documents, no duplicates. Upsert dedup verified."
else
    echo
    echo "==> ERROR: expected 3 documents, found ${COUNT}" >&2
    exit 1
fi

echo
echo "Producer log:";  sed 's/^/    /' producer.log
echo "Consumer log:";  sed 's/^/    /' consumer.log
