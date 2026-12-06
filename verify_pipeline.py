#!/usr/bin/env python3
"""End-to-end verification of the Lab 1 pipeline:

    SQL (PostgreSQL) -> Producer -> Kafka -> Consumer -> MongoDB

It resets application state (empty topic + fresh consumer group + watermark +
sink), starts the Producer and Consumer as children, exercises the two
operations the lab grades (INSERT + UPDATE), re-delivers a message to prove the
upsert dedup guarantee, and asserts the final MongoDB state is exactly
[id 1, 2, 99] with no duplicates.

Prerequisite: the stack must be up (``docker compose up -d``). Then:
    python3 verify_pipeline.py
"""
from __future__ import annotations

import os
import sys
import signal
import time
import shutil
import subprocess

BASE = os.path.dirname(os.path.abspath(__file__))

BOOT = "localhost:9092"
TOPIC = "products"
MONGO_URI = "mongodb://localhost:27017"
PSQL_DSN = ("host=localhost port=5433 dbname=shopdb user=postgres password=postgres")

# Prefer the project virtualenv (which has the 3 deps) so child services run
# with the right interpreter even when invoked as `python3 verify_pipeline.py`.
_VENV_PY = os.path.join(BASE, ".venv", "bin", "python3")
PYTHON = _VENV_PY if os.path.exists(_VENV_PY) else (shutil.which("python3") or sys.executable)


def _pkill():
    """Kill leftover pipeline processes (Producer/Consumer/debug) so stale
    offsets/state can't leak into this run. Never kills the current process or
    any of its ancestors."""
    me = os.getpid()
    ancestors = {me, os.getppid()}
    try:
        lines = subprocess.run(
            ["ps", "-eo", "pid,ppid,args"], capture_output=True, text=True, timeout=5).stdout.splitlines()
    except Exception:
        return
    parent_map = {}
    entries = []
    for line in lines[1:]:
        parts = line.split(None, 2)
        if len(parts) < 3:
            continue
        try:
            pid, ppid = int(parts[0]), int(parts[1])
        except ValueError:
            continue
        parent_map[pid] = ppid
        entries.append((pid, parts[2]))
    cur = me
    while cur in parent_map and parent_map[cur] not in ancestors:
        ancestors.add(parent_map[cur])
        cur = parent_map[cur]

    for pid, args in entries:
        if pid in ancestors:
            continue
        if not any(m in args for m in ("producer.py", "consumer.py", "_debug_run")):
            continue
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def _reset_sql():
    """Reset the SQL ``products`` table to exactly the two seed rows so the run is
    deterministic regardless of whatever prior test runs left behind (the Postgres
    volume is persistent)."""
    _psql("DELETE FROM products;")
    _psql("DELETE FROM product_deletes;")
    _psql("INSERT INTO products (id, name, price, updated_at) "
          "VALUES (1, 'Keyboard', 1200.00, CURRENT_TIMESTAMP), "
          "       (2, 'Monitor',  3500.00, CURRENT_TIMESTAMP);")


def _reset_mongo():
    """Clear the destination collection so leftover documents from previous runs
    don't skew the counts. The Mongo data volume is persistent too."""
    from store import make_store
    make_store("mongo", MONGO_URI)._coll.delete_many({})


def mongo_docs():
    from store import make_store
    s = make_store("mongo", MONGO_URI)
    docs = sorted(s._coll.find({}).sort("id"), key=lambda d: d.get("id"))
    return s, docs


def _dump(*procs):
    """Terminate the children, then show everything they printed (helps debugging a
    failure). children may be long-running daemons, so communicate() alone would
    block; terminate() first so we can drain their buffered output."""
    for name, p in procs:
        if p.poll() is None:
            try: p.terminate()
            except Exception: pass
        try:
            out, err = p.communicate(timeout=5)
        except subprocess.TimeoutExpired as te:
            out, err = te.stdout, te.stderr
        if out: print(f"----- {name} stdout -----", out.strip())
        if err: print(f"----- {name} stderr -----", err.strip())


def wait_for(cond, timeout=30.0, interval=0.5):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if cond():
            return True
        time.sleep(interval)
    return False


def main() -> int:
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    env["PGPASSWORD"] = "postgres"
    env["PATH"] = f"{os.path.dirname(PYTHON)}:/usr/bin:/bin"

    # 1) reset state ----------------------------------------------------------
    _pkill()
    time.sleep(1)
    for d in ("producer_state", "mongodata"):
        shutil.rmtree(os.path.join(BASE, d), ignore_errors=True)
        os.makedirs(os.path.join(BASE, d), exist_ok=True)
    subprocess.run(
        [PYTHON, os.path.join(BASE, "create_topic.py"), "--topic", TOPIC,
         "--partitions", "1", "--recreate", "--reset-group", "--group",
         "products-consumer"], cwd=BASE, env=env, capture_output=True)
    _reset_sql()        # deterministic seed rows (1, 2); clears leftover id=99
    _reset_mongo()      # clear destination collection so counts are exact
    time.sleep(1)

    # 2) start Consumer + Producer --------------------------------------------
    consumer = subprocess.Popen(
        [PYTHON, os.path.join(BASE, "consumer.py"), BOOT, TOPIC,
         "products-consumer", "mongo", MONGO_URI],
        cwd=BASE, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    producer = subprocess.Popen(
        [PYTHON, os.path.join(BASE, "producer.py"), PSQL_DSN, BOOT, TOPIC, "2000"],
        cwd=BASE, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

    ok = True
    try:
        # Operation 0: seed rows (id 1, 2) flow into MongoDB.
        print("# --- waiting for seed rows (id 1, 2) to appear in MongoDB ---")
        if not wait_for(lambda: len(mongo_docs()[1]) == 2, timeout=30):
            ok = False; print("    FAIL: seed rows did not reach MongoDB"); _dump(("producer", producer), ("consumer", consumer)); raise SystemExit(1)
        _, docs = mongo_docs()
        print(f"    ok -> {[(d['id'], d['name']) for d in docs]}")

        # Operation 1: INSERT a new row in SQL.
        print("--- [Test 1] INSERT new row id=99 in SQL ---")
        _psql("INSERT INTO products (id, name, price) VALUES (99, 'Widget', 500);")
        if not wait_for(lambda: any(d["id"] == 99 for d in mongo_docs()[1]), timeout=30):
            ok = False; print("    FAIL: inserted row id=99 did not reach MongoDB"); raise SystemExit(1)
        print("    ok -> id=99 now in MongoDB")

        # Operation 2: UPDATE an existing row (bump updated_at).
        print("--- [Test 2] UPDATE row id=1 (price=999, bump updated_at) ---")
        # Use CURRENT_TIMESTAMP (strictly after the id=99 watermark) so the Producer
        # actually detects this change via updated_at > watermark.
        _psql("UPDATE products SET price=999.00, updated_at = CURRENT_TIMESTAMP "
              "WHERE id=1;")
        if not wait_for(lambda: (d := next((x for x in mongo_docs()[1] if x["id"] == 1), None))
                        and float(d["price"]) == 999.0, timeout=30):
            ok = False; print("    FAIL: updated row id=1 did not update in MongoDB"); raise SystemExit(1)
        print("    ok -> id=1 price is now 999 in MongoDB")

        # Operation 3: re-deliver id=99 (at-least-once) -> still one document.
        print("--- [Test 3] re-emit already-seen message id=99 (dedup) ---")
        reproducer = subprocess.Popen([PYTHON, "-c",
             "from confluent_kafka import Producer;"
             f"p=Producer({{'bootstrap.servers':'{BOOT}'}});"
             "p.produce('products',key='99',value='{\"id\":99,\"name\":\"Widget\",\"price\":500.0,\"updatedAt\":\"REPLAY\"}');"
             "p.flush(5)"])
        reproducer.communicate(timeout=30)
        time.sleep(3)
        _, docs = mongo_docs()
        ids = [d["id"] for d in docs]
        print(f"    final ids = {ids}")
        if ids != [1, 2, 99]:
            ok = False; print(f"    FAIL: expected [1, 2, 99], got {ids} (duplicate!)"); raise SystemExit(1)
        print("    ok -> no duplicate created (upsert dedup verified)")

        print("\nALL CHECKS PASSED\n")
        return 0
    except AssertionError as e:
        print(f"\nFAILED: {e}")
        return 1
    finally:
        for p in (producer, consumer):
            try:
                p.terminate()
            except Exception:
                pass
        for p in (producer, consumer):
            try:
                p.communicate(timeout=5)
            except Exception:
                try: p.kill()
                except Exception: pass


def _psql(sql):
    env = os.environ.copy()
    env["PGPASSWORD"] = "postgres"
    env["PATH"] = "/usr/bin:/bin"
    cmd = ["psql", "-h", "localhost", "-p", "5433", "-U", "postgres",
           "-d", "shopdb", "-v", "ON_ERROR_STOP=1", "-t", "-A", "-F", "|", "-c", sql]
    res = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=20)
    if res.returncode != 0:
        raise RuntimeError(f"psql failed ({res.returncode}): {res.stderr.strip()}")


if __name__ == "__main__":
    raise SystemExit(main())
