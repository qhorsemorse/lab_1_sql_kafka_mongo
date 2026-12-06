#!/usr/bin/env python3
"""Small all-in-one interface for Lab 1.

Run queries on your own, independently, against BOTH databases, and inspect
whether MongoDB really stored the data. No need to remember shell one-liners.

Usage:
    # 1. Does Mongo actually have the data? (the whole collection, sorted by id)
    .venv/bin/python3 lab_query.py mongo

    # 2. Count documents in Mongo
    .venv/bin/python3 lab_query.py mongo-count

    # 3. Find a subset of Mongo docs, e.g. only id 1 and 99
    .venv/bin/python3 lab_query.py mongo-find '{"id": {"$in": [1, 99]}}'

    # 4. Run a SELECT against PostgreSQL (pretty printed)
    .venv/bin/python3 lab_query.py pg "SELECT id, name, price, updated_at FROM products ORDER BY id;"

    # 5. Run a command against PostgreSQL (INSERT/UPDATE/DELETE) — no result rows printed
    .venv/bin/python3 lab_query.py pgc "UPDATE products SET price=12.34 WHERE id=1;"

    # 6. Interactive REPL — run as many queries as you want, switching between
    #    Postgres ('pg') and Mongo ('mf'/'mc') at will. Type 'help' or 'exit'.
    .venv/bin/python3 lab_query.py shell

Postgres:  host=localhost port=5433 dbname=shopdb user=postgres password=postgres
Mongo:     mongodb://localhost:27017  (database shopdb, collection products)
"""
from __future__ import annotations

import argparse
import json
import sys
import psycopg2
from store import make_store

PSQL_DSN = ("host=localhost port=5433 dbname=shopdb user=postgres password=postgres")
MONGO_URI = "mongodb://localhost:27017"
PGPASSWORD = "postgres"


# --------------------------------------------------------------------------- #
# Posthelpers                                                                  #
# --------------------------------------------------------------------------- #
def _psql(sql: str):
    import os
    import subprocess
    env = os.environ.copy()
    env["PGPASSWORD"] = PGPASSWORD
    env["PATH"] = "/usr/bin:/bin"
    cmd = ["psql", "-h", "localhost", "-p", "5433", "-U", "postgres",
           "-d", "shopdb", "-v", "ON_ERROR_STOP=1", "-t", "-A", "-F", " | ", "-c", sql]
    res = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=10)
    if res.returncode != 0:
        err = res.stderr.strip() or f"psql exited with code {res.returncode}"
        raise RuntimeError(err)
    return res.stdout.strip()


def run_pg(sql: str) -> None:
    """Run a SELECT and pretty-print the result rows."""
    try:
        conn = psycopg2.connect(PSQL_DSN, connect_timeout=5)
    except Exception as e:
        print(f"[pg] cannot connect to Postgres: {e}", file=sys.stderr)
        sys.exit(2)
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            cols = [d[0] for d in cur.description] if cur.description else []
            if not cols:
                print(f"[pg] OK — {cur.rowcount} row(s) affected", flush=True)
                return
            rows = cur.fetchall()
        strs = [[("" if c is None else str(c)) for c in r] for r in rows]
        widths = [len(c) for c in cols]
        for r in strs:
            for i, v in enumerate(r):
                widths[i] = max(widths[i], len(v))
        header = " | ".join(c.ljust(widths[i]) for i, c in enumerate(cols))
        print(header)
        print("-+-".join("-" * w for w in widths))
        for r in strs:
            print(" | ".join(v.ljust(widths[i]) for i, v in enumerate(r)))
        print(f"\n({len(rows)} row(s))")
    finally:
        conn.close()


def run_pgcmd(sql: str) -> None:
    """Run an INSERT/UPDATE/DELETE and report rows affected."""
    try:
        res = _psql(sql)
        print(res or "[pg] OK")
    except Exception as e:
        print(f"[pg] ERROR: {e}", file=sys.stderr)
        sys.exit(2)


# --------------------------------------------------------------------------- #
# Mongo helpers                                                                  #
# --------------------------------------------------------------------------- #
def mongo_collection():
    return make_store("mongo", MONGO_URI)._coll


def mongo_docs(filter_doc: dict = None) -> list:
    coll = mongo_collection()
    docs = sorted(coll.find(filter_doc or {}).sort("id"), key=lambda d: d.get("id"))
    return list(docs)


def show_mongo(filter_doc: dict = None) -> None:
    docs = mongo_docs(filter_doc)
    if not docs:
        print("[mongo] (collection is empty)")
        return
    for d in docs:
        print(f"  id={d.get('id'):>3}  name={d.get('name')!r:>10}  "
              f"price={d.get('price'):>8}  updated_at={d.get('updatedAt')!r}")
    print(f"\n({len(docs)} document(s))")


def mongo_count() -> int:
    return mongo_collection().count_documents({})


# --------------------------------------------------------------------------- #
# Interactive REPL                                                               #
# --------------------------------------------------------------------------- #
SHELL_HELP = """\
Commands:
  pg <sql>          run a query/SQL against PostgreSQL (prints rows)
  pgc <sql>         run INSERT/UPDATE/DELETE on PostgreSQL
  mf <json filter>  find documents in MongoDB (pretty printed)
  mc                count MongoDB documents
  exit / quit       leave the shell
Example:
  pg SELECT * FROM products ORDER BY id;
  mf {"id": 99}
  mc
"""


def interactive_shell() -> None:
    print("Lab 1 query shell. Type 'help' for commands, 'exit' to quit.\n")
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        parts = line.split(None, 1)
        cmd = parts[0].lower()
        arg = parts[1] if len(parts) > 1 else ""
        try:
            if cmd in ("exit", "quit", "q"):
                print("bye")
                break
            elif cmd == "help":
                print(SHELL_HELP)
            elif cmd == "pg":
                if not arg:
                    print("usage: pg <sql>", file=sys.stderr)
                else:
                    run_pg(arg)
            elif cmd == "pgc":
                if not arg:
                    print("usage: pgc <sql>", file=sys.stderr)
                else:
                    run_pgcmd(arg)
            elif cmd == "mf":
                if not arg:
                    print("usage: mf <json filter>", file=sys.stderr)
                else:
                    show_mongo(json.loads(arg))
            elif cmd == "mc":
                print(f"  {mongo_count()} document(s)")
            else:
                print(f"unknown command {cmd!r}. Type 'help'.")
        except json.JSONDecodeError:
            print(f"invalid JSON filter: {arg!r}", file=sys.stderr)
        except Exception as e:
            print(f"error: {e}", file=sys.stderr)


# --------------------------------------------------------------------------- #
# CLI                                                                          #
# --------------------------------------------------------------------------- #
def main() -> int:
    ap = argparse.ArgumentParser(description="Lab 1 query/debug interface")
    ap.add_argument("command", nargs="?", default="shell",
                    help="mongo | mongo-count | mongo-find <json> | "
                         "pg <sql> | pgc <sql> | shell")
    ap.add_argument("arg", nargs="?", default=None,
                    help="argument for mongo-find (JSON filter)")
    args = ap.parse_args()

    cmd = args.command.lower()
    if cmd in ("mongo", "view"):
        show_mongo()
    elif cmd in ("mongo-count", "mc"):
        print(f"{mongo_count()} document(s)")
    elif cmd in ("mongo-find", "mf"):
        if not args.arg:
            ap.error("mongo-find needs a JSON filter, e.g. mongo-find '{\"id\":1}'")
        show_mongo(json.loads(args.arg))
    elif cmd in ("pg", "query"):
        if not args.arg:
            ap.error("pg needs a SQL string, e.g. pg \"SELECT * FROM products\"")
        run_pg(args.arg)
    elif cmd in ("pgc", "command"):
        if not args.arg:
            ap.error("pgc needs a SQL command")
        run_pgcmd(args.arg)
    elif cmd in ("shell", "repl"):
        interactive_shell()
    else:
        ap.error(f"unknown command {cmd!r}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
