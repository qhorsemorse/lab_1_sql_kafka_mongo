# Lab 1 — Snapshot Commands (look at what's stored, per layer)

One-shot, point-in-time "what's stored right now" commands for each layer.
Run these **after** making changes to see the effect. They exit immediately —
they are not live listeners (only `producer.py` / `consumer.py` stay alive).

> Every Python command must use the project venv interpreter:
> `.venv/bin/python3`. Postgres listens on host port **5433**, Kafka on **9092**,
> Mongo on **27017**. Run `docker compose up -d` + `bash setup.sh` first.

---

## Start the pipeline (the two live listeners)

Run these in **two separate terminals**. They stay alive and push data through
automatically — no need to re-run anything when you change Postgres.

**Terminal A — Consumer (Kafka → MongoDB):**

```bash
.venv/bin/python3 consumer.py localhost:9092 products products-consumer mongo mongodb://localhost:27017
```

**Terminal B — Producer (PostgreSQL → Kafka):**

```bash
.venv/bin/python3 producer.py "host=localhost port=5433 dbname=shopdb user=postgres password=postgres" localhost:9092 products 2000
```

Stop them (Ctrl-C in either terminal, or):
```bash
pkill -f 'producer.py'; pkill -f 'consumer.py'
```

## PostgreSQL — drive changes (INSERT / UPDATE / DELETE)

Run these against Postgres to push real edits through the pipeline, then take a
Mongo snapshot to see them arrive. Each one bumps `updated_at` where relevant so
the Producer's watermark actually detects it.

Insert:
```bash
psql -h localhost -p 5433 -U postgres -d shopdb \
  -c "INSERT INTO products (id, name, price, updated_at) VALUES (101, 'Tablet', 750.00, CURRENT_TIMESTAMP);"
```

Update (bump updated_at so it's detected as a change):
```bash
psql -h localhost -p 5433 -U postgres -d shopdb \
  -c "UPDATE products SET price=999.00, updated_at = CURRENT_TIMESTAMP WHERE id=101;"
```

Delete:
```bash
psql -h localhost -p 5433 -U postgres -d shopdb \
  -c "DELETE FROM products WHERE id=101;"
```

Multiple at once (insert + update + delete in a single statement):
```bash
psql -h localhost -p 5433 -U postgres -d shopdb \
  -c "INSERT INTO products (id, name, price, updated_at) VALUES (102, 'Phone', 1200.00, CURRENT_TIMESTAMP);"
psql -h localhost -p 5433 -U postgres -d shopdb \
  -c "UPDATE products SET price=price*1.1, updated_at = CURRENT_TIMESTAMP WHERE id=2;"
psql -h localhost -p 5433 -U postgres -d shopdb \
  -c "DELETE FROM products WHERE id=102;"
```

## PostgreSQL (source of truth — snapshot)

```bash
psql -h localhost -p 5433 -U postgres -d shopdb \
  -c "SELECT id, name, price, updated_at FROM products ORDER BY id;"
```

## Kafka (the topic messages landed in)

List topics:

```bash
docker run --rm --network host apache/kafka:4.3.1 \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Read the messages currently in the `products` topic:

```bash
docker run --rm --network host apache/kafka:4.3.1 \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic products \
  --from-beginning --partition 0 --timeout-ms 4000
```

(No console tool? Read with the Python client instead:)

```bash
.venv/bin/python3 - <<'PY'
from confluent_kafka import Consumer, TopicPartition, OFFSET_BEGINNING
c = Consumer({"bootstrap.servers":"localhost:9092","group.id":"inspect-x","enable.auto.commit":False})
c.assign([TopicPartition("products", 0, OFFSET_BEGINNING)])
while True:
    m = c.poll(2.0)
    if m is None: break
    if m.error(): continue
    v = m.value().decode() if isinstance(m.value(), bytes) else m.value()
    print("key=", m.key(), "value=", v)
c.close()
PY
```

## MongoDB (destination — reflects every message)

Via the native Mongo shell (full documents, pretty-printed):

```bash
docker exec lab1py-mongo mongosh mongodb://localhost:27017/shopdb \
  --eval 'JSON.stringify(db.products.find({}).sort({id:1}).toArray(), null, 1)'
```

Or a quick count:

```bash
docker exec lab1py-mongo mongosh mongodb://localhost:27017/shopdb --eval 'db.products.countDocuments({})'
```

Or via the small Python helper (compact one-line-per-doc table):

```bash
.venv/bin/python3 lab_query.py mongo          # all docs
.venv/bin/python3 lab_query.py mongo-count    # just the count
.venv/bin/python3 lab_query.py mongo-find '{"id":99}'   # one document
```
