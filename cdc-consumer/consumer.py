import json
import os
import random
import struct
import time
from datetime import datetime, timezone
from decimal import Decimal

import psycopg2
import psycopg2.extras
from psycopg2.extras import LogicalReplicationConnection
import redis
import requests
from faker import Faker
from tenacity import retry, stop_after_attempt, wait_fixed

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_USER = os.getenv("POSTGRES_USER", "appuser")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "apppassword")
POSTGRES_DB = os.getenv("POSTGRES_DB", "appdb")

MEILI_HTTP_ADDR = os.getenv("MEILI_HTTP_ADDR", "http://meilisearch:7700")
MEILI_MASTER_KEY = os.getenv("MEILI_MASTER_KEY", "masterKey123")

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))

CDC_PUBLICATION_NAME = os.getenv("CDC_PUBLICATION_NAME", "my_publication")
CDC_REPLICATION_SLOT = os.getenv("CDC_REPLICATION_SLOT", "my_replication_slot")
CDC_CHECKPOINT_FILE = os.getenv("CDC_CHECKPOINT_FILE", "/app/data/lsn_checkpoint.txt")
SEED_PRODUCT_COUNT = int(os.getenv("SEED_PRODUCT_COUNT", "10000"))

INDEX_NAME = "products"
HEARTBEAT_FILE = "/app/data/consumer_heartbeat.txt"

faker = Faker()
relation_cache = {}
tx_buffer = []

def utc_now():
    return datetime.now(timezone.utc).isoformat()

def write_heartbeat():
    os.makedirs(os.path.dirname(HEARTBEAT_FILE), exist_ok=True)
    with open(HEARTBEAT_FILE, "w", encoding="utf-8") as f:
        f.write(utc_now())

def lsn_to_int(lsn_str):
    left, right = lsn_str.split("/")
    return (int(left, 16) << 32) + int(right, 16)

def int_to_lsn(value):
    return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"

def load_checkpoint():
    if os.path.exists(CDC_CHECKPOINT_FILE):
      with open(CDC_CHECKPOINT_FILE, "r", encoding="utf-8") as f:
          content = f.read().strip()
          if content:
              return content
    return "0/0"

def save_checkpoint(lsn):
    os.makedirs(os.path.dirname(CDC_CHECKPOINT_FILE), exist_ok=True)
    with open(CDC_CHECKPOINT_FILE, "w", encoding="utf-8") as f:
        f.write(lsn)

def db_conn():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        dbname=POSTGRES_DB
    )

def redis_client():
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

@retry(stop=stop_after_attempt(60), wait=wait_fixed(2))
def wait_for_db():
    conn = db_conn()
    conn.close()

@retry(stop=stop_after_attempt(60), wait=wait_fixed(2))
def wait_for_meili():
    r = requests.get(f"{MEILI_HTTP_ADDR}/health", timeout=5)
    r.raise_for_status()

def meili_headers():
    return {
        "Authorization": f"Bearer {MEILI_MASTER_KEY}",
        "Content-Type": "application/json"
    }

def setup_meili():
    requests.post(
        f"{MEILI_HTTP_ADDR}/indexes",
        headers=meili_headers(),
        json={"uid": INDEX_NAME, "primaryKey": "id"},
        timeout=10
    )
    requests.patch(
        f"{MEILI_HTTP_ADDR}/indexes/{INDEX_NAME}/settings",
        headers=meili_headers(),
        json={
            "searchableAttributes": ["name", "description", "category"],
            "filterableAttributes": ["category", "in_stock"],
            "sortableAttributes": ["price", "quantity"]
        },
        timeout=10
    )

def seed_data():
    conn = db_conn()
    conn.autocommit = False
    cur = conn.cursor()

    cur.execute("SELECT COUNT(*) FROM products;")
    count = cur.fetchone()[0]
    if count >= 5000:
        conn.close()
        return

    categories = ["Electronics", "Books", "Home", "Sports", "Fashion", "Beauty", "Toys", "Grocery"]
    cur.execute("SELECT COUNT(*) FROM categories;")
    existing_categories = cur.fetchone()[0]
    if existing_categories == 0:
        for c in categories:
            cur.execute("INSERT INTO categories(name) VALUES (%s)", (c,))

    cur.execute("SELECT category_id, name FROM categories")
    category_rows = cur.fetchall()
    category_ids = [r[0] for r in category_rows]

    batch_size = 1000
    remaining = SEED_PRODUCT_COUNT
    while remaining > 0:
        current = min(batch_size, remaining)
        product_ids = []
        for _ in range(current):
            cur.execute(
                """
                INSERT INTO products(name, description, price, category_id)
                VALUES (%s, %s, %s, %s)
                RETURNING product_id
                """,
                (
                    faker.unique.catch_phrase()[:250],
                    faker.text(max_nb_chars=220),
                    Decimal(str(round(random.uniform(10, 2000), 2))),
                    random.choice(category_ids)
                )
            )
            product_ids.append(cur.fetchone()[0])

        for pid in product_ids:
            cur.execute(
                "INSERT INTO inventory(product_id, quantity) VALUES (%s, %s)",
                (pid, random.randint(0, 500))
            )
        conn.commit()
        remaining -= current

    conn.close()

def ensure_slot():
    conn = db_conn()
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("SELECT 1 FROM pg_replication_slots WHERE slot_name = %s", (CDC_REPLICATION_SLOT,))
    exists = cur.fetchone()
    if not exists:
        cur.execute("SELECT * FROM pg_create_logical_replication_slot(%s, 'pgoutput')", (CDC_REPLICATION_SLOT,))
    conn.close()

def fetch_product_document(product_id):
    conn = db_conn()
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute(
        """
        SELECT
          p.product_id AS id,
          p.name,
          p.description,
          p.price::float8 AS price,
          c.name AS category,
          COALESCE(i.quantity, 0) AS quantity,
          (COALESCE(i.quantity, 0) > 0) AS in_stock
        FROM products p
        LEFT JOIN categories c ON c.category_id = p.category_id
        LEFT JOIN inventory i ON i.product_id = p.product_id
        WHERE p.product_id = %s
        """,
        (product_id,)
    )
    row = cur.fetchone()
    conn.close()
    return dict(row) if row else None

def upsert_document(doc):
    requests.post(
        f"{MEILI_HTTP_ADDR}/indexes/{INDEX_NAME}/documents",
        headers=meili_headers(),
        json=[doc],
        timeout=10
    ).raise_for_status()

def delete_document(product_id):
    requests.delete(
        f"{MEILI_HTTP_ADDR}/indexes/{INDEX_NAME}/documents/{product_id}",
        headers=meili_headers(),
        timeout=10
    ).raise_for_status()

def publish_event(table, operation):
    payload = {
        "table": table,
        "operation": operation,
        "timestamp": utc_now()
    }
    redis_client().publish("cdc_events", json.dumps(payload))

def read_cstring(buf, offset):
    end = buf.index(b"\x00", offset)
    return buf[offset:end].decode("utf-8"), end + 1

def parse_tuple_data(buf, offset, columns):
    kind = chr(buf[offset])
    offset += 1
    values = []
    if kind not in ("N", "O", "K"):
        raise ValueError(f"Unexpected tuple kind {kind}")
    ncols = struct.unpack_from("!H", buf, offset)[0]
    offset += 2

    for i in range(ncols):
        col_type = chr(buf[offset])
        offset += 1
        if col_type == "n":
            values.append(None)
        elif col_type == "u":
            values.append("__unchanged_toast__")
        elif col_type == "t":
            length = struct.unpack_from("!I", buf, offset)[0]
            offset += 4
            raw = buf[offset:offset + length]
            offset += length
            values.append(raw.decode("utf-8"))
        else:
            raise ValueError(f"Unknown column value type {col_type}")
    data = {}
    for idx, col in enumerate(columns):
        data[col["name"]] = values[idx] if idx < len(values) else None
    return data, offset

def handle_relation(buf):
    offset = 1
    relation_id = struct.unpack_from("!I", buf, offset)[0]
    offset += 4
    namespace, offset = read_cstring(buf, offset)
    relname, offset = read_cstring(buf, offset)
    offset += 1
    col_count = struct.unpack_from("!H", buf, offset)[0]
    offset += 2
    columns = []
    for _ in range(col_count):
        flags = buf[offset]
        offset += 1
        colname, offset = read_cstring(buf, offset)
        atttypid = struct.unpack_from("!I", buf, offset)[0]
        offset += 4
        atttypmod = struct.unpack_from("!I", buf, offset)[0]
        offset += 4
        columns.append({
            "flags": flags,
            "name": colname,
            "atttypid": atttypid,
            "atttypmod": atttypmod
        })
    relation_cache[relation_id] = {
        "namespace": namespace,
        "name": relname,
        "columns": columns
    }

def handle_insert(buf):
    offset = 1
    relation_id = struct.unpack_from("!I", buf, offset)[0]
    offset += 4
    relation = relation_cache[relation_id]
    row, _ = parse_tuple_data(buf, offset, relation["columns"])
    tx_buffer.append({
        "table": relation["name"],
        "op": "INSERT",
        "new": row
    })

def handle_update(buf):
    offset = 1
    relation_id = struct.unpack_from("!I", buf, offset)[0]
    offset += 4
    relation = relation_cache[relation_id]
    old_row = None
    tag = chr(buf[offset])
    if tag in ("K", "O"):
        old_row, offset = parse_tuple_data(buf, offset, relation["columns"])
        tag = chr(buf[offset])
    if tag != "N":
        raise ValueError("Expected new tuple marker N in update")
    new_row, _ = parse_tuple_data(buf, offset, relation["columns"])
    tx_buffer.append({
        "table": relation["name"],
        "op": "UPDATE",
        "old": old_row,
        "new": new_row
    })

def handle_delete(buf):
    offset = 1
    relation_id = struct.unpack_from("!I", buf, offset)[0]
    offset += 4
    relation = relation_cache[relation_id]
    row, _ = parse_tuple_data(buf, offset, relation["columns"])
    tx_buffer.append({
        "table": relation["name"],
        "op": "DELETE",
        "old": row
    })

def apply_tx():
    impacted_product_ids = set()
    delete_products = set()

    for event in tx_buffer:
        table = event["table"]
        op = event["op"]

        if table == "products":
            if op == "DELETE":
                delete_products.add(int(event["old"]["product_id"]))
            else:
                impacted_product_ids.add(int(event["new"]["product_id"]))
            publish_event(table, op)

        elif table == "inventory":
            target = event.get("new") or event.get("old")
            if target and target.get("product_id"):
                impacted_product_ids.add(int(target["product_id"]))
            publish_event(table, op)

        elif table == "categories":
            conn = db_conn()
            cur = conn.cursor()
            category_id = int((event.get("new") or event.get("old"))["category_id"])
            cur.execute("SELECT product_id FROM products WHERE category_id = %s", (category_id,))
            ids = [r[0] for r in cur.fetchall()]
            conn.close()
            impacted_product_ids.update(ids)
            publish_event(table, op)

    for pid in delete_products:
        delete_document(pid)

    for pid in impacted_product_ids:
        doc = fetch_product_document(pid)
        if doc:
            upsert_document(doc)

def consume():
    start_lsn = load_checkpoint()

    conn = psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        dbname=POSTGRES_DB,
        connection_factory=LogicalReplicationConnection
    )
    cur = conn.cursor()

    options = {
        "proto_version": "1",
        "publication_names": CDC_PUBLICATION_NAME
    }

    def on_message(msg):
        global tx_buffer
        write_heartbeat()
        data = msg.payload
        kind = chr(data[0])

        if kind == "B":
            tx_buffer = []
        elif kind == "R":
            handle_relation(data)
        elif kind == "I":
            handle_insert(data)
        elif kind == "U":
            handle_update(data)
        elif kind == "D":
            handle_delete(data)
        elif kind == "C":
            apply_tx()
            lsn = int_to_lsn(msg.data_start)
            save_checkpoint(lsn)
            msg.cursor.send_feedback(flush_lsn=msg.data_start)
            tx_buffer = []
        else:
            msg.cursor.send_feedback(flush_lsn=msg.data_start)

    cur.start_replication(
        slot_name=CDC_REPLICATION_SLOT,
        options=options,
        decode=False,
        start_lsn=start_lsn
    )
    cur.consume_stream(on_message)

def main():
    wait_for_db()
    wait_for_meili()
    setup_meili()
    seed_data()
    ensure_slot()
    while True:
        try:
            consume()
        except Exception as e:
            print(f"Replication loop error: {e}", flush=True)
            time.sleep(3)

if __name__ == "__main__":
    main()
