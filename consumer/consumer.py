import json
from decimal import Decimal
from pathlib import Path

import duckdb
from confluent_kafka import Consumer

BASE_DIR = Path(__file__).resolve().parents[1]
DUCKDB_PATH = BASE_DIR / "data" / "order_intelligence.duckdb"
TOPICS = [
    "orderserver.public.customers",
    "orderserver.public.orders",
    "orderserver.public.payments",
]


def to_float(value):
    if value is None:
        return None
    try:
        return float(Decimal(str(value)))
    except Exception:
        return float(value)


def setup_db(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw_customers_cdc (
            kafka_topic VARCHAR,
            kafka_partition INTEGER,
            kafka_offset BIGINT,
            op VARCHAR,
            payload JSON
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw_orders_cdc (
            kafka_topic VARCHAR,
            kafka_partition INTEGER,
            kafka_offset BIGINT,
            op VARCHAR,
            payload JSON
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS raw_payments_cdc (
            kafka_topic VARCHAR,
            kafka_partition INTEGER,
            kafka_offset BIGINT,
            op VARCHAR,
            payload JSON
        )
    """)

    con.execute("""
        CREATE TABLE IF NOT EXISTS customers_current (
            customer_id INTEGER PRIMARY KEY,
            customer_name VARCHAR,
            city VARCHAR
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS orders_current (
            order_id INTEGER PRIMARY KEY,
            customer_id INTEGER,
            order_ts TIMESTAMP,
            status VARCHAR,
            total_amount DOUBLE
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS payments_current (
            payment_id INTEGER PRIMARY KEY,
            order_id INTEGER,
            payment_ts TIMESTAMP,
            payment_status VARCHAR,
            amount DOUBLE
        )
    """)


def insert_raw(con: duckdb.DuckDBPyConnection, topic: str, partition: int, offset: int, op: str, payload: str) -> None:
    if topic.endswith("customers"):
        con.execute(
            "INSERT INTO raw_customers_cdc VALUES (?, ?, ?, ?, ?)",
            [topic, partition, offset, op, payload],
        )
    elif topic.endswith("orders"):
        con.execute(
            "INSERT INTO raw_orders_cdc VALUES (?, ?, ?, ?, ?)",
            [topic, partition, offset, op, payload],
        )
    elif topic.endswith("payments"):
        con.execute(
            "INSERT INTO raw_payments_cdc VALUES (?, ?, ?, ?, ?)",
            [topic, partition, offset, op, payload],
        )


def upsert_customer(con, after):
    con.execute(
        """
        INSERT OR REPLACE INTO customers_current (customer_id, customer_name, city)
        VALUES (?, ?, ?)
        """,
        [
            int(after["customer_id"]),
            after.get("customer_name"),
            after.get("city"),
        ],
    )


def upsert_order(con, after):
    con.execute(
        """
        INSERT OR REPLACE INTO orders_current (order_id, customer_id, order_ts, status, total_amount)
        VALUES (?, ?, ?, ?, ?)
        """,
        [
            int(after["order_id"]),
            int(after["customer_id"]),
            after.get("order_ts"),
            after.get("status"),
            to_float(after.get("total_amount")),
        ],
    )


def upsert_payment(con, after):
    con.execute(
        """
        INSERT OR REPLACE INTO payments_current (payment_id, order_id, payment_ts, payment_status, amount)
        VALUES (?, ?, ?, ?, ?)
        """,
        [
            int(after["payment_id"]),
            int(after["order_id"]),
            after.get("payment_ts"),
            after.get("payment_status"),
            to_float(after.get("amount")),
        ],
    )


def apply_change(con: duckdb.DuckDBPyConnection, topic: str, payload_dict: dict) -> None:
    op = payload_dict.get("op")
    after = payload_dict.get("after")
    before = payload_dict.get("before")

    if topic.endswith("customers"):
        if op == "d" and before:
            con.execute("DELETE FROM customers_current WHERE customer_id = ?", [int(before["customer_id"])])
        elif after:
            upsert_customer(con, after)

    elif topic.endswith("orders"):
        if op == "d" and before:
            con.execute("DELETE FROM orders_current WHERE order_id = ?", [int(before["order_id"])])
        elif after:
            upsert_order(con, after)

    elif topic.endswith("payments"):
        if op == "d" and before:
            con.execute("DELETE FROM payments_current WHERE payment_id = ?", [int(before["payment_id"])])
        elif after:
            upsert_payment(con, after)


def main() -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": "localhost:9092",
            "group.id": "order-intelligence-consumer",
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe(TOPICS)

    con = duckdb.connect(str(DUCKDB_PATH))
    setup_db(con)

    print("Consumer started. Press Ctrl+C to stop.")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Kafka error: {msg.error()}")
                continue

            topic = msg.topic()
            partition = msg.partition()
            offset = msg.offset()

            raw_value = msg.value()
            if raw_value is None:
                continue

            payload_text = raw_value.decode("utf-8")
            try:
                payload_dict = json.loads(payload_text)
            except json.JSONDecodeError:
                print(f"Skipping invalid JSON from {topic} offset {offset}")
                continue

            op = payload_dict.get("op")
            insert_raw(con, topic, partition, offset, op, payload_text)
            apply_change(con, topic, payload_dict)
            print(f"Processed {topic} offset {offset} op={op}")
    except KeyboardInterrupt:
        print("Stopping consumer...")
    finally:
        consumer.close()
        con.close()


if __name__ == "__main__":
    main()
