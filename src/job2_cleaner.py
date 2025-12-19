import json
import pandas as pd
from kafka import KafkaConsumer
from db_utils import init_db, get_connection
import sys


def run():
    init_db()

    consumer = KafkaConsumer(
        "raw_rates",
        bootstrap_servers="kafka:9092",
        auto_offset_reset="earliest",
        value_deserializer=lambda x: json.loads(x.decode("utf-8"))
    )

    rows = []

    for msg in consumer:
        data = msg.value
        for currency, rate in data["rates"].items():
            rows.append({
                "timestamp": data["timestamp"],
                "base": data["base"],
                "currency": currency,
                "rate": float(rate)
            })
        break

    df = pd.DataFrame(rows)

    conn = get_connection()
    df.to_sql("events", conn, if_exists="append", index=False)
    conn.close()