import pandas as pd
from db_utils import get_connection, init_db
import sys


def run():
    init_db()
    conn = get_connection()

    df = pd.read_sql("SELECT * FROM events", conn)
    df["date"] = df["timestamp"].str[:10]

    summary = (
        df.groupby(["date", "currency"])["rate"]
        .agg(["min", "max", "mean"])
        .reset_index()
    )

    summary.columns = ["date", "currency", "min_rate", "max_rate", "avg_rate"]

    summary.to_sql("daily_summary", conn, if_exists="append", index=False)
    conn.close()
