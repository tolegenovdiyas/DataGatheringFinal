import sqlite3

DB_PATH = "/opt/airflow/data/app.db"

def get_connection():
    return sqlite3.connect(DB_PATH)

def init_db():
    conn = get_connection()
    cur = conn.cursor()

    cur.execute("""
    CREATE TABLE IF NOT EXISTS events (
        timestamp TEXT,
        base TEXT,
        currency TEXT,
        rate REAL
    )
    """)

    cur.execute("""
    CREATE TABLE IF NOT EXISTS daily_summary (
        date TEXT,
        currency TEXT,
        min_rate REAL,
        max_rate REAL,
        avg_rate REAL
    )
    """)

    conn.commit()
    conn.close()