import sqlite3
from datetime import datetime

from backend.config.paths import TRADES_DB

# Canonical database path (Phase 2A): absolute path, no CWD dependence.
DB_NAME = TRADES_DB



def create_table():

    conn = sqlite3.connect(DB_NAME)

    cursor = conn.cursor()


    cursor.execute("""
    CREATE TABLE IF NOT EXISTS trades (

        id INTEGER PRIMARY KEY AUTOINCREMENT,

        time TEXT,

        symbol TEXT,

        decision TEXT,

        confidence INTEGER,

        entry REAL,

        stop_loss REAL,

        take_profit REAL,

        risk_reward TEXT,

        result TEXT

    )
    """)


    conn.commit()

    conn.close()



def save_trade(
        symbol,
        decision,
        confidence,
        entry,
        stop_loss,
        take_profit,
        risk_reward
):

    conn = sqlite3.connect(DB_NAME)

    cursor = conn.cursor()


    cursor.execute("""
    INSERT INTO trades
    (
        time,
        symbol,
        decision,
        confidence,
        entry,
        stop_loss,
        take_profit,
        risk_reward,
        result
    )

    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)

    """,
    (
        datetime.now().strftime(
            "%Y-%m-%d %H:%M:%S"
        ),
        symbol,
        decision,
        confidence,
        entry,
        stop_loss,
        take_profit,
        risk_reward,
        "PENDING"
    ))


    conn.commit()

    conn.close()



def get_trades():

    conn = sqlite3.connect(DB_NAME)

    cursor = conn.cursor()


    cursor.execute(
        "SELECT * FROM trades ORDER BY id DESC"
    )


    trades = cursor.fetchall()


    conn.close()


    return trades