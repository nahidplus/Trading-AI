from pathlib import Path
import sqlite3

from backend.config.paths import TRADES_DB

BASE_DIR = Path(__file__).resolve().parent.parent.parent

DB = BASE_DIR / "trades.db"


DB = TRADES_DB


DB = BASE_DIR / "trades.db"


def create_crossover_table():

    conn = sqlite3.connect(DB)

    cursor = conn.cursor()

    cursor.execute("""

    CREATE TABLE IF NOT EXISTS crossover_events (

        id INTEGER PRIMARY KEY AUTOINCREMENT,

        symbol TEXT,

        timeframe TEXT,

        direction TEXT,

        event_time INTEGER,

        ema7 REAL,

        ema25 REAL,

        gap REAL,

        cross_5m INTEGER DEFAULT 0,

        cross_5m_time INTEGER,

        max_move_5m REAL,

        cross_15m INTEGER DEFAULT 0,

        cross_15m_time INTEGER,

        max_move_15m REAL

    )

    """)

    conn.commit()

    conn.close()


create_crossover_table()


def save_crossover_event(

    symbol,

    timeframe,

    direction,

    event_time,

    ema7,

    ema25

):

    conn = sqlite3.connect(DB)

    cursor = conn.cursor()

    gap = abs(ema7 - ema25)

    cursor.execute(

        """

        INSERT INTO crossover_events

        (

            symbol,

            timeframe,

            direction,

            event_time,

            ema7,

            ema25,

            gap

        )

        VALUES (?, ?, ?, ?, ?, ?, ?)

        """,

        (

            symbol,

            timeframe,

            direction,

            event_time,

            ema7,

            ema25,

            gap

        )

    )

    conn.commit()

    conn.close()