import sqlite3

from backend.config.paths import TRADES_DB

# Canonical database path (Phase 2A): all journal writes resolve here.
DB = TRADES_DB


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

    """    )

    conn.commit()
    conn.close()
    return True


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

    # Idempotence guard (Phase 2B): skip the insert if this event identity
    # already exists. (symbol, timeframe, event_time) is the intended unique
    # identity; a UNIQUE index is added in a later phase, this check prevents
    # duplicate writes in the meantime.
    exists = cursor.execute(
        """
        SELECT 1 FROM crossover_events
        WHERE symbol = ? AND timeframe = ? AND event_time = ?
        """,
        (symbol, timeframe, event_time)
    ).fetchone()

    if exists:
        conn.close()
        return False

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
    return True