import sqlite3

from backend.config.paths import TRADES_DB

# Canonical database path (Phase 2A): all journal writes resolve here.
DB = TRADES_DB


class DailyCrossJournal:

    def __init__(self, db_path=DB):

        self.db_path = db_path

        self.create_table()

    def create_table(self):

        with sqlite3.connect(self.db_path) as conn:

            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS daily_cross_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    symbol TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    crossover_time INTEGER NOT NULL,
                    crossover_price REAL NOT NULL,
                    ema7 REAL NOT NULL,
                    ema25 REAL NOT NULL,
                    UNIQUE(symbol, crossover_time)
                )
                """
            )

    def save(self, event):

        with sqlite3.connect(self.db_path) as conn:

            cursor = conn.execute(
                """
                INSERT OR IGNORE INTO daily_cross_events
                (
                    symbol,
                    direction,
                    crossover_time,
                    crossover_price,
                    ema7,
                    ema25
                )
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    event["symbol"],
                    event["direction"],
                    event["crossover_time"],
                    event["crossover_price"],
                    event["ema7"],
                    event["ema25"],
                ),
            )

        return cursor.rowcount == 1

    def list_events(self, symbol=None):

        query = """
            SELECT
                symbol,
                direction,
                crossover_time,
                crossover_price,
                ema7,
                ema25
            FROM daily_cross_events
        """
        parameters = []

        if symbol:
            query += " WHERE symbol = ?"
            parameters.append(symbol)

        query += " ORDER BY crossover_time DESC"

        with sqlite3.connect(self.db_path) as conn:

            rows = conn.execute(query, parameters).fetchall()

        columns = [
            "symbol",
            "direction",
            "crossover_time",
            "crossover_price",
            "ema7",
            "ema25",
        ]

        return [dict(zip(columns, row)) for row in rows]
