from datetime import datetime, timezone

from backend.daily.daily_cross_engine import DailyCrossEngine
from backend.formatter.number_formatter import format_price


def format_cross_date(crossover_time):

    return datetime.fromtimestamp(
        crossover_time / 1000,
        tz=timezone.utc,
    ).strftime("%Y-%m-%d")


def print_events(events):

    print()
    print("=" * 110)
    print("SAVED DAILY CROSS EVENTS")
    print("=" * 110)

    if not events:
        print("No saved daily crossover events.")
        return

    headers = [
        "Symbol",
        "Direction",
        "Cross Date",
        "Cross Price",
        "EMA7",
        "EMA25",
        "Days Since",
    ]
    rows = [
        [
            event["symbol"],
            event["direction"],
            format_cross_date(event["crossover_time"]),
            format_price(event["crossover_price"]),
            format_price(event["ema7"]),
            format_price(event["ema25"]),
            str(event["days_since"]),
        ]
        for event in events
    ]
    widths = [
        max(len(header), *(len(row[index]) for row in rows))
        for index, header in enumerate(headers)
    ]

    print(
        f"{headers[0]:<{widths[0]}}  "
        f"{headers[1]:<{widths[1]}}  "
        f"{headers[2]:<{widths[2]}}  "
        f"{headers[3]:>{widths[3]}}  "
        f"{headers[4]:>{widths[4]}}  "
        f"{headers[5]:>{widths[5]}}  "
        f"{headers[6]:>{widths[6]}}"
    )
    print("-" * (sum(widths) + 12))

    for row in rows:
        print(
            f"{row[0]:<{widths[0]}}  "
            f"{row[1]:<{widths[1]}}  "
            f"{row[2]:<{widths[2]}}  "
            f"{row[3]:>{widths[3]}}  "
            f"{row[4]:>{widths[4]}}  "
            f"{row[5]:>{widths[5]}}  "
            f"{row[6]:>{widths[6]}}"
        )


def main():

    engine = DailyCrossEngine()
    scan_results = engine.scan()

    print(f"Daily Cross scan completed. Detected events: {len(scan_results)}")
    print_events(engine.get_events())


if __name__ == "__main__":

    main()
