import argparse
import sys

from backend.scanner.realtime_scanner import RealtimeScanner
from backend.scanner.top_mover import TopMover
from backend.scanner.top_mover_candidates import TopMoverCandidateSource


def build_parser():
    parser = argparse.ArgumentParser(
        description="Trading-AI CLI"
    )
    subparsers = parser.add_subparsers(dest="command")

    movers = subparsers.add_parser(
        "top-movers",
        help="show the top Binance Futures gainers and losers"
    )
    movers.add_argument(
        "--limit",
        type=int,
        default=10,
        help="number of gainers and losers to show (default: 10)"
    )

    mover_scan = subparsers.add_parser(
        "top-movers-scan",
        help="analyze top Binance Futures movers with the realtime scanner"
    )
    mover_scan.add_argument(
        "--limit",
        type=int,
        default=10,
        help="number of gainers and losers to analyze (default: 10)"
    )

    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)

    if args.command == "top-movers":
        TopMover().print(limit=args.limit)
        return

    if args.command == "top-movers-scan":
        if hasattr(sys.stdout, "reconfigure"):
            sys.stdout.reconfigure(encoding="utf-8")

        scanner = RealtimeScanner(
            candidate_source=TopMoverCandidateSource(limit=args.limit),
            persist=False
        )
        scanner.scan()
        return

    scanner = RealtimeScanner()

    scanner.scan()


if __name__ == "__main__":

    main()
