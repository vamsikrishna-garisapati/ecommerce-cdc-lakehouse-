"""CLI: python -m ingestion.transaction_simulator | ecommerce-simulate."""

from __future__ import annotations

import argparse
import logging
import sys

from ingestion.transaction_simulator.runner import dumps_report, run_simulator


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run SQL transaction scenarios against PostgreSQL for live CDC"
    )
    parser.add_argument(
        "--profile",
        default="smoke",
        help="Workload profile: smoke | baseline (default smoke)",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=2.0,
        help="Target scenarios per second (default 2)",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=60.0,
        help="Finite run duration in seconds (default 60)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="RNG seed for repeatable scenario selection (default 42)",
    )
    parser.add_argument(
        "--scenario",
        action="append",
        dest="scenarios",
        default=None,
        help="Restrict to one or more scenario names (repeatable)",
    )
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    try:
        report = run_simulator(
            profile=args.profile,
            rate=args.rate,
            duration_seconds=args.duration,
            seed=args.seed,
            scenarios=args.scenarios,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"simulator_failed: {exc}", file=sys.stderr)
        return 1

    print(dumps_report(report))
    # Soft failures (e.g. empty DB) are recorded; only hard crashes exit non-zero.
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
