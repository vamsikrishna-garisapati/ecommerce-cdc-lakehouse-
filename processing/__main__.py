"""CLI: python -m processing | ecommerce-process-bronze."""

from __future__ import annotations

import argparse
import json
import logging
import sys

from processing.config import ProcessingConfig
from processing.pipeline import run_processing


def _configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Process validated Bronze manifests into Iceberg Silver/Gold"
    )
    parser.add_argument(
        "--force-replay",
        action="store_true",
        help="Reprocess manifests even if control markers exist",
    )
    parser.add_argument(
        "--max-manifests",
        type=int,
        default=None,
        help="Bound number of manifests in this run",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        help="Logging level (default INFO)",
    )
    args = parser.parse_args(argv)
    _configure_logging(args.log_level)

    cfg = ProcessingConfig.from_env(force_replay=args.force_replay)
    if args.max_manifests is not None:
        from dataclasses import replace

        cfg = replace(cfg, max_manifests=args.max_manifests)

    summary = run_processing(cfg)
    print(json.dumps(summary, indent=2, default=str))
    if str(summary.get("status", "")).startswith("FAILED"):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
