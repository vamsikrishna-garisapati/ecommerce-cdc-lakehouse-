"""CLI entry: python -m ingestion.bronze_writer"""

from __future__ import annotations

import sys

from ingestion.bronze_writer.writer import run


def main() -> None:
    raise SystemExit(run())


if __name__ == "__main__":
    main()
