"""Local pipeline health probe (Connect, MinIO, optional Airflow).

Emits JSON lines suitable for ops logs. Exit 0 when required checks pass.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass
from datetime import datetime, timezone


@dataclass
class CheckResult:
    name: str
    status: str
    url: str
    detail: str = ""


def _get(url: str, timeout: float = 5.0) -> tuple[bool, str]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            body = resp.read(256).decode("utf-8", errors="replace")
            return True, f"http_{resp.status}:{body[:80]}"
    except urllib.error.HTTPError as exc:
        return False, f"http_{exc.code}"
    except Exception as exc:  # noqa: BLE001 — probe; surface any failure
        return False, type(exc).__name__


def run_checks(*, check_airflow: bool = False) -> list[CheckResult]:
    connect = os.environ.get("DEBEZIUM_CONNECT_URL", "http://127.0.0.1:8083").rstrip("/")
    minio_ep = os.environ.get("OBJECT_STORE_ENDPOINT", "http://127.0.0.1:9000").rstrip("/")
    airflow_port = os.environ.get("AIRFLOW_UI_PORT", "8080")
    airflow_url = os.environ.get(
        "AIRFLOW_HEALTH_URL",
        f"http://127.0.0.1:{airflow_port}/api/v2/monitor/health",
    )
    connector = os.environ.get("DEBEZIUM_CONNECTOR_NAME", "ecommerce-postgres-connector")

    results: list[CheckResult] = []
    for name, url in (
        ("kafka_connect", f"{connect}/"),
        ("minio", f"{minio_ep}/minio/health/live"),
    ):
        ok, detail = _get(url)
        results.append(CheckResult(name, "ok" if ok else "fail", url, detail))

    ok, detail = _get(f"{connect}/connectors/{connector}/status")
    results.append(
        CheckResult(
            "debezium_connector",
            "ok" if ok else "absent_or_down",
            f"{connect}/connectors/{connector}/status",
            detail,
        )
    )

    if check_airflow:
        ok, detail = _get(airflow_url)
        results.append(CheckResult("airflow_api", "ok" if ok else "fail", airflow_url, detail))

    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check-airflow", action="store_true")
    parser.add_argument("--require-connector", action="store_true")
    args = parser.parse_args(argv)

    ts = datetime.now(timezone.utc).isoformat()
    results = run_checks(check_airflow=args.check_airflow)
    hard_fail = False
    for r in results:
        print(json.dumps({"ts": ts, "component": "monitoring", **asdict(r)}))
        if r.status == "fail":
            hard_fail = True
        if args.require_connector and r.name == "debezium_connector" and r.status != "ok":
            hard_fail = True
    return 1 if hard_fail else 0


if __name__ == "__main__":
    sys.exit(main())
