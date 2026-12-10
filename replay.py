"""Replay the supplied synthetic trace under fair and FIFO scheduling policies."""

from __future__ import annotations

import argparse
import csv
import json
import tempfile
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from broker import Broker, parse_time


def percentile(values: list[float], percentage: int) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, int((percentage / 100) * (len(ordered) - 1) + 0.5)))
    return round(ordered[index] / 60, 2)


def read_trace(path: Path) -> tuple[list[dict], list[dict]]:
    accepted = []
    rejected = []
    with path.open(newline="", encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)
        required = {"submitted_at", "team", "gpus", "estimated_minutes", "actual_minutes", "priority", "outcome"}
        if not reader.fieldnames or not required.issubset(reader.fieldnames):
            raise ValueError("trace is missing required columns")
        for line, row in enumerate(reader, 2):
            try:
                timestamp = parse_time(row["submitted_at"])
                gpus = int(row["gpus"])
                estimate = int(row["estimated_minutes"])
                actual = int(row["actual_minutes"])
                if gpus not in (1, 2, 4, 8):
                    raise ValueError("unsupported GPU request: %s" % row["gpus"])
                if estimate <= 0 or actual <= 0:
                    raise ValueError("durations must be positive")
                if row["priority"] not in {"low", "normal", "high"}:
                    raise ValueError("invalid priority")
                if row["outcome"] not in {"succeeded", "failed", "cancelled"}:
                    raise ValueError("invalid outcome")
                if not row["team"].strip():
                    raise ValueError("team is empty")
                accepted.append(
                    {
                        "line": line,
                        "timestamp": timestamp,
                        "team": row["team"].strip(),
                        "gpus": gpus,
                        "estimate": estimate,
                        "actual": actual,
                        "priority": row["priority"],
                        "outcome": row["outcome"],
                    }
                )
            except (TypeError, ValueError, KeyError) as exc:
                rejected.append({"line": line, "reason": str(exc)})
    accepted.sort(key=lambda row: (row["timestamp"], row["line"]))
    return accepted, rejected


def run_policy(rows: list[dict], policy: str, idle_minutes: int) -> dict:
    with tempfile.TemporaryDirectory(prefix="gpu-broker-") as temp_dir:
        start_at = rows[0]["timestamp"] if rows else datetime.now(timezone.utc).timestamp()
        broker = Broker(Path(temp_dir) / "replay.sqlite3", idle_minutes=idle_minutes, policy=policy, start_at=start_at)
        try:
            for row in rows:
                broker.advance_to(row["timestamp"])
                broker.submit(
                    team=row["team"],
                    gpus=row["gpus"],
                    estimated_minutes=row["estimate"],
                    priority=row["priority"],
                    client_key="trace-line-%d" % row["line"],
                    runtime_seconds=row["actual"] * 60,
                    outcome=row["outcome"],
                )

            last_submission = rows[-1]["timestamp"] if rows else start_at
            hard_stop = last_submission + 365 * 24 * 60 * 60
            while any(job["status"] in {"queued", "running"} for job in broker.list_jobs()):
                next_time = min(hard_stop, broker.now + 7 * 24 * 60 * 60)
                broker.advance_to(next_time)
                if broker.now >= hard_stop and any(
                    job["status"] in {"queued", "running"} for job in broker.list_jobs()
                ):
                    raise RuntimeError("trace did not drain within the 365-day simulation limit")
            broker.advance(idle_minutes * 60 + 600)
            jobs = broker.list_jobs()
            waits = defaultdict(list)
            for job in jobs:
                if job["wait_seconds"] is not None:
                    waits[job["team"]].append(job["wait_seconds"])
            costs = broker.cost_report()
            return {
                "policy": policy,
                "jobs": len(jobs),
                "terminal_outcomes": {
                    status: sum(job["status"] == status for job in jobs)
                    for status in ("succeeded", "failed", "cancelled")
                },
                "wait_minutes": {
                    team: {
                        "p50": percentile(values, 50),
                        "p95": percentile(values, 95),
                        "p99": percentile(values, 99),
                    }
                    for team, values in sorted(waits.items())
                },
                "total_cost_usd": costs["total_cost"],
                "cost_by_team": costs["teams"],
            }
        finally:
            broker.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace", type=Path, default=Path("01a_trace.csv"))
    parser.add_argument("--idle-minutes", type=int, default=10)
    parser.add_argument("--output", type=Path, default=Path("replay_report.json"))
    args = parser.parse_args()
    rows, rejected = read_trace(args.trace)
    report = {
        "trace": str(args.trace),
        "accepted_rows": len(rows),
        "rejected_rows": rejected,
        "assumptions": [
            "Timestamps are normalized to UTC; offset timestamps are converted, not treated as UTC.",
            "Unsupported GPU requests (including 3 and 16) and invalid rows are rejected and listed.",
            "actual_minutes is simulated runtime after dispatch; the supplied outcome is applied at completion.",
            "Each node is dedicated to one team; its full idle and minimum billing cost belongs to that team.",
            "No interruptible nodes are used; launch delays, 3% startup failures, capacity bursts, and the 10-node cap are modeled.",
            "Each policy starts with the same provider seed; launch order can change which random draw applies to which node.",
        ],
        "policies": [
            run_policy(rows, "fair", args.idle_minutes),
            run_policy(rows, "fifo", args.idle_minutes),
        ],
    }
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    print("\nSaved report to %s" % args.output)


if __name__ == "__main__":
    main()
