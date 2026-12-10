"""A small, persistent, simulated GPU job broker using only the Python standard library."""

from __future__ import annotations

import argparse
import ast
import json
import random
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse


NODE_TYPES = {
    "gpu-s": {"gpus": 1, "hourly_price": 1.00},
    "gpu-m": {"gpus": 4, "hourly_price": 4.50},
    "gpu-l": {"gpus": 8, "hourly_price": 8.50},
}
PRIORITY_ORDER = {"high": 0, "normal": 1, "low": 2}
TERMINAL_STATES = {"succeeded", "failed", "cancelled"}


def parse_time(value: str) -> float:
    """Parse an ISO-8601 timestamp as UTC seconds since the epoch."""
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).timestamp()


def iso_time(value: float | None) -> str | None:
    if value is None:
        return None
    return datetime.fromtimestamp(value, timezone.utc).isoformat().replace("+00:00", "Z")


class BrokerError(ValueError):
    def __init__(self, message: str, status: int = 400):
        super().__init__(message)
        self.status = status


class Broker:
    def __init__(
        self,
        database: str | Path = "data/broker.sqlite3",
        *,
        idle_minutes: int = 10,
        policy: str = "fair",
        seed: int = 7,
        start_at: float | None = None,
    ):
        if idle_minutes < 0:
            raise ValueError("idle_minutes must be non-negative")
        if policy not in {"fair", "fifo"}:
            raise ValueError("policy must be 'fair' or 'fifo'")
        self.database = str(database)
        Path(self.database).parent.mkdir(parents=True, exist_ok=True)
        self.idle_seconds = idle_minutes * 60
        self.policy = policy
        self.lock = threading.RLock()
        self.db = sqlite3.connect(self.database, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA foreign_keys = ON")
        self.db.execute("PRAGMA journal_mode = WAL")
        self._create_schema()
        self.rng = random.Random(seed)
        stored_rng = self._get_state("rng")
        if stored_rng is not None:
            self.rng.setstate(ast.literal_eval(stored_rng))
        else:
            self._set_state("rng", repr(self.rng.getstate()))
        if self._get_state("now") is None:
            self._set_state("now", str(start_at if start_at is not None else datetime.now(timezone.utc).timestamp()))
        self._settle()

    def close(self) -> None:
        with self.lock:
            self.db.close()

    def _create_schema(self) -> None:
        self.db.executescript(
            """
            CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                team TEXT NOT NULL,
                gpus INTEGER NOT NULL,
                estimated_minutes INTEGER NOT NULL,
                priority TEXT NOT NULL,
                client_key TEXT NOT NULL,
                status TEXT NOT NULL,
                submitted_at REAL NOT NULL,
                started_at REAL,
                completed_at REAL,
                finish_at REAL,
                runtime_seconds INTEGER NOT NULL,
                outcome TEXT NOT NULL,
                node_id TEXT,
                UNIQUE(team, client_key),
                FOREIGN KEY(node_id) REFERENCES nodes(id)
            );
            CREATE INDEX IF NOT EXISTS jobs_status_submitted ON jobs(status, submitted_at);
            CREATE INDEX IF NOT EXISTS jobs_node ON jobs(node_id);
            CREATE TABLE IF NOT EXISTS nodes (
                id TEXT PRIMARY KEY,
                team TEXT NOT NULL,
                type TEXT NOT NULL,
                gpus INTEGER NOT NULL,
                hourly_price REAL NOT NULL,
                status TEXT NOT NULL,
                launched_at REAL NOT NULL,
                ready_at REAL,
                failed_at REAL,
                idle_since REAL,
                terminated_at REAL
            );
            CREATE INDEX IF NOT EXISTS nodes_status_team ON nodes(status, team);
            CREATE TABLE IF NOT EXISTS team_turns (team TEXT PRIMARY KEY, turn INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS provider_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                at REAL NOT NULL,
                kind TEXT NOT NULL,
                detail TEXT NOT NULL
            );
            """
        )
        self.db.commit()

    def _get_state(self, key: str) -> str | None:
        row = self.db.execute("SELECT value FROM state WHERE key = ?", (key,)).fetchone()
        return row["value"] if row else None

    def _set_state(self, key: str, value: str) -> None:
        self.db.execute(
            "INSERT INTO state(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )

    @property
    def now(self) -> float:
        return float(self._get_state("now"))

    def _set_now(self, value: float) -> None:
        self._set_state("now", repr(value))

    def submit(
        self,
        *,
        team: str,
        gpus: int,
        estimated_minutes: int,
        priority: str = "normal",
        client_key: str,
        runtime_seconds: int | None = None,
        outcome: str = "succeeded",
    ) -> dict:
        team = team.strip() if isinstance(team, str) else ""
        if not team:
            raise BrokerError("team must be a non-empty string")
        if gpus not in (1, 2, 4, 8):
            raise BrokerError("gpus must be one of 1, 2, 4, or 8")
        if isinstance(estimated_minutes, bool) or not isinstance(estimated_minutes, int) or estimated_minutes <= 0:
            raise BrokerError("estimated_minutes must be a positive integer")
        if priority not in PRIORITY_ORDER:
            raise BrokerError("priority must be low, normal, or high")
        if not isinstance(client_key, str) or not client_key.strip():
            raise BrokerError("client_key must be a non-empty string")
        if outcome not in TERMINAL_STATES:
            raise BrokerError("outcome must be succeeded, failed, or cancelled")
        runtime = runtime_seconds if runtime_seconds is not None else estimated_minutes * 60
        if isinstance(runtime, bool) or not isinstance(runtime, int) or runtime <= 0:
            raise BrokerError("runtime_seconds must be a positive integer")

        with self.lock, self.db:
            duplicate = self.db.execute(
                "SELECT * FROM jobs WHERE team = ? AND client_key = ?", (team, client_key)
            ).fetchone()
            if duplicate:
                same_request = (
                    duplicate["gpus"] == gpus
                    and duplicate["estimated_minutes"] == estimated_minutes
                    and duplicate["priority"] == priority
                )
                if not same_request:
                    raise BrokerError("client_key already exists with different job details", 409)
                return self._job_dict(duplicate)

            job_id = str(uuid.uuid4())
            self.db.execute(
                """INSERT INTO jobs
                (id, team, gpus, estimated_minutes, priority, client_key, status,
                 submitted_at, runtime_seconds, outcome)
                VALUES (?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?)""",
                (job_id, team, gpus, estimated_minutes, priority, client_key, self.now, runtime, outcome),
            )
            self._schedule()
            return self._job_dict(self.db.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone())

    def get_job(self, job_id: str) -> dict | None:
        with self.lock:
            row = self.db.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            return self._job_dict(row) if row else None

    def list_jobs(self, status: str | None = None) -> list[dict]:
        with self.lock:
            if status and status not in {"queued", "running", *TERMINAL_STATES}:
                raise BrokerError("unknown job status")
            rows = (
                self.db.execute("SELECT * FROM jobs WHERE status = ? ORDER BY submitted_at, client_key", (status,))
                if status
                else self.db.execute("SELECT * FROM jobs ORDER BY submitted_at, client_key")
            )
            return [self._job_dict(row) for row in rows]

    def cancel(self, job_id: str) -> dict:
        with self.lock, self.db:
            row = self.db.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if not row:
                raise BrokerError("job not found", 404)
            if row["status"] in TERMINAL_STATES:
                raise BrokerError("job is already terminal", 409)
            node_id = row["node_id"]
            self.db.execute(
                "UPDATE jobs SET status = 'cancelled', completed_at = ?, finish_at = NULL WHERE id = ?",
                (self.now, job_id),
            )
            if node_id:
                self._refresh_idle(node_id)
            self._schedule()
            return self._job_dict(self.db.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone())

    def list_nodes(self) -> list[dict]:
        with self.lock:
            rows = self.db.execute("SELECT * FROM nodes ORDER BY launched_at, id").fetchall()
            return [self._node_dict(row) for row in rows]

    def _job_dict(self, row: sqlite3.Row) -> dict:
        return {
            "id": row["id"],
            "team": row["team"],
            "gpus": row["gpus"],
            "estimated_minutes": row["estimated_minutes"],
            "priority": row["priority"],
            "client_key": row["client_key"],
            "status": row["status"],
            "submitted_at": iso_time(row["submitted_at"]),
            "started_at": iso_time(row["started_at"]),
            "completed_at": iso_time(row["completed_at"]),
            "wait_seconds": (
                max(0.0, (row["started_at"] if row["started_at"] is not None else row["completed_at"])
                    - row["submitted_at"])
                if row["started_at"] is not None or row["completed_at"] is not None
                else None
            ),
            "node_id": row["node_id"],
        }

    def _node_dict(self, row: sqlite3.Row) -> dict:
        used = self.db.execute(
            "SELECT COALESCE(SUM(gpus), 0) AS used FROM jobs WHERE node_id = ? AND status = 'running'",
            (row["id"],),
        ).fetchone()["used"]
        return {
            "id": row["id"],
            "team": row["team"],
            "type": row["type"],
            "gpus": row["gpus"],
            "used_gpus": used,
            "status": row["status"],
            "launched_at": iso_time(row["launched_at"]),
            "ready_at": iso_time(row["ready_at"]),
            "terminated_at": iso_time(row["terminated_at"]),
        }

    def _active_nodes(self, team: str | None = None) -> list[sqlite3.Row]:
        if team:
            return self.db.execute(
                "SELECT * FROM nodes WHERE status IN ('starting', 'ready') AND team = ? ORDER BY launched_at",
                (team,),
            ).fetchall()
        return self.db.execute(
            "SELECT * FROM nodes WHERE status IN ('starting', 'ready') ORDER BY launched_at"
        ).fetchall()

    def _choose_node_type(self, gpus: int) -> tuple[str, dict]:
        return next((name, spec) for name, spec in NODE_TYPES.items() if spec["gpus"] >= gpus)

    def _launch_node(self, team: str, gpus_needed: int) -> bool:
        active = self._active_nodes()
        if len(active) >= 10:
            return False
        type_name, spec = self._choose_node_type(gpus_needed)
        blocked_until = float(self._get_state("capacity_block_until") or "0")
        if self.now < blocked_until or self.rng.random() < 0.04:
            until = max(blocked_until, self.now + 20 * 60)
            self._set_state("capacity_block_until", repr(until))
            self.db.execute(
                "INSERT INTO provider_events(at, kind, detail) VALUES (?, 'capacity_unavailable', ?)",
                (self.now, "fake provider capacity burst"),
            )
            self.db.execute("UPDATE state SET value = ? WHERE key = 'rng'", (repr(self.rng.getstate()),))
            return False

        never_ready = self.rng.random() < 0.03
        delay = self.rng.randint(4 * 60, 8 * 60)
        node_id = str(uuid.uuid4())
        self.db.execute(
            """INSERT INTO nodes
            (id, team, type, gpus, hourly_price, status, launched_at, ready_at, failed_at, idle_since)
            VALUES (?, ?, ?, ?, ?, 'starting', ?, ?, ?, NULL)""",
            (
                node_id, team, type_name, spec["gpus"], spec["hourly_price"], self.now,
                None if never_ready else self.now + delay,
                self.now + 15 * 60 if never_ready else None,
            ),
        )
        self.db.execute("UPDATE state SET value = ? WHERE key = 'rng'", (repr(self.rng.getstate()),))
        return True

    def _schedule(self) -> None:
        blocked_this_pass: set[str] = set()
        while True:
            queued = self.db.execute(
                "SELECT * FROM jobs WHERE status = 'queued' ORDER BY submitted_at, client_key"
            ).fetchall()
            if not queued:
                return
            by_team: dict[str, list[sqlite3.Row]] = {}
            for job in queued:
                by_team.setdefault(job["team"], []).append(job)

            if self.policy == "fifo":
                candidates = sorted(queued, key=lambda job: (job["submitted_at"], job["client_key"]))
            else:
                turns = {
                    row["team"]: row["turn"]
                    for row in self.db.execute("SELECT team, turn FROM team_turns").fetchall()
                }
                ordered_teams = sorted(
                    (team for team in by_team if team not in blocked_this_pass),
                    key=lambda team: (turns.get(team, -1), team),
                )
                candidates = [
                    sorted(
                        by_team[team],
                        key=lambda job: (PRIORITY_ORDER[job["priority"]], job["submitted_at"], job["client_key"]),
                    )[0]
                    for team in ordered_teams
                ]

            changed = False
            for job in candidates:
                team = job["team"]
                if team in blocked_this_pass:
                    continue
                nodes = self._active_nodes(team)
                ready = []
                for node in nodes:
                    if node["status"] != "ready":
                        continue
                    used = self.db.execute(
                        "SELECT COALESCE(SUM(gpus), 0) AS used FROM jobs "
                        "WHERE node_id = ? AND status = 'running'",
                        (node["id"],),
                    ).fetchone()["used"]
                    if node["gpus"] - used >= job["gpus"]:
                        ready.append((node["gpus"] - used, node))
                if ready:
                    _, node = min(ready, key=lambda item: (item[0] - job["gpus"], item[0]))
                    self.db.execute(
                        "UPDATE jobs SET status = 'running', started_at = ?, "
                        "finish_at = ? WHERE id = ?",
                        (self.now, self.now + job["runtime_seconds"], job["id"]),
                    )
                    self.db.execute("UPDATE jobs SET node_id = ? WHERE id = ?", (node["id"], job["id"]))
                    self._touch_team(team)
                    self._refresh_idle(node["id"])
                    changed = True
                    break

                starting = [node for node in nodes if node["status"] == "starting"]
                if any(node["gpus"] >= job["gpus"] for node in starting):
                    blocked_this_pass.add(team)
                    continue
                if len(self._active_nodes()) < 10:
                    if self._launch_node(team, job["gpus"]):
                        self._touch_team(team)
                    blocked_this_pass.add(team)
                    changed = True
                    break
                blocked_this_pass.add(team)

            if not changed:
                return

    def _touch_team(self, team: str) -> None:
        next_turn = int(self._get_state("team_turn") or "0") + 1
        self._set_state("team_turn", str(next_turn))
        self.db.execute(
            "INSERT INTO team_turns(team, turn) VALUES (?, ?) "
            "ON CONFLICT(team) DO UPDATE SET turn = excluded.turn",
            (team, next_turn),
        )

    def _refresh_idle(self, node_id: str) -> None:
        running = self.db.execute(
            "SELECT 1 FROM jobs WHERE node_id = ? AND status = 'running' LIMIT 1", (node_id,)
        ).fetchone()
        node = self.db.execute("SELECT status FROM nodes WHERE id = ?", (node_id,)).fetchone()
        if node and node["status"] == "ready":
            self.db.execute(
                "UPDATE nodes SET idle_since = ? WHERE id = ?",
                (None if running else self.now, node_id),
            )

    def _settle(self) -> None:
        with self.lock, self.db:
            now = self.now
            failed = self.db.execute(
                "SELECT * FROM nodes WHERE status = 'starting' AND failed_at <= ?", (now,)
            ).fetchall()
            for node in failed:
                self.db.execute(
                    "UPDATE nodes SET status = 'terminated', terminated_at = ?, idle_since = NULL WHERE id = ?",
                    (now, node["id"]),
                )
                self.db.execute(
                    "INSERT INTO provider_events(at, kind, detail) VALUES (?, 'startup_failed', ?)",
                    (now, node["id"]),
                )
            ready = self.db.execute(
                "SELECT id FROM nodes WHERE status = 'starting' AND ready_at <= ?", (now,)
            ).fetchall()
            for node in ready:
                self.db.execute(
                    "UPDATE nodes SET status = 'ready', idle_since = ? WHERE id = ?", (now, node["id"])
                )
            finished = self.db.execute(
                "SELECT * FROM jobs WHERE status = 'running' AND finish_at <= ?", (now,)
            ).fetchall()
            touched_nodes = set()
            for job in finished:
                self.db.execute(
                    "UPDATE jobs SET status = ?, completed_at = ?, finish_at = NULL WHERE id = ?",
                    (job["outcome"], now, job["id"]),
                )
                if job["node_id"]:
                    touched_nodes.add(job["node_id"])
            for node_id in touched_nodes:
                self._refresh_idle(node_id)

            idle = self.db.execute(
                "SELECT id FROM nodes WHERE status = 'ready' AND idle_since IS NOT NULL AND idle_since + ? <= ?",
                (self.idle_seconds, now),
            ).fetchall()
            for node in idle:
                self.db.execute(
                    "UPDATE nodes SET status = 'terminated', terminated_at = ?, idle_since = NULL WHERE id = ?",
                    (now, node["id"]),
                )
            self._schedule()

    def _next_event(self, target: float) -> float:
        times = [target]
        queries = [
            ("SELECT MIN(ready_at) AS value FROM nodes WHERE status = 'starting'", ()),
            ("SELECT MIN(failed_at) AS value FROM nodes WHERE status = 'starting'", ()),
            ("SELECT MIN(finish_at) AS value FROM jobs WHERE status = 'running'", ()),
            (
                "SELECT MIN(idle_since + ?) AS value FROM nodes "
                "WHERE status = 'ready' AND idle_since IS NOT NULL",
                (self.idle_seconds,),
            ),
            ("SELECT CAST(value AS REAL) AS value FROM state WHERE key = 'capacity_block_until'", ()),
        ]
        for query, params in queries:
            row = self.db.execute(query, params).fetchone()
            if row and row["value"] is not None:
                value = float(row["value"])
                if self.now < value <= target:
                    times.append(value)
        return min(times)

    def advance_to(self, target: float) -> float:
        if target < self.now:
            raise BrokerError("simulated time cannot move backwards")
        with self.lock:
            while self.now < target:
                self._settle()
                next_at = self._next_event(target)
                if next_at <= self.now:
                    next_at = target
                self._set_now(next_at)
            self._settle()
            return self.now

    def advance(self, seconds: int) -> float:
        if isinstance(seconds, bool) or not isinstance(seconds, int) or seconds < 0:
            raise BrokerError("seconds must be a non-negative integer")
        return self.advance_to(self.now + seconds)

    def cost_report(self, start: float | None = None, end: float | None = None) -> dict:
        with self.lock:
            window_start = start if start is not None else float("-inf")
            window_end = end if end is not None else self.now
            if window_end < window_start:
                raise BrokerError("cost window end must be after start")
            team_costs: dict[str, dict[str, float]] = {}
            nodes = self.db.execute("SELECT * FROM nodes").fetchall()
            for node in nodes:
                stop = node["terminated_at"] if node["terminated_at"] is not None else self.now
                bill_end = max(stop, node["launched_at"] + 600)
                left = max(node["launched_at"], window_start)
                report_end = max(window_end, node["launched_at"] + 600) if end is None else window_end
                right = min(bill_end, report_end)
                billed_seconds = max(0.0, right - left)
                if billed_seconds <= 0:
                    continue
                active_seconds = self._union_job_seconds(node["id"], left, right)
                rate = node["hourly_price"] / 3600
                entry = team_costs.setdefault(node["team"], {"gpu_hours": 0.0, "cost": 0.0, "idle_cost": 0.0})
                entry["cost"] += billed_seconds * rate
                entry["idle_cost"] += max(0.0, billed_seconds - active_seconds) * rate

            jobs = self.db.execute(
                "SELECT team, gpus, started_at, completed_at FROM jobs WHERE started_at IS NOT NULL"
            ).fetchall()
            for job in jobs:
                finished = job["completed_at"] if job["completed_at"] is not None else self.now
                overlap = max(
                    0.0,
                    min(finished, window_end) - max(job["started_at"], window_start),
                )
                if overlap > 0:
                    entry = team_costs.setdefault(job["team"], {"gpu_hours": 0.0, "cost": 0.0, "idle_cost": 0.0})
                    entry["gpu_hours"] += job["gpus"] * overlap / 3600
            rounded = {
                team: {key: round(value, 4) for key, value in values.items()}
                for team, values in sorted(team_costs.items())
            }
            return {
                "from": iso_time(start),
                "to": iso_time(window_end) if window_end != float("inf") else None,
                "teams": rounded,
                "total_cost": round(sum(item["cost"] for item in rounded.values()), 4),
                "currency": "USD",
            }

    def _union_job_seconds(self, node_id: str, start: float, end: float) -> float:
        rows = self.db.execute(
            "SELECT started_at, completed_at FROM jobs WHERE node_id = ? AND started_at IS NOT NULL",
            (node_id,),
        ).fetchall()
        intervals = []
        for row in rows:
            job_end = row["completed_at"] if row["completed_at"] is not None else self.now
            left = max(start, row["started_at"])
            right = min(end, job_end)
            if right > left:
                intervals.append((left, right))
        intervals.sort()
        total = 0.0
        current_start = current_end = None
        for left, right in intervals:
            if current_end is None or left > current_end:
                if current_end is not None:
                    total += current_end - current_start
                current_start, current_end = left, right
            else:
                current_end = max(current_end, right)
        if current_end is not None:
            total += current_end - current_start
        return total


class BrokerHandler(BaseHTTPRequestHandler):
    broker: Broker

    def _json(self, status: int, payload: dict | list) -> None:
        data = json.dumps(payload, indent=2).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _body(self) -> dict:
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 1_000_000:
                raise BrokerError("request body must be between 1 and 1000000 bytes")
            data = json.loads(self.rfile.read(length))
            if not isinstance(data, dict):
                raise BrokerError("request body must be a JSON object")
            return data
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            raise BrokerError("request body must contain valid JSON") from exc

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        try:
            if parsed.path == "/api/health":
                self._json(200, {"ok": True, "simulated_time": iso_time(self.broker.now)})
            elif parsed.path == "/api/jobs":
                status = parse_qs(parsed.query).get("status", [None])[0]
                self._json(200, self.broker.list_jobs(status))
            elif parsed.path.startswith("/api/jobs/"):
                job_id = parsed.path.removeprefix("/api/jobs/").strip("/")
                job = self.broker.get_job(job_id)
                if job is None:
                    raise BrokerError("job not found", 404)
                self._json(200, job)
            elif parsed.path == "/api/queue":
                self._json(200, self.broker.list_jobs("queued"))
            elif parsed.path == "/api/nodes":
                self._json(200, self.broker.list_nodes())
            elif parsed.path == "/api/cost":
                query = parse_qs(parsed.query)
                start = parse_time(query["from"][0]) if "from" in query else None
                end = parse_time(query["to"][0]) if "to" in query else None
                self._json(200, self.broker.cost_report(start, end))
            elif parsed.path == "/" or parsed.path.startswith("/static/"):
                name = "index.html" if parsed.path == "/" else parsed.path.removeprefix("/static/")
                if Path(name).name != name or name != "index.html":
                    raise BrokerError("not found", 404)
                data = (Path(__file__).parent / "static" / name).read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            else:
                raise BrokerError("not found", 404)
        except BrokerError as exc:
            self._json(exc.status, {"error": str(exc)})
        except (OSError, ValueError) as exc:
            self._json(400, {"error": str(exc)})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        try:
            if parsed.path == "/api/jobs":
                body = self._body()
                result = self.broker.submit(
                    team=body.get("team"),
                    gpus=body.get("gpus"),
                    estimated_minutes=body.get("estimated_minutes"),
                    priority=body.get("priority", "normal"),
                    client_key=body.get("client_key"),
                )
                self._json(202, result)
            elif parsed.path.startswith("/api/jobs/") and parsed.path.endswith("/cancel"):
                job_id = parsed.path.removeprefix("/api/jobs/").removesuffix("/cancel").strip("/")
                self._json(200, self.broker.cancel(job_id))
            elif parsed.path == "/api/clock/advance":
                body = self._body()
                self._json(200, {"simulated_time": iso_time(self.broker.advance(body.get("seconds")))})
            else:
                raise BrokerError("not found", 404)
        except BrokerError as exc:
            self._json(exc.status, {"error": str(exc)})
        except (TypeError, ValueError) as exc:
            self._json(400, {"error": str(exc)})

    def log_message(self, fmt: str, *args) -> None:
        print("%s - %s" % (self.address_string(), fmt % args))


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the simulated shared GPU job broker")
    parser.add_argument("--db", default="data/broker.sqlite3", help="SQLite database path")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--idle-minutes", type=int, default=10)
    args = parser.parse_args()
    broker = Broker(args.db, idle_minutes=args.idle_minutes)
    handler = type("ConfiguredBrokerHandler", (BrokerHandler,), {"broker": broker})
    server = ThreadingHTTPServer(("127.0.0.1", args.port), handler)
    print("Broker dashboard: http://127.0.0.1:%d" % args.port)
    print("Ctrl+C stops the process; SQLite preserves simulated state.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping broker.")
    finally:
        server.server_close()
        broker.close()


if __name__ == "__main__":
    main()
