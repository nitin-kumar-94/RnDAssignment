# Shared GPU Job Broker

This is a small, runnable take-home solution for the fictional Northwind Labs exercise. It uses Python 3.10+ and the standard library only: HTTP server, SQLite persistence, fake cloud provider, simulator, trace runner, and a browser dashboard.

## What the assignment is asking

Teams submit jobs that need 1, 2, 4, or 8 GPUs. The broker queues and schedules them on rented nodes, models delayed or failed node launches, terminates idle nodes, supports job cancellation, reports per-team GPU-hours and cost, survives restarts, and replays the supplied week of trace data. The full-stack track asks for a page showing the queue, nodes, and cost.

## Start the service

From this directory:

```powershell
python --version
python -m unittest -v
python broker.py
```

Open <http://127.0.0.1:8000>. The first run creates `data/broker.sqlite3`; stop and restart the process to verify persistence. Set an idle timeout with `python broker.py --idle-minutes 10`, or a different SQLite file with `python broker.py --db path\to\broker.sqlite3`.

The dashboard's **Advance 5 simulated minutes** button is for demonstration. The broker also has a simulated clock API; no wall-clock sleeps are used for jobs or node startup.

## API

All endpoints are on the same origin; the development server binds only to localhost.

| Method and path | Purpose |
|---|---|
| `POST /api/jobs` | Submit JSON: `team`, `gpus`, `estimated_minutes`, `priority` (`low`, `normal`, `high`), `client_key`. |
| `GET /api/jobs` | List jobs; optional `?status=queued` (or running / terminal state). |
| `GET /api/queue` | List queued jobs. |
| `GET /api/jobs/{id}` | Retrieve a job by its id. |
| `POST /api/jobs/{id}/cancel` | Cancel a queued or running job. |
| `GET /api/nodes` | List starting, ready, and terminated fake nodes. |
| `GET /api/cost?from={ISO-8601}&to={ISO-8601}` | Report team GPU-hours, total cost, and idle-cost portion. Either bound may be omitted. |
| `POST /api/clock/advance` | Move simulated time by JSON `{"seconds": 300}`. |
| `GET /api/health` | Liveness and current simulated time. |

Submitting the same `client_key` for the same team and payload returns the existing job. Reusing it for different details returns HTTP 409. A key is scoped to its team.

Example:

```powershell
Invoke-RestMethod -Method Post http://127.0.0.1:8000/api/jobs `
  -ContentType 'application/json' `
  -Body '{"team":"vision","gpus":2,"estimated_minutes":30,"priority":"normal","client_key":"vision-build-001"}'
```

## Scheduling and accounting decisions

* **Team isolation:** A node is pinned to the team that caused it to launch. Jobs from different teams never share a node, reflecting Security's strongest stated concern. This trades some packing efficiency for a simple tenant boundary; isolation at the OS/data layer would be needed in a real cloud service.
* **Fairness:** The default policy gives teams rotating turns; within a team's turn, high priority runs before normal and low, then oldest submission. Priority cannot preempt running work. `fifo` is the comparison policy and ignores priority.
* **Packing and launch:** Use the smallest node type that fits a job. Fit a queued job into the best-fit ready node for its team; otherwise launch a team-dedicated node when capacity permits. At most ten starting or ready nodes may exist. Startup is uniformly 4–8 simulated minutes, with a 3% failure after 15 minutes. Provider capacity errors occur in 20-minute bursts and leave work queued for retry.
* **Idle cleanup and billing:** A ready node with no running jobs for the configured idle timeout is terminated. Node cost starts at launch and has a 10-minute minimum. All of a node's cost—including idle time—is attributed to its pinned team. GPU-hours are separately counted as requested GPUs × actual time running, per the exercise clarification.
* **Simulation and restart:** SQLite stores jobs, nodes, provider events, the simulated clock, and PRNG state. Restarting resumes from stored time and state. Advancing jumps between scheduled transitions (launch-ready/failure, job finish, and idle termination), rather than sleeping.
* **Trace data:** All timestamps are normalized to UTC. The two unsupported GPU requests (3 and 16) are rejected and reported rather than silently rounded or capped. Trace runtime is used after dispatch and the supplied terminal outcome is applied on completion. Interruptible nodes and preemption are intentionally omitted.

## Replay and analysis

```powershell
python replay.py --trace 01a_trace.csv --output replay_report.json
```

The command runs both policies with the same provider seed and prints per-team p50/p95/p99 wait minutes, outcome counts, cost by team, total cost, and rejected input rows. Scheduling changes the order of provider calls, so later random launch outcomes need not map to the same team/node between policies. The generated `replay_report.json` is intended to be included with the submission. Results are reproducible for the same code and trace.

### Results and interpretation

This run accepted 492 jobs and rejected the two invalid GPU requests. Both policies finished with 443 succeeded, 31 failed, and 18 cancelled jobs.

| Team | Fair p95 wait (min) | FIFO p95 wait (min) |
|---|---:|---:|
| forecast | 126.67 | 126.58 |
| nlp | 250.02 | 66.68 |
| platform | 322.80 | 347.30 |
| speech | 52.68 | 97.77 |
| vision | 245.42 | 264.97 |

Fair scheduling cost **$3,065.38** total versus **$3,061.13** for FIFO (about 0.14% more). Fair turns improve the tail for platform, speech, and vision in this run, but nlp's p95 is much worse; FIFO is not universally better either. The small total-cost difference suggests the 10-node cap, launch behavior, and team-isolation packing dominate this workload more than the queue-order policy. This is a reason to consider per-team GPU budgets/deficit fairness and rerun the comparison, not to declare one policy the winner. Idle node cost is included in each team's total.

These are simulated, seed-specific results. The random stream is reproducible, but different scheduling orders can map later provider draws to different launches, so the cost difference is not a controlled experiment isolating only the ordering rule. `replay_report.json` contains p50/p95/p99 waits, team costs, and the complete assumptions.

## Tests

`python -m unittest -v` covers idempotency and conflicting retries, validation, tenant isolation, priority order, cancellation and reaping, minimum/idle cost, and restart recovery.

## Scope and next steps

This is a deliberately bounded three-hour exercise, not a production scheduler. Included: requirements 1–4 and 7, a simple cost report (6), the Full-stack dashboard, and trace replay/analysis (8). Fair turn-taking is the chosen simple fairness policy (5). The interruptible-node comparison, richer fairness policy, authentication, deployment, and production-grade observability are cut. Next steps would add explicit fairness/alternative-policy experiments, integration and load tests, metrics/alerts, and tenant authorization.

## AI and time note

AI assistant using Copilot SDK in VS Code was used to explain the prompt, scaffold and implement the service/UI/replay/tests, and review the trace assumptions. The candidate should verify this note and add their actual start/finish times and time spent before submitting; do not claim a duration that did not happen.

Work started: 2026-12-11 (local time; exact time and finish time to be filled in by the candidate).
Total work time, including AI-tool time: **fill in your actual total before submission**.
