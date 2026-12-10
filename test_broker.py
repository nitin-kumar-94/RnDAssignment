import tempfile
import unittest
from pathlib import Path

from broker import Broker, BrokerError


class BrokerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.database = Path(self.temp.name) / "broker.sqlite3"
        self.broker = Broker(self.database, idle_minutes=2, seed=3, start_at=1_700_000_000)

    def tearDown(self):
        self.broker.close()
        self.temp.cleanup()

    def submit(self, **overrides):
        data = {
            "team": "vision",
            "gpus": 1,
            "estimated_minutes": 5,
            "priority": "normal",
            "client_key": "client-1",
        }
        data.update(overrides)
        return self.broker.submit(**data)

    def test_idempotency_returns_existing_job_and_conflict_is_explicit(self):
        first = self.submit()
        duplicate = self.submit()
        self.assertEqual(first["id"], duplicate["id"])
        self.assertEqual(len(self.broker.list_jobs()), 1)
        with self.assertRaises(BrokerError) as error:
            self.submit(gpus=4)
        self.assertEqual(error.exception.status, 409)

    def test_invalid_gpu_count_is_rejected(self):
        with self.assertRaisesRegex(BrokerError, "gpus must be one"):
            self.submit(gpus=3)

    def test_capacity_unavailable_keeps_job_queued_then_retries(self):
        self.broker._set_state("capacity_block_until", str(self.broker.now + 20 * 60))
        job = self.submit()
        self.assertEqual(job["status"], "queued")
        self.assertEqual(self.broker.list_nodes(), [])
        self.broker.advance(20 * 60)
        self.broker.advance(8 * 60)
        self.assertEqual(self.broker.get_job(job["id"])["status"], "running")

    def test_nodes_are_tenant_isolated_and_job_finishes_at_simulated_runtime(self):
        one = self.submit()
        other = self.submit(team="speech", client_key="speech-job")
        self.assertEqual(one["status"], "queued")
        self.assertEqual(other["status"], "queued")
        self.broker.advance(8 * 60)
        one = self.broker.get_job(one["id"])
        other = self.broker.get_job(other["id"])
        self.assertEqual(one["status"], "running")
        self.assertEqual(other["status"], "running")
        self.assertNotEqual(one["node_id"], other["node_id"])
        nodes = self.broker.list_nodes()
        self.assertEqual({node["team"] for node in nodes}, {"vision", "speech"})
        self.broker.advance(5 * 60)
        self.assertEqual(self.broker.get_job(one["id"])["status"], "succeeded")

    def test_cancel_releases_capacity_and_idle_reaper_terminates_node(self):
        job = self.submit()
        self.broker.advance(8 * 60)
        running = self.broker.get_job(job["id"])
        cancelled = self.broker.cancel(job["id"])
        self.assertEqual(cancelled["status"], "cancelled")
        self.broker.advance(3 * 60)
        node = next(node for node in self.broker.list_nodes() if node["id"] == running["node_id"])
        self.assertEqual(node["status"], "terminated")

    def test_restart_preserves_jobs_nodes_clock_and_cost(self):
        job = self.submit()
        self.broker.advance(8 * 60)
        old_now = self.broker.now
        old_nodes = self.broker.list_nodes()
        self.broker.close()
        self.broker = Broker(self.database, idle_minutes=2, seed=99)
        self.assertEqual(self.broker.now, old_now)
        self.assertEqual(self.broker.get_job(job["id"])["status"], "running")
        self.assertEqual(self.broker.list_nodes(), old_nodes)
        self.broker.advance(5 * 60)
        self.assertEqual(self.broker.get_job(job["id"])["status"], "succeeded")

    def test_cost_report_charges_ten_minute_minimum_and_attributes_idle_cost(self):
        self.submit(estimated_minutes=1)
        self.broker.advance(8 * 60)
        report = self.broker.cost_report()
        self.assertAlmostEqual(report["teams"]["vision"]["gpu_hours"], 1 / 60, places=4)
        self.assertGreaterEqual(report["teams"]["vision"]["cost"], 1 / 6)
        self.assertGreater(report["teams"]["vision"]["idle_cost"], 0)

    def test_high_priority_precedes_low_priority_for_same_team(self):
        low = self.submit(client_key="low", priority="low")
        high = self.submit(client_key="high", priority="high")
        self.broker.advance(8 * 60)
        running = [job for job in self.broker.list_jobs() if job["status"] == "running"]
        self.assertEqual(len(running), 1)
        self.assertEqual(running[0]["id"], high["id"])
        self.assertEqual(self.broker.get_job(low["id"])["status"], "queued")


if __name__ == "__main__":
    unittest.main()
