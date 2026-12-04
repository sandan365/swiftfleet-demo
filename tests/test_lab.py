import contextlib
import io
import json
from pathlib import Path
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch
import numpy as np
import pandas as pd
from swiftfleet import catalog, db, settings as S
from swiftfleet.features import forecast_features
from swiftfleet.generate import black_friday, generate
from swiftfleet.validate import validate


def request():
    return {"service": "ride", "zone": "Mitte", "customer_id": "C0001", "vehicle": "car",
            "distance_km": 5.0, "traffic_index": .5, "merchant_id": None, "menu_id": None, "quantity": 1}


class IsolatedData(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        root = Path(self.temp.name)
        self.patches = [patch.object(S, "DATA", root), patch.object(S, "DB", root / "operations.sqlite"),
                        patch.object(S, "MODELS", root / "models"), patch.object(S, "REPORTS", root / "reports")]
        for p in self.patches:
            p.start()
        db.init()

    def tearDown(self):
        for p in reversed(self.patches):
            p.stop()
        self.temp.cleanup()


class DurabilityTests(IsolatedData):
    def test_same_key_is_durable_and_changed_payload_is_rejected(self):
        payload = request()
        a, created = db.accept("same-key", payload, catalog.quote(payload))
        db.init()
        b, again = db.accept("same-key", payload, catalog.quote(payload))
        self.assertTrue(created)
        self.assertFalse(again)
        self.assertEqual(a, b)
        with self.assertRaises(ValueError):
            db.accept("same-key", {**payload, "distance_km": 7}, {})
        self.assertEqual(db.snapshot()["pending"], 1)

    def test_concurrent_admission_never_exceeds_cap(self):
        db.update_controls({"max_pending": 10})
        def accept(i):
            try:
                db.accept(f"key-{i:08}", request(), {})
                return True
            except db.QueueFull:
                return False
        with ThreadPoolExecutor(max_workers=8) as pool:
            self.assertEqual(sum(pool.map(accept, range(30))), 10)
        self.assertEqual(db.snapshot()["pending"], 10)

    def test_kafka_duplicate_does_not_repeat_completion(self):
        response, _ = db.accept("kafka-key", request(), {}, "kafka")
        with db.connect() as conn:
            event = json.loads(conn.execute("SELECT payload FROM outbox").fetchone()[0])
        self.assertEqual(db.snapshot()["unpublished"], 1)
        self.assertIsNone(db.claim())
        db.dispatch_event(event)
        db.dispatch_event(event)
        row = db.claim()
        self.assertEqual(row["id"], response["order_id"])
        self.assertIsNotNone(db.complete(row["id"]))
        db.dispatch_event(event)
        self.assertIsNone(db.claim())
        self.assertEqual(db.snapshot()["counts"]["completed"], 1)

    def test_claim_recovers_after_crash_lease_and_three_failures_quarantine(self):
        response, _ = db.accept("crash-key", request(), {})
        row = db.claim()
        with db.connect() as conn:
            conn.execute("UPDATE orders SET lease_until=? WHERE id=?", (time.time()-1, row["id"]))
        self.assertEqual(db.claim()["id"], response["order_id"])
        db.release_failed(row["id"], "injected")
        db.claim()
        db.release_failed(row["id"], "injected again")
        self.assertEqual(db.snapshot()["dead_letters"], 1)
        self.assertEqual(db.snapshot()["counts"]["failed"], 1)

    def test_bad_event_is_rejected(self):
        for event in ({"schema_version": 2}, {"schema_version": 1, "order_id": "missing", "request": {}}):
            with self.assertRaises(ValueError):
                db.dispatch_event(event)


class DataTests(IsolatedData):
    def test_black_friday_after_fourth_thursday(self):
        from datetime import datetime
        self.assertTrue(black_friday(datetime(2026, 11, 27)))
        self.assertTrue(black_friday(datetime(2024, 11, 29)))
        self.assertFalse(black_friday(datetime(2024, 11, 22)))

    def test_discounts_and_invalid_menu(self):
        q = catalog.quote(request())
        self.assertEqual(q["discount_pct"], 15)
        self.assertEqual(q["payable_cents"], 1062)  # 1250 less half-up 187.5 cents.
        self.assertEqual(catalog.quote(request(), sale=False)["discount_pct"], 0)
        food = {**request(), "service": "food", "merchant_id": "M001", "menu_id": "M002-1"}
        with self.assertRaises(ValueError):
            catalog.quote(food)

    def test_generated_data_reconciles_to_complete_grid(self):
        with contextlib.redirect_stdout(io.StringIO()):
            generate(days=2)
            report = validate()
        self.assertTrue(report["passed"])
        self.assertEqual(len(pd.read_csv(S.DATA / "hourly_demand.csv")), 2*24*8)

    def test_lags_do_not_cross_groups_or_use_current_target(self):
        times = pd.date_range("2026-11-01", periods=200, freq="h", tz="UTC")
        rows = [{"timestamp": t, "zone": zone, "service": "ride", "orders": i+offset,
                 "discount_pct": 0, "rain_index": 0}
                for zone, offset in [("Mitte", 0), ("Kreuzberg", 1000)] for i, t in enumerate(times)]
        frame = forecast_features(pd.DataFrame(rows))
        for row in frame.itertuples():
            self.assertEqual(row.orders-row.lag_1, 1)
            self.assertEqual(row.orders-row.lag_24, 24)
            self.assertEqual(row.orders-row.lag_168, 168)

    def test_psi_requires_minimum_samples(self):
        from swiftfleet.assistant import psi
        reference = {"edges": [-1e12, .5, 1e12], "proportions": [.5, .5]}
        self.assertIsNone(psi(reference, [0]*49))
        self.assertAlmostEqual(psi(reference, [0, 1]*50), 0)
        self.assertGreater(psi(reference, [1]*100), .25)


class APIContractTests(IsolatedData):
    def test_intake_controls_retries_and_metrics(self):
        from fastapi.testclient import TestClient
        from swiftfleet.api import app, runtime
        # Single lifespan per test process; all runtime state is isolated in this test DB.
        with patch.dict("os.environ", {"ADMIN_TOKEN": "test-token"}), TestClient(app) as client:
            self.assertEqual(client.post("/control", json={"paused": True}).status_code, 403)
            headers = {"X-Admin-Token": "test-token"}
            self.assertEqual(client.post("/control", json={"paused": True}, headers=headers).status_code, 200)
            key = {"Idempotency-Key": "test-api-key"}
            first = client.post("/orders", json=request(), headers=key)
            self.assertEqual(first.status_code, 202, first.text)
            second = client.post("/orders", json=request(), headers=key)
            self.assertEqual(first.json(), second.json())
            conflict = client.post("/orders", json={**request(), "distance_km": 8}, headers=key)
            self.assertEqual(conflict.status_code, 409)
            self.assertEqual(client.post("/orders", json=request()).status_code, 422)
            self.assertEqual(client.get("/health").status_code, 200)
            self.assertIn("swiftfleet_http_duration_seconds_bucket", client.get("/metrics").text)
            self.assertEqual(client.post("/control", json={"workers": 99}, headers=headers).status_code, 422)
            client.post("/control", json={"paused": False}, headers=headers)
            deadline = time.monotonic()+3
            while time.monotonic() < deadline and db.snapshot()["pending"]:
                time.sleep(.05)
            self.assertEqual(db.snapshot()["counts"].get("completed"), 1)
        self.assertTrue(all(not t.is_alive() for t in runtime.threads))


class AssistantTests(IsolatedData):
    def test_auto_waits_for_three_samples_and_respects_cooldown(self):
        from swiftfleet import assistant
        snapshot = {"pending": 100, "oldest_pending_seconds": 20, "controls": dict(db.DEFAULT_CONTROLS),
                    "kafka_healthy": True, "unpublished": 0, "kafka_lag": 0, "dead_letters": 0}
        actions = []

        def fake_http(url, body=None, headers=None, timeout=5):
            if url.endswith('/control'):
                actions.append(body)
                return 200, body
            return 200, snapshot

        with patch.object(assistant, "http", side_effect=fake_http), \
             patch.object(assistant.time, "sleep", side_effect=[None, None, None, KeyboardInterrupt]), \
             contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(KeyboardInterrupt):
                assistant.main(["--auto"])
        self.assertEqual(actions, [{"workers": 3}])
        # A deliberate operator pause must suppress auto scaling even with a backlog.
        snapshot["controls"]["paused"] = True
        actions.clear()
        (S.REPORTS / "assistant.json").unlink()
        with patch.object(assistant, "http", side_effect=fake_http), \
             patch.object(assistant.time, "sleep", side_effect=[None, None, None, KeyboardInterrupt]), \
             contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(KeyboardInterrupt):
                assistant.main(["--auto"])
        self.assertEqual(actions, [])


if __name__ == "__main__":
    unittest.main()
