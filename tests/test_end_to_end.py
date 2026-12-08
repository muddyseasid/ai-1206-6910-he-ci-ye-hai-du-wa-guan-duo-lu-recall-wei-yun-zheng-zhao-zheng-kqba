import contextlib
import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from helium_dewar_recall.cli import main as cli_main
from helium_dewar_recall.http_server import create_http_server
from helium_dewar_recall.service_bus import DewarRecallServiceBus


class TestEndToEnd(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "e2e.sqlite3"
        self.bus = DewarRecallServiceBus(db_path=self.db_path)

    def tearDown(self) -> None:
        self._tmpdir.cleanup()

    @staticmethod
    def _vessel(
        dewar_id,
        *,
        boiloff=0.18,
        position=1,
        expiry="2027-01-01T00:00:00Z",
        depot="DEPOT-EAST-01",
        thermal=(0.96, 0.95, 0.94, 0.95, 0.94),
        distance=12.0,
    ):
        return {
            "dewar_id": dewar_id,
            "depot_id": depot,
            "region_code": "CN-EAST",
            "volume_liters": 250.0,
            "connector_std": "CGA-580",
            "purity_pct": 99.9995,
            "daily_boiloff_pct": boiloff,
            "thermal_vector": list(thermal),
            "stock_tags": ["mri", "3.0t", "cga-580", "250l"],
            "historical_position": position,
            "exposure_count": 40,
            "click_count": 15,
            "distance_km": distance,
            "permits": [
                {
                    "permit_id": f"HZ-{dewar_id}",
                    "carrier_id": "CAR-01",
                    "dewar_id": dewar_id,
                    "hazard_class": "UN1963-HELIUM-REFRIGERATED",
                    "valid_from_utc": "2025-01-01T00:00:00Z",
                    "valid_until_utc": expiry,
                    "status": "ACTIVE",
                }
            ],
        }

    def _request(self, request_id="REQ-T", vessels=1):
        return {
            "request_id": request_id,
            "hospital_code": "00412",
            "hospital_name": "华东第一人民医院影像中心",
            "emergency_tier": 1,
            "region_code": "CN-EAST",
            "target_depot_id": "DEPOT-EAST-01",
            "volume_raw": "250 L",
            "connector_raw": "CGA-580",
            "purity_raw": "5.5N",
            "requested_vessels": vessels,
            "notes": "3.0T超导磁体 low-boiloff 紧急补液",
        }

    def test_demo_pipeline_releases_compliant_and_quarantines_high_boiloff(self) -> None:
        export_path = Path(self._tmpdir.name) / "demo_ledger.json"
        out = self.bus.run_demo_scenario(export_path=export_path)
        self.assertEqual(out["lexer_summary"]["valid_requests"], 2)
        self.assertEqual(out["quota_allocation"]["conservation_delta"], 0)
        self.assertTrue(out["hash_chain_verification"]["valid"])
        self.assertTrue(export_path.is_file())
        self.assertGreater(out["ledger_summary"]["release_count"], 0)
        self.assertGreater(out["ledger_summary"]["quarantine_count"], 0)

    def test_release_receipt_lists_usable_vessels_and_block_reasons(self) -> None:
        out = self.bus.run_demo_scenario()
        receipts = out["release_receipts"]
        self.assertEqual(len(receipts), out["lexer_summary"]["valid_requests"])
        for receipt in receipts:
            self.assertEqual(receipt["usable_count"], len(receipt["usable_vessels"]))
            self.assertLessEqual(receipt["usable_count"], receipt["requested_vessels"])
            for blocked in receipt["blocked_vessels"]:
                self.assertTrue(blocked["reason_codes"])
                self.assertIn(blocked["dewar_id"], [b["dewar_id"] for b in receipt["blocked_vessels"]])
        self.assertNotIn(
            "DW-HZ-250-005",
            {u["dewar_id"] for r in receipts for u in r["usable_vessels"]},
        )
        all_reasons = {c for r in receipts for b in r["blocked_vessels"] for c in b["reason_codes"]}
        self.assertIn("BOILOFF_EXCEEDED", all_reasons)

    def test_front_gated_out_backfills_compliant_tail_within_deadline(self) -> None:
        fleet = [
            self._vessel(
                "DW-FRONT-EXPIRE",
                position=1,
                expiry="2026-06-01T00:00:00Z",
                thermal=(0.97, 0.96, 0.95, 0.96, 0.97),
                distance=5.0,
            ),
            self._vessel("DW-FRONT-BOILOFF", position=2, boiloff=0.90),
            self._vessel(
                "DW-BACKFILL-OK",
                position=12,
                boiloff=0.15,
                thermal=(0.55, 0.54, 0.53, 0.52, 0.51),
                distance=300.0,
            ),
        ]
        out = self.bus.execute_dispatch(
            [self._request()],
            fleet,
            check_utc="2026-06-15T00:00:00Z",
            top_k=1,
            recheck_budget_seconds=5.0,
        )
        receipt = out["release_receipts"][0]
        self.assertEqual(receipt["usable_vessel_ids"], ["DW-BACKFILL-OK"])
        self.assertEqual(receipt["shortfall_vessels"], 0)
        self.assertTrue(receipt["recheck"]["triggered"])
        self.assertIn("DW-BACKFILL-OK", receipt["recheck"]["backfilled_vessels"])
        self.assertFalse(receipt["recheck"]["deadline_hit"])

    def test_zero_deadline_budget_does_not_recheck(self) -> None:
        fleet = [
            self._vessel(
                "DW-FRONT-EXPIRE",
                position=1,
                expiry="2026-06-01T00:00:00Z",
                thermal=(0.97, 0.96, 0.95, 0.96, 0.97),
                distance=5.0,
            ),
            self._vessel(
                "DW-BACKFILL-OK",
                position=12,
                boiloff=0.15,
                thermal=(0.55, 0.54, 0.53, 0.52, 0.51),
                distance=300.0,
            ),
        ]
        out = self.bus.execute_dispatch(
            [self._request()],
            fleet,
            check_utc="2026-06-15T00:00:00Z",
            top_k=1,
            recheck_budget_seconds=0.0,
        )
        receipt = out["release_receipts"][0]
        self.assertEqual(receipt["usable_vessels"], [])
        self.assertEqual(receipt["shortfall_vessels"], 1)
        self.assertTrue(receipt["recheck"]["deadline_hit"])
        self.assertEqual(receipt["recheck"]["backfilled_vessels"], [])

    def test_out_of_distribution_vessel_never_released(self) -> None:
        # Extreme purity/boil-off feature combination is OOD for the frozen ranker profile.
        fleet = [
            self._vessel("DW-NORMAL", position=1, boiloff=0.18),
            self._vessel("DW-OOD-EXTREME", position=2, boiloff=0.44),
        ]
        fleet[1]["purity_pct"] = 99.99999
        fleet[1]["distance_km"] = 4000.0
        out = self.bus.execute_dispatch(
            [self._request(vessels=2)],
            fleet,
            check_utc="2026-06-15T00:00:00Z",
            top_k=5,
        )
        receipt = out["release_receipts"][0]
        ood_ids = {
            b["dewar_id"]
            for b in receipt["blocked_vessels"]
            if "OOD_ANOMALY_EXCLUDED" in b["reason_codes"]
        }
        self.assertIn("DW-OOD-EXTREME", ood_ids)
        self.assertNotIn("DW-OOD-EXTREME", receipt["usable_vessel_ids"])

    def test_degraded_dirty_scenario_isolates_sentinels_boundary_and_overlaps(self) -> None:
        export_path = Path(self._tmpdir.name) / "degraded_ledger.json"
        out = self.bus.run_degraded_scenario(export_path=export_path)
        self.assertEqual(out["lexer_summary"]["rejected_requests"], 2)
        self.assertEqual(out["lexer_summary"]["valid_requests"], 3)
        self.assertEqual(out["quota_allocation"]["conservation_delta"], 0)
        self.assertTrue(out["hash_chain_verification"]["valid"])

        entries = self.bus.ledger.list_entries("QUARANTINED")
        all_reasons = {code for e in entries for code in e.reason_codes}
        self.assertIn("ERR_NULL_SENTINEL", all_reasons)
        self.assertIn("PERMIT_EXPIRED_BOUNDARY", all_reasons)
        self.assertIn("PERMIT_WINDOW_OVERLAP", all_reasons)
        self.assertIn("BOILOFF_EXCEEDED", all_reasons)
        self.assertEqual(out["offline_eval_edge"]["empty_hits_count"], 1)
        self.assertEqual(out["offline_eval_edge"]["no_relevant_gt_count"], 1)

    def test_policy_rollback_rerun_matches_original_dispatch_and_eval(self) -> None:
        baseline = self.bus.run_degraded_scenario()
        self.bus.publish_policy_update(
            expected_version=1,
            updates={"max_daily_boiloff_pct": 0.20, "temperature": 1.35, "rrf_k": 70},
            note="strict summer boiloff limit",
        )
        rolled = self.bus.rollback_policy_update(expected_version=2, target_version=1)
        self.assertEqual(rolled["record"]["version"], 3)
        self.assertEqual(rolled["record"]["config_hash"], baseline["config_hash"])
        rerun = self.bus.run_degraded_scenario()
        self.assertEqual(baseline["config_hash"], rerun["config_hash"])
        self.assertEqual(baseline["release_receipts"], rerun["release_receipts"])
        self.assertEqual(baseline["offline_eval_edge"], rerun["offline_eval_edge"])
        self.assertEqual(
            baseline["quota_allocation"]["conservation_delta"],
            rerun["quota_allocation"]["conservation_delta"],
        )

    def test_policy_publish_and_stale_lock_via_service_bus(self) -> None:
        old_hash = self.bus.vault.get_active_policy().config_hash
        updated = self.bus.publish_policy_update(
            expected_version=1,
            updates={"max_daily_boiloff_pct": 0.20, "temperature": 1.35},
            note="strict summer boiloff limit",
        )
        self.assertEqual(updated["record"]["version"], 2)
        self.assertNotEqual(updated["record"]["config_hash"], old_hash)
        self.assertEqual(self.bus.gate.policy.config_hash, updated["record"]["config_hash"])
        self.assertEqual(self.bus.ranker.profile.config_hash, updated["record"]["config_hash"])
        self.assertEqual(self.bus.ledger.active_config_hash, updated["record"]["config_hash"])

    def test_http_server_routes_and_conflict_status(self) -> None:
        server = create_http_server(self.bus, host="127.0.0.1", port=0)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as resp:
                health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["status"], "ok")
                self.assertEqual(health["active_policy_version"], 1)

            with urllib.request.urlopen(f"http://127.0.0.1:{port}/routes", timeout=3) as resp:
                routes = json.loads(resp.read().decode("utf-8"))["routes"]
                self.assertGreaterEqual(len(routes), 12)

            req_body = json.dumps(
                {
                    "expected_version": 99,
                    "updates": {"max_daily_boiloff_pct": 0.3},
                }
            ).encode("utf-8")
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/policy/publish",
                data=req_body,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(req, timeout=3)
            self.assertEqual(ctx.exception.code, 409)
        finally:
            server.shutdown()
            server.server_close()

    def test_cli_demo_and_degraded_commands(self) -> None:
        cli_db = Path(self._tmpdir.name) / "cli_e2e.sqlite3"
        exp = Path(self._tmpdir.name) / "cli_export.json"
        buf1 = io.StringIO()
        with contextlib.redirect_stdout(buf1):
            rc_demo = cli_main(["--db-path", str(cli_db), "demo", "--export-path", str(exp)])
        self.assertEqual(rc_demo, 0)
        self.assertTrue(exp.is_file())
        demo_out = json.loads(buf1.getvalue())
        self.assertEqual(demo_out["quota_allocation"]["conservation_delta"], 0)

        buf2 = io.StringIO()
        with contextlib.redirect_stdout(buf2):
            rc_deg = cli_main(["--db-path", str(cli_db), "degraded"])
        self.assertEqual(rc_deg, 0)
        deg_out = json.loads(buf2.getvalue())
        self.assertEqual(deg_out["lexer_summary"]["rejected_requests"], 2)

    def test_cli_stale_policy_publish_exits_nonzero(self) -> None:
        cli_db = Path(self._tmpdir.name) / "cli_stale.sqlite3"
        with contextlib.redirect_stdout(io.StringIO()):
            rc_ok = cli_main(["--db-path", str(cli_db), "publish-policy", "--expected-version", "1", "--max-boiloff", "0.35"])
        self.assertEqual(rc_ok, 0)
        buf_err = io.StringIO()
        with contextlib.redirect_stdout(buf_err):
            rc_stale = cli_main(["--db-path", str(cli_db), "publish-policy", "--expected-version", "1", "--max-boiloff", "0.50"])
        self.assertEqual(rc_stale, 2)
        self.assertEqual(json.loads(buf_err.getvalue())["code"], "STALE_POLICY_VERSION")


if __name__ == "__main__":
    unittest.main()
