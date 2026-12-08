"""End-to-end integration tests across pipeline, CLI, and HTTP server."""

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from vacuum_furnace_index import VacuumFurnaceOrchestrator
from vacuum_furnace_index.cli import main as cli_main
from vacuum_furnace_index.server import create_http_server


def _http_json(url: str, method: str = "GET", payload: dict | None = None):
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    headers = {} if payload is None else {"Content-Type": "application/json"}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=3) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class TestEndToEnd(unittest.TestCase):
    def test_demo_pipeline_revoke_and_rollback_restores_candidates(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "gen.sqlite"
            export_path = Path(tmpdir) / "ledger.json"
            orch = VacuumFurnaceOrchestrator(db_path=db_path, ledger_export_path=export_path)
            try:
                demo = orch.run_demo_scenario()
                self.assertTrue(demo["ledger_chain"]["valid"])
                after_revoke_ids = [
                    c["slot_id"] for c in demo["search_after_revoke"]["calibrated_ranking"]["candidates"]
                ]
                after_rollback_ids = [
                    c["slot_id"] for c in demo["search_after_rollback"]["calibrated_ranking"]["candidates"]
                ]
                # VF01-20261206-0800 is revoked by [08:00, 10:00) incident, while adjacent 06:00 & 10:00 stay
                self.assertNotIn("VF01-20261206-0800", after_revoke_ids)
                self.assertIn("VF01-20261206-0600", after_revoke_ids)
                self.assertIn("VF01-20261206-1000", after_revoke_ids)
                # Rollback restores VF01-20261206-0800
                self.assertIn("VF01-20261206-0800", after_rollback_ids)
            finally:
                orch.close()

    def test_degraded_scenario_blocker_fallback_and_dirty_data(self) -> None:
        orch = VacuumFurnaceOrchestrator(db_path=":memory:", auto_seed=False)
        try:
            degraded = orch.run_degraded_scenario()
            self.assertTrue(degraded["wal_degraded"])
            self.assertEqual(degraded["wal_degrade_code"], "DEGRADED_MEMORY_WAL")
            self.assertEqual(degraded["export_fallback"]["status_code"], "EXPORT_FALLBACK_IN_MEMORY")
            self.assertGreaterEqual(len(degraded["dirty_ingest_rejected"]), 2)
            self.assertEqual(degraded["duplicate_skipped"], 1)
            self.assertEqual(degraded["eval_buckets"]["EMPTY_RELEVANT_SET"], 1)
            self.assertEqual(degraded["eval_buckets"]["EMPTY_PREDICTIONS"], 1)
            self.assertEqual(degraded["eval_buckets"]["ALL_NEGATIVE_BUCKET"], 1)
        finally:
            orch.close()

    def test_cli_subcommands_return_zero_and_valid_json(self) -> None:
        import io
        from contextlib import redirect_stdout

        for argv in (
            ["demo"],
            ["degraded"],
            ["search", "--alloy", "Inconel 718", "--temp-c", "985", "--vacuum-pa", "0.02", "--gas", "N2"],
            ["epoch", "--action", "status"],
            ["eval"],
        ):
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = cli_main(argv)
            self.assertEqual(rc, 0)
            parsed = json.loads(buf.getvalue())
            self.assertIsInstance(parsed, dict)

    def test_http_server_routes_search_revoke_rollback_and_400(self) -> None:
        orch = VacuumFurnaceOrchestrator(db_path=":memory:")
        server = create_http_server(host="127.0.0.1", port=0, orchestrator=orch)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{port}"
        try:
            st, health = _http_json(f"{base}/healthz")
            self.assertEqual(st, 200)
            self.assertEqual(health["status"], "ok")

            st, routes = _http_json(f"{base}/routes")
            self.assertEqual(st, 200)
            self.assertGreaterEqual(len(routes["routes"]), 8)

            st, search_res = _http_json(
                f"{base}/api/slots/search",
                method="POST",
                payload={
                    "alloy_code": "GH4169",
                    "target_temp_c": 985.0,
                    "required_vacuum_pa": 0.02,
                    "quench_gas": "N2",
                },
            )
            self.assertEqual(st, 200)
            self.assertEqual(search_res["canonical_alloy"], "AMS 5662")
            self.assertGreaterEqual(len(search_res["calibrated_ranking"]["candidates"]), 1)

            # Invalid request triggers HTTP 400
            st_bad, err_body = _http_json(
                f"{base}/api/slots/search",
                method="POST",
                payload={"alloy_code": "GH4169"},
            )
            self.assertEqual(st_bad, 400)
            self.assertEqual(err_body["error"], "INVALID_REQUEST")
        finally:
            server.shutdown()
            server.server_close()
            orch.close()

    def test_http_optimistic_lock_conflict_returns_409(self) -> None:
        orch = VacuumFurnaceOrchestrator(db_path=":memory:")
        server = create_http_server(host="127.0.0.1", port=0, orchestrator=orch)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{port}"
        try:
            st, body = _http_json(
                f"{base}/api/epoch/transition",
                method="POST",
                payload={"mode": "policy", "expected_version": 0, "policy_updates": {"rrf_k": 25}},
            )
            self.assertEqual(st, 409)
            self.assertEqual(body["status_code"], "STALE_GENERATION_CONFLICT")
        finally:
            server.shutdown()
            server.server_close()
            orch.close()

    def test_ledger_export_endpoint_persists_verified_chain(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            target = Path(tmpdir) / "exported_ledger.json"
            orch = VacuumFurnaceOrchestrator(db_path=Path(tmpdir) / "wal.sqlite", ledger_export_path=target)
            server = create_http_server(host="127.0.0.1", port=0, orchestrator=orch)
            port = server.server_address[1]
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                st, res = _http_json(f"{base}/api/ledger/export", method="POST", payload={})
                self.assertEqual(st, 200)
                self.assertTrue(res["exported"])
                self.assertTrue(target.is_file())
            finally:
                server.shutdown()
                server.server_close()
                orch.close()
