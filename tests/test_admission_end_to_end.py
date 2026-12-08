"""End-to-end tests for the delivery admission HTTP entry and generation-bound receipts."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from vacuum_furnace_index import VacuumFurnaceOrchestrator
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


class TestAdmissionEndToEnd(unittest.TestCase):
    def _server(self, orch):
        server = create_http_server(host="127.0.0.1", port=0, orchestrator=orch)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        return server, f"http://127.0.0.1:{port}"

    def test_http_admit_strict_then_idempotent_replay(self) -> None:
        orch = VacuumFurnaceOrchestrator(db_path=":memory:")
        server, base = self._server(orch)
        payload = {
            "alloy_code": "GH4169",
            "target_temp_c": 985.0,
            "required_vacuum_pa": 0.02,
            "quench_gas": "N2",
            "delivery_window_start_utc": "2026-12-06T00:00:00Z",
            "delivery_window_end_utc": "2026-12-07T00:00:00Z",
            "order_priority": "NORMAL",
            "idempotency_key": "e2e-key-1",
        }
        try:
            st, r1 = _http_json(f"{base}/api/slots/admit", method="POST", payload=payload)
            self.assertEqual(st, 200)
            self.assertEqual(r1["receipt"]["status_code"], "STRICT_ADMITTED")
            self.assertFalse(r1["receipt"]["replayed"])
            self.assertGreaterEqual(len(r1["receipt"]["strict_candidates"]), 1)
            self.assertTrue(all(
                c["admission_tier"] == "STRICT" for c in r1["receipt"]["strict_candidates"]
            ))

            # Re-executing the identical query must not produce a second receipt
            st, r2 = _http_json(f"{base}/api/slots/admit", method="POST", payload=payload)
            self.assertEqual(st, 200)
            self.assertEqual(r2["receipt"]["receipt_id"], r1["receipt"]["receipt_id"])
            self.assertTrue(r2["receipt"]["replayed"])
            self.assertEqual(orch.admission_gate.receipt_count(), 1)

            admission_events = [
                e for e in orch.ledger.entries() if e.event_type == "DELIVERY_ADMISSION_RECEIPT"
            ]
            self.assertEqual(len(admission_events), 1)
            self.assertTrue(orch.ledger.verify_chain().valid)
        finally:
            server.shutdown()
            server.server_close()
            orch.close()

    def test_http_admit_missing_field_returns_400(self) -> None:
        orch = VacuumFurnaceOrchestrator(db_path=":memory:")
        server, base = self._server(orch)
        try:
            st, body = _http_json(
                f"{base}/api/slots/admit",
                method="POST",
                payload={"alloy_code": "GH4169", "target_temp_c": 985.0},
            )
            self.assertEqual(st, 400)
            self.assertEqual(body["error"], "INVALID_REQUEST")

            st, bad_priority = _http_json(
                f"{base}/api/slots/admit",
                method="POST",
                payload={
                    "alloy_code": "GH4169",
                    "target_temp_c": 985.0,
                    "required_vacuum_pa": 0.02,
                    "quench_gas": "N2",
                    "delivery_window_start_utc": "2026-12-06T00:00:00Z",
                    "delivery_window_end_utc": "2026-12-07T00:00:00Z",
                    "order_priority": "FLASH",
                },
            )
            self.assertEqual(st, 400)
            self.assertEqual(bad_priority["error"], "INVALID_REQUEST")
        finally:
            server.shutdown()
            server.server_close()
            orch.close()

    def test_urgent_relaxation_via_http_and_rollback_clears_receipts(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            orch = VacuumFurnaceOrchestrator(
                db_path=Path(tmpdir) / "wal.sqlite",
                ledger_export_path=Path(tmpdir) / "ledger.json",
            )
            server, base = self._server(orch)
            payload = {
                "alloy_code": "GH3030",
                "target_temp_c": 1120.0,
                "required_vacuum_pa": 0.01,
                "quench_gas": "He",
                "delivery_window_start_utc": "2026-12-06T00:00:00Z",
                "delivery_window_end_utc": "2026-12-06T12:00:00Z",
                "order_priority": "URGENT",
            }
            try:
                st, relaxed = _http_json(f"{base}/api/slots/admit", method="POST", payload=payload)
                self.assertEqual(st, 200)
                self.assertEqual(relaxed["receipt"]["status_code"], "RELAXED_ADMITTED")
                self.assertTrue(
                    all(c["admission_tier"] == "RELAXED" for c in relaxed["receipt"]["relaxed_candidates"])
                )
                self.assertTrue(
                    all(c["band_distance"] == 1 for c in relaxed["receipt"]["relaxed_candidates"])
                )
                self.assertEqual(orch.admission_gate.receipt_count(), 1)

                # A policy cutover must invalidate admission receipts so stale
                # candidates/receipts cannot be reused on the new generation.
                cur = orch.gen_vault.current_state()
                st2, transition = _http_json(
                    f"{base}/api/epoch/transition",
                    method="POST",
                    payload={
                        "mode": "policy",
                        "expected_version": cur.version_seq,
                        "policy_updates": {"rrf_k": 25},
                    },
                )
                self.assertEqual(st2, 200)
                self.assertTrue(transition["accepted"])
                self.assertIn("delivery_admission_gate", transition["invalidated_caches"])
                self.assertEqual(orch.admission_gate.receipt_count(), 0)

                # Re-admission on the new generation files a fresh receipt
                st3, again = _http_json(f"{base}/api/slots/admit", method="POST", payload=payload)
                self.assertEqual(st3, 200)
                self.assertFalse(again["receipt"]["replayed"])
                self.assertEqual(orch.admission_gate.receipt_count(), 1)
            finally:
                server.shutdown()
                server.server_close()
                orch.close()

    def test_cli_admit_subcommand_returns_valid_json(self) -> None:
        import io
        from contextlib import redirect_stdout

        from vacuum_furnace_index.cli import main as cli_main

        buf = io.StringIO()
        argv = [
            "admit",
            "--alloy", "GH4169",
            "--temp-c", "985",
            "--vacuum-pa", "0.02",
            "--gas", "N2",
            "--window-start", "2026-12-06T00:00:00Z",
            "--window-end", "2026-12-07T00:00:00Z",
            "--priority", "NORMAL",
        ]
        with redirect_stdout(buf):
            rc = cli_main(argv)
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertIn("receipt", parsed)
        self.assertEqual(parsed["receipt"]["status_code"], "STRICT_ADMITTED")


if __name__ == "__main__":
    unittest.main()
