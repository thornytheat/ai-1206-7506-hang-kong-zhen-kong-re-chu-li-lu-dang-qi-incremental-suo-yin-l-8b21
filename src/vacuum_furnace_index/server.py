"""Pure-stdlib ThreadingHTTPServer JSON API for vacuum_furnace_index."""

from __future__ import annotations

import argparse
import json
import os
import sys
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from .pipeline import VacuumFurnaceOrchestrator

ROUTE_MANIFEST = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness probe with WAL and ledger status"},
    {"method": "GET", "path": "/routes", "summary": "List available HTTP JSON endpoints"},
    {"method": "GET", "path": "/api/epoch/status", "summary": "Current generation version, config_hash, and slots"},
    {"method": "GET", "path": "/api/ledger", "summary": "Hash-chained publish/rollback ledger entries"},
    {"method": "POST", "path": "/api/deltas/ingest", "summary": "Ingest incremental charge-lot deltas"},
    {"method": "POST", "path": "/api/leakrate/revoke", "summary": "Revoke overlapping slots on pressure-rise violation"},
    {"method": "POST", "path": "/api/slots/search", "summary": "Multi-signal RRF search + batch-invariant calibration"},
    {"method": "POST", "path": "/api/slots/admit", "summary": "Delivery-window strict/relaxed admission with idempotent receipts"},
    {"method": "POST", "path": "/api/epoch/transition", "summary": "Advance policy or rollback to target generation"},
    {"method": "POST", "path": "/api/ledger/export", "summary": "Atomic fsync+replace JSON export of audit ledger"},
    {"method": "POST", "path": "/api/eval/run", "summary": "Offline MRR/NDCG@k/Recall@k evaluation"},
)


class FurnaceHttpHandler(BaseHTTPRequestHandler):
    """HTTP JSON request dispatcher backed by a shared VacuumFurnaceOrchestrator."""

    orchestrator: VacuumFurnaceOrchestrator

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, status_code: int, body: dict[str, Any]) -> None:
        raw = json.dumps(body, ensure_ascii=False, sort_keys=True).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_json_body(self) -> dict[str, Any]:
        length_header = self.headers.get("Content-Length", "")
        if not length_header:
            raise ValueError("Content-Length header is required")
        try:
            length = int(length_header)
        except ValueError as exc:
            raise ValueError("invalid Content-Length") from exc
        if length <= 0 or length > 2_000_000:
            raise ValueError("request body size out of bounds")
        raw = self.rfile.read(length)
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"malformed JSON payload: {exc}") from exc
        if not isinstance(parsed, dict):
            raise ValueError("JSON request body must be an object")
        return parsed

    def do_GET(self) -> None:
        path = self.path.split("?", 1)[0]
        if path == "/healthz":
            state = self.orchestrator.gen_vault.current_state()
            verify = self.orchestrator.ledger.verify_chain()
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "version_seq": state.version_seq,
                    "gen_label": state.gen_label,
                    "config_hash": state.config_hash,
                    "wal_degraded": state.wal_degraded,
                    "ledger_valid": verify.valid,
                },
            )
            return
        if path == "/routes":
            self._send_json(HTTPStatus.OK, {"routes": list(ROUTE_MANIFEST)})
            return
        if path == "/api/epoch/status":
            state = self.orchestrator.gen_vault.current_state()
            self._send_json(
                HTTPStatus.OK,
                {
                    "state": state.to_dict(),
                    "history": self.orchestrator.wal_store.list_history(limit=10),
                },
            )
            return
        if path == "/api/ledger":
            summary = self.orchestrator.ledger.get_summary()
            verify = self.orchestrator.ledger.verify_chain()
            self._send_json(
                HTTPStatus.OK,
                {
                    "valid": verify.valid,
                    "entry_count": summary.entry_count,
                    "tail_hash": summary.tail_hash,
                    "event_counts": summary.event_counts,
                    "entries": [e.to_dict() for e in self.orchestrator.ledger.entries()],
                },
            )
            return
        self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})

    def do_POST(self) -> None:
        path = self.path.split("?", 1)[0]
        try:
            body = self._read_json_body()
            if path == "/api/deltas/ingest":
                records = body.get("records")
                if not isinstance(records, list):
                    raise ValueError("records must be a JSON array")
                expected_ver = body.get("expected_version")
                res = self.orchestrator.ingest_deltas(records=records, expected_version=expected_ver)
                status = HTTPStatus.CONFLICT if not res["generation"]["accepted"] else HTTPStatus.OK
                self._send_json(status, res)
                return

            if path == "/api/leakrate/revoke":
                for req_key in ("furnace_id", "measured_leak_pa_per_h", "window_start_utc", "window_end_utc"):
                    if req_key not in body:
                        raise ValueError(f"missing required field: {req_key}")
                expected_ver = body.get("expected_version")
                res = self.orchestrator.revoke_leak_incident(body, expected_version=expected_ver)
                status = HTTPStatus.CONFLICT if not res["generation"]["accepted"] else HTTPStatus.OK
                self._send_json(status, res)
                return

            if path == "/api/slots/search":
                for req_key in ("alloy_code", "target_temp_c", "required_vacuum_pa", "quench_gas"):
                    if req_key not in body:
                        raise ValueError(f"missing required field: {req_key}")
                res = self.orchestrator.search_slots(
                    alloy_code=str(body["alloy_code"]),
                    target_temp_c=float(body["target_temp_c"]),
                    required_vacuum_pa=float(body["required_vacuum_pa"]),
                    quench_gas=str(body["quench_gas"]),
                    process_route=str(body.get("process_route", "")),
                    fixture_type=str(body.get("fixture_type", "")),
                    top_k=int(body.get("top_k", 5)),
                )
                self._send_json(HTTPStatus.OK, res)
                return

            if path == "/api/slots/admit":
                for req_key in (
                    "alloy_code",
                    "target_temp_c",
                    "required_vacuum_pa",
                    "quench_gas",
                    "delivery_window_start_utc",
                    "delivery_window_end_utc",
                ):
                    if req_key not in body:
                        raise ValueError(f"missing required field: {req_key}")
                res = self.orchestrator.admit_delivery(
                    alloy_code=str(body["alloy_code"]),
                    target_temp_c=float(body["target_temp_c"]),
                    required_vacuum_pa=float(body["required_vacuum_pa"]),
                    quench_gas=str(body["quench_gas"]),
                    window_start_utc=str(body["delivery_window_start_utc"]),
                    window_end_utc=str(body["delivery_window_end_utc"]),
                    order_priority=str(body.get("order_priority", "NORMAL")),
                    process_route=str(body.get("process_route", "")),
                    fixture_type=str(body.get("fixture_type", "")),
                    top_k=int(body.get("top_k", 5)),
                    idempotency_key=str(body.get("idempotency_key", "")),
                )
                status_code = (
                    HTTPStatus.CONFLICT
                    if res["receipt"]["status_code"] == "STALE_GENERATION_CONFLICT"
                    else HTTPStatus.OK
                )
                self._send_json(status_code, res)
                return

            if path == "/api/epoch/transition":
                mode = str(body.get("mode", "")).strip().lower()
                expected_ver = body.get("expected_version")
                if mode == "rollback":
                    if "target_version" not in body:
                        raise ValueError("target_version is required for rollback")
                    res = self.orchestrator.rollback(
                        target_version=int(body["target_version"]),
                        expected_version=expected_ver,
                    )
                elif mode == "policy":
                    updates = body.get("policy_updates")
                    if not isinstance(updates, dict) or not updates:
                        raise ValueError("policy_updates must be a non-empty object")
                    res = self.orchestrator.update_policy(updates=updates, expected_version=expected_ver)
                else:
                    raise ValueError("mode must be 'rollback' or 'policy'")
                status = HTTPStatus.CONFLICT if not res["accepted"] else HTTPStatus.OK
                self._send_json(status, res)
                return

            if path == "/api/ledger/export":
                target = body.get("target_path")
                res = self.orchestrator.export_ledger(target_path=target)
                self._send_json(HTTPStatus.OK, res)
                return

            if path == "/api/eval/run":
                cases = body.get("queries")
                if not isinstance(cases, list):
                    raise ValueError("queries must be a JSON array")
                k = int(body.get("k", 5))
                res = self.orchestrator.evaluate_queries(cases, k=k)
                self._send_json(HTTPStatus.OK, res)
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": "NOT_FOUND", "path": path})
        except (ValueError, TypeError, KeyError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "INVALID_REQUEST", "detail": str(exc)})


def create_http_server(
    host: str = "127.0.0.1",
    port: int = 8000,
    orchestrator: VacuumFurnaceOrchestrator | None = None,
) -> ThreadingHTTPServer:
    orch = orchestrator or VacuumFurnaceOrchestrator(
        config_dir=os.environ.get("VFI_CONFIG_DIR") or None,
        db_path=os.environ.get("VFI_WAL_DB") or ":memory:",
        ledger_export_path=os.environ.get("VFI_LEDGER_EXPORT") or None,
    )

    class BoundHandler(FurnaceHttpHandler):
        pass

    BoundHandler.orchestrator = orch
    server = ThreadingHTTPServer((host, port), BoundHandler)
    return server


def main() -> int:
    parser = argparse.ArgumentParser(description="Start vacuum_furnace_index HTTP server")
    parser.add_argument("--host", default=os.environ.get("VFI_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("VFI_PORT", "8000")))
    args = parser.parse_args()

    srv = create_http_server(host=args.host, port=args.port)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
