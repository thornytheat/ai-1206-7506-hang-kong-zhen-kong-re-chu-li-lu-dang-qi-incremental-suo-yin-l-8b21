"""Structured JSON CLI for vacuum_furnace_index."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Sequence

from .pipeline import VacuumFurnaceOrchestrator


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="vacuum_furnace_index",
        description="Aerospace vacuum furnace schedule incremental index and leak-rate rollback CLI",
    )
    parser.add_argument(
        "--config-dir",
        default=os.environ.get("VFI_CONFIG_DIR", ""),
        help="Path to furnace policy and seed config directory",
    )
    parser.add_argument(
        "--db-path",
        default=os.environ.get("VFI_WAL_DB", ":memory:"),
        help="SQLite WAL file path (or :memory:)",
    )
    parser.add_argument(
        "--export-path",
        default=os.environ.get("VFI_LEDGER_EXPORT", ""),
        help="Target path for atomic ledger JSON export",
    )

    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run full incremental index, leak-rate revocation, and rollback demo")
    sub.add_parser("degraded", help="Run dirty-input and blocked-path fallback degradation scenario")

    search_p = sub.add_parser("search", help="Search and calibrate candidate vacuum furnace slots")
    search_p.add_argument("--alloy", required=True, help="Alloy code or alias (e.g. 'Inconel 718', 'GH4169')")
    search_p.add_argument("--temp-c", type=float, required=True, help="Target hot-zone temperature in Celsius")
    search_p.add_argument("--vacuum-pa", type=float, required=True, help="Required ultimate vacuum in Pascals")
    search_p.add_argument("--gas", required=True, help="Quench gas (N2, Ar, He)")
    search_p.add_argument("--process", default="", help="Optional heat-treatment process route")
    search_p.add_argument("--fixture", default="", help="Optional fixture type")
    search_p.add_argument("--top-k", type=int, default=5, help="Maximum candidates to return")

    admit_p = sub.add_parser("admit", help="Admit charge candidates against a delivery window")
    admit_p.add_argument("--alloy", required=True, help="Alloy code or alias (e.g. 'Inconel 718', 'GH4169')")
    admit_p.add_argument("--temp-c", type=float, required=True, help="Target hot-zone temperature in Celsius")
    admit_p.add_argument("--vacuum-pa", type=float, required=True, help="Required ultimate vacuum in Pascals")
    admit_p.add_argument("--gas", required=True, help="Quench gas (N2, Ar, He)")
    admit_p.add_argument("--window-start", required=True, help="Delivery window start UTC (ISO-8601)")
    admit_p.add_argument("--window-end", required=True, help="Delivery window end UTC (ISO-8601)")
    admit_p.add_argument(
        "--priority",
        choices=["NORMAL", "URGENT"],
        default="NORMAL",
        help="Order priority controlling strict-empty relaxation",
    )
    admit_p.add_argument("--process", default="", help="Optional heat-treatment process route")
    admit_p.add_argument("--fixture", default="", help="Optional fixture type")
    admit_p.add_argument("--top-k", type=int, default=5, help="Maximum candidates per tier")
    admit_p.add_argument("--idempotency-key", default="", help="Client-supplied receipt idempotency key")

    epoch_p = sub.add_parser("epoch", help="Inspect or transition furnace schedule generation")
    epoch_p.add_argument("--action", choices=["status", "advance", "rollback", "history"], default="status")
    epoch_p.add_argument("--expected-version", type=int, default=None)
    epoch_p.add_argument("--target-version", type=int, default=None)
    epoch_p.add_argument("--rrf-k", type=int, default=None)
    epoch_p.add_argument("--max-leak-rate", type=float, default=None)

    eval_p = sub.add_parser("eval", help="Run offline retrieval evaluation metrics")
    eval_p.add_argument("--input", default="", help="Path to JSON list of evaluation queries")
    eval_p.add_argument("--k", type=int, default=5, help="Cutoff k for NDCG@k and Recall@k")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    config_dir = args.config_dir or None
    export_path = args.export_path or None

    orch = VacuumFurnaceOrchestrator(
        config_dir=config_dir,
        db_path=args.db_path,
        ledger_export_path=export_path,
    )
    try:
        if args.command == "demo":
            result = orch.run_demo_scenario()
        elif args.command == "degraded":
            result = orch.run_degraded_scenario()
        elif args.command == "search":
            result = orch.search_slots(
                alloy_code=args.alloy,
                target_temp_c=args.temp_c,
                required_vacuum_pa=args.vacuum_pa,
                quench_gas=args.gas,
                process_route=args.process,
                fixture_type=args.fixture,
                top_k=args.top_k,
            )
        elif args.command == "admit":
            result = orch.admit_delivery(
                alloy_code=args.alloy,
                target_temp_c=args.temp_c,
                required_vacuum_pa=args.vacuum_pa,
                quench_gas=args.gas,
                window_start_utc=args.window_start,
                window_end_utc=args.window_end,
                order_priority=args.priority,
                process_route=args.process,
                fixture_type=args.fixture,
                top_k=args.top_k,
                idempotency_key=args.idempotency_key,
            )
        elif args.command == "epoch":
            if args.action == "status":
                result = orch.gen_vault.current_state().to_dict()
            elif args.action == "history":
                result = {"history": orch.wal_store.list_history(limit=20)}
            elif args.action == "advance":
                updates: dict[str, object] = {}
                if args.rrf_k is not None:
                    updates["rrf_k"] = args.rrf_k
                if args.max_leak_rate is not None:
                    updates["max_leak_rate_pa_per_h"] = args.max_leak_rate
                result = orch.update_policy(updates=updates, expected_version=args.expected_version)
            else:
                if args.target_version is None:
                    parser.error("--target-version is required for --action rollback")
                result = orch.rollback(
                    target_version=args.target_version,
                    expected_version=args.expected_version,
                )
        elif args.command == "eval":
            eval_path = (
                Path(args.input)
                if args.input
                else Path(__file__).resolve().parents[2] / "sample_data" / "eval_queries_dirty.json"
            )
            cases = json.loads(eval_path.read_text(encoding="utf-8"))
            result = orch.evaluate_queries(cases, k=args.k)
        else:
            parser.error(f"unknown command: {args.command}")
            return 2

        print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        return 0
    finally:
        orch.close()


if __name__ == "__main__":
    sys.exit(main())
