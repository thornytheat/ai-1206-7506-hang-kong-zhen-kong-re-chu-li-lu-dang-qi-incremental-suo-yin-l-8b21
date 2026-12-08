"""End-to-end orchestration pipeline integrating all eight vacuum furnace subsystems."""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any

from .charge_fit_calibrator import (
    BatchScoreRequest,
    CandidateFeatureRow,
    ChargeFitCalibratorService,
)
from .delivery_admission_gate import (
    ORDER_PRIORITY_NORMAL,
    ORDER_PRIORITY_URGENT,
    AdmissionGateService,
    AdmissionQuery,
    build_delivery_window,
)
from .furnace_delta_stream import FurnaceDeltaStreamService
from .furnace_gen_vault import FurnaceGenVaultService
from .furnace_search_eval import FurnaceSearchEvalService
from .gen_wal_store import FurnaceWalStore
from .leakrate_revoker import LeakRateIncident, LeakRateRevokerService
from .quench_slot_search import QuenchSearchQuery, QuenchSlotSearchService
from .tempzone_bitmap_idx import TempZoneBitmapIndexService
from .vac_publish_ledger import VacPublishLedgerService


def _default_config_dir() -> Path:
    return Path(__file__).resolve().parents[2] / "configs"


def _default_sample_dir() -> Path:
    return Path(__file__).resolve().parents[2] / "sample_data"


class VacuumFurnaceOrchestrator:
    """Coordinates ingestion, indexing, revocation, retrieval, calibration, WAL vault, and evaluation."""

    def __init__(
        self,
        config_dir: str | Path | None = None,
        db_path: str | Path = ":memory:",
        ledger_export_path: str | Path | None = None,
        auto_seed: bool = True,
    ) -> None:
        self.config_dir = Path(config_dir) if config_dir else _default_config_dir()
        self.policy = self._load_policy(self.config_dir / "furnace_policy.json")
        self.ledger_export_path = (
            Path(ledger_export_path)
            if ledger_export_path
            else Path(tempfile.gettempdir()) / "vacuum_furnace_ledger.json"
        )

        self.wal_store = FurnaceWalStore(db_path)
        self.delta_stream = FurnaceDeltaStreamService(
            alloy_groups=self.policy.get("alloy_equivalence_groups", ()),
            process_groups=self.policy.get("process_equivalence_groups", ()),
        )
        self.bitmap_index = TempZoneBitmapIndexService(initial_config_hash="init")
        self.revoker = LeakRateRevokerService(
            max_leak_rate_pa_per_h=float(self.policy.get("max_leak_rate_pa_per_h", 0.67))
        )
        self.search_service = QuenchSlotSearchService(
            bitmap_index=self.bitmap_index,
            revoker=self.revoker,
            rrf_k=int(self.policy.get("rrf_k", 60)),
            hotzone_weight=float(self.policy.get("hotzone_weight", 0.62)),
            sparse_weight=float(self.policy.get("sparse_weight", 0.38)),
            ips_decay_gamma=float(self.policy.get("ips_decay_gamma", 0.35)),
            ips_min_propensity=float(self.policy.get("ips_min_propensity", 0.15)),
        )
        self.admission_gate = AdmissionGateService(
            bitmap_index=self.bitmap_index,
            revoker=self.revoker,
            search_service=self.search_service,
            min_safety_margin=float(self.policy.get("admission_min_safety_margin", 0.35)),
            urgent_risk_relax_threshold=float(
                self.policy.get("admission_urgent_risk_relax_threshold", 0.45)
            ),
        )
        self.calibrator = ChargeFitCalibratorService(
            feature_weights=self.policy.get("feature_weights"),
            temperature=float(self.policy.get("calibrator_temperature", 1.25)),
            welford_eps=float(self.policy.get("welford_eps", 1e-8)),
        )
        self.ledger = VacPublishLedgerService(initial_config_hash="init")
        self.gen_vault = FurnaceGenVaultService(
            wal_store=self.wal_store,
            bitmap_index=self.bitmap_index,
            search_service=self.search_service,
            ledger_service=self.ledger,
            revoker_service=self.revoker,
            admission_gate=self.admission_gate,
            policy_params={
                "policy_version": self.policy.get("policy_version", "2026.12-vac-v1"),
                "max_leak_rate_pa_per_h": self.policy.get("max_leak_rate_pa_per_h", 0.67),
                "rrf_k": self.policy.get("rrf_k", 60),
                "hotzone_weight": self.policy.get("hotzone_weight", 0.62),
                "sparse_weight": self.policy.get("sparse_weight", 0.38),
            },
        )
        self.evaluator = FurnaceSearchEvalService(k=5)

        if auto_seed:
            seed_file = self.config_dir / "quench_lots_seed.json"
            if seed_file.is_file():
                seed_records = json.loads(seed_file.read_text(encoding="utf-8"))
                self.ingest_deltas(seed_records, label="SEED-INIT")

    @staticmethod
    def _load_policy(policy_path: Path) -> dict[str, Any]:
        if policy_path.is_file():
            return json.loads(policy_path.read_text(encoding="utf-8"))
        return {
            "policy_version": "2026.12-vac-fallback",
            "max_leak_rate_pa_per_h": 0.67,
            "rrf_k": 60,
            "hotzone_weight": 0.62,
            "sparse_weight": 0.38,
            "ips_decay_gamma": 0.35,
            "ips_min_propensity": 0.15,
            "welford_eps": 1e-8,
            "calibrator_temperature": 1.25,
            "admission_min_safety_margin": 0.35,
            "admission_urgent_risk_relax_threshold": 0.45,
        }

    def ingest_deltas(
        self,
        records: list[dict[str, Any]],
        expected_version: int | None = None,
        label: str | None = None,
    ) -> dict[str, Any]:
        outcome = self.delta_stream.ingest_batch(records)
        if outcome.accepted:
            self.bitmap_index.append_segment(outcome.accepted)
            auto_revoked = self.revoker.revoke_slot_leak_violations(outcome.accepted)
            if auto_revoked:
                self.bitmap_index.apply_revocations(auto_revoked)
            self.bitmap_index.compact_segments()
        cur = self.gen_vault.current_state()
        ver = cur.version_seq if expected_version is None else int(expected_version)
        active_ids = [s.slot_id for s in self.revoker.filter_active_slots(self.delta_stream.current_slots())]
        revoked_ids = list(self.revoker.revoked_slot_ids())
        transition = self.gen_vault.advance_generation(
            expected_version=ver,
            active_slots=active_ids,
            revoked_slots=revoked_ids,
            event_type="DELTA_INGEST_COMMIT",
            gen_label=label,
            metadata={
                "accepted_count": len(outcome.accepted),
                "rejected_count": len(outcome.rejected),
                "duplicate_skipped": outcome.duplicate_skipped,
            },
        )
        return {
            "accepted_count": len(outcome.accepted),
            "rejected": [
                {"slot_id": r.slot_id, "delta_seq": r.delta_seq, "reason_code": r.reason_code, "detail": r.detail}
                for r in outcome.rejected
            ],
            "duplicate_skipped": outcome.duplicate_skipped,
            "generation": transition.to_dict(),
        }

    def revoke_leak_incident(
        self,
        incident_payload: dict[str, Any],
        expected_version: int | None = None,
    ) -> dict[str, Any]:
        incident = LeakRateIncident(
            incident_id=str(incident_payload.get("incident_id", "")).strip() or "INC-UNNAMED",
            furnace_id=str(incident_payload.get("furnace_id", "")).strip(),
            measured_leak_pa_per_h=float(incident_payload["measured_leak_pa_per_h"]),
            window_start_utc=str(incident_payload["window_start_utc"]),
            window_end_utc=str(incident_payload["window_end_utc"]),
            reason=str(incident_payload.get("reason", "pressure_rise_exceeded")),
        )
        all_slots = self.delta_stream.current_slots()
        rev_outcome = self.revoker.apply_incident(incident, all_slots)
        if rev_outcome.revoked_slot_ids:
            self.bitmap_index.apply_revocations(rev_outcome.revoked_slot_ids)
        cur = self.gen_vault.current_state()
        ver = cur.version_seq if expected_version is None else int(expected_version)
        active_ids = [s.slot_id for s in self.revoker.filter_active_slots(all_slots)]
        revoked_ids = list(self.revoker.revoked_slot_ids())
        transition = self.gen_vault.advance_generation(
            expected_version=ver,
            active_slots=active_ids,
            revoked_slots=revoked_ids,
            event_type="LEAKRATE_REVOCATION",
            metadata={"incident_id": incident.incident_id, "revoked": list(rev_outcome.revoked_slot_ids)},
        )
        return {
            "revocation": rev_outcome.to_dict(),
            "generation": transition.to_dict(),
        }

    def search_slots(
        self,
        alloy_code: str,
        target_temp_c: float,
        required_vacuum_pa: float,
        quench_gas: str,
        process_route: str = "",
        fixture_type: str = "",
        top_k: int = 5,
    ) -> dict[str, Any]:
        canon_alloy = self.delta_stream.fold_alloy_alias(alloy_code)
        canon_proc = self.delta_stream.fold_process_alias(process_route) if process_route else ""
        gas_norm = quench_gas.strip().upper()
        if gas_norm == "AR":
            gas_norm = "Ar"
        elif gas_norm == "HE":
            gas_norm = "He"

        cur = self.gen_vault.current_state()
        query = QuenchSearchQuery(
            target_temp_c=float(target_temp_c),
            required_vacuum_pa=float(required_vacuum_pa),
            quench_gas=gas_norm,
            canonical_alloy=canon_alloy,
            canonical_process=canon_proc,
            fixture_type=fixture_type.strip().upper(),
            top_k=max(1, int(top_k)),
        )
        search_resp = self.search_service.search(query, config_hash=cur.config_hash)
        rows = tuple(
            CandidateFeatureRow(
                slot_id=cand.slot_id,
                thermal_match=cand.thermal_match_feat,
                vacuum_margin=cand.vacuum_margin_feat,
                fixture_utilization=cand.fixture_util_feat,
                leak_safety_margin=cand.leak_safety_feat,
                rrf_prior=cand.rrf_score,
                is_pad=False,
            )
            for cand in search_resp.candidates
        )
        cal_res = self.calibrator.score_single_request(
            BatchScoreRequest(request_id="req-live", rows=rows)
        )
        return {
            "canonical_alloy": canon_alloy,
            "canonical_process": canon_proc,
            "config_hash": cur.config_hash,
            "gen_label": cur.gen_label,
            "version_seq": cur.version_seq,
            "search_cache_hit": search_resp.cache_hit,
            "revoked_filtered_count": search_resp.revoked_filtered_count,
            "rrf_candidates": [c.to_dict() for c in search_resp.candidates],
            "calibrated_ranking": cal_res.to_dict(),
        }

    def admit_delivery(
        self,
        alloy_code: str,
        target_temp_c: float,
        required_vacuum_pa: float,
        quench_gas: str,
        window_start_utc: str,
        window_end_utc: str,
        order_priority: str = ORDER_PRIORITY_NORMAL,
        process_route: str = "",
        fixture_type: str = "",
        top_k: int = 5,
        idempotency_key: str = "",
    ) -> dict[str, Any]:
        """Retrieval entry that returns generation-bound admission receipts per delivery window."""
        canon_alloy = self.delta_stream.fold_alloy_alias(alloy_code)
        canon_proc = self.delta_stream.fold_process_alias(process_route) if process_route else ""
        gas_norm = quench_gas.strip().upper()
        if gas_norm == "AR":
            gas_norm = "Ar"
        elif gas_norm == "HE":
            gas_norm = "He"
        priority = str(order_priority).strip().upper()
        if priority not in (ORDER_PRIORITY_NORMAL, ORDER_PRIORITY_URGENT):
            raise ValueError("order_priority must be 'NORMAL' or 'URGENT'")

        window = build_delivery_window(window_start_utc, window_end_utc)
        cur = self.gen_vault.current_state()
        query = AdmissionQuery(
            target_temp_c=float(target_temp_c),
            required_vacuum_pa=float(required_vacuum_pa),
            quench_gas=gas_norm,
            canonical_alloy=canon_alloy,
            canonical_process=canon_proc,
            fixture_type=fixture_type.strip().upper(),
            top_k=max(1, int(top_k)),
            delivery_window=window,
            order_priority=priority,
            client_idempotency_key=idempotency_key,
        )
        receipt = self.admission_gate.admit(
            query=query,
            config_hash=cur.config_hash,
            version_seq=cur.version_seq,
        )

        # Only genuinely new admissions extend the audit hash chain; replays
        # and stale-generation conflicts must not append ledger entries.
        if not receipt.replayed and receipt.status_code != "STALE_GENERATION_CONFLICT":
            self.ledger.record_event(
                event_type="DELIVERY_ADMISSION_RECEIPT",
                gen_label=cur.gen_label,
                config_hash=cur.config_hash,
                payload={
                    "receipt_id": receipt.receipt_id,
                    "idempotency_key": receipt.idempotency_key,
                    "status_code": receipt.status_code,
                    "order_priority": receipt.order_priority,
                    "strict_count": len(receipt.strict_candidates),
                    "relaxed_count": len(receipt.relaxed_candidates),
                    "reject_reason_code": receipt.decision.reject_reason_code,
                },
            )

        return {
            "canonical_alloy": canon_alloy,
            "canonical_process": canon_proc,
            "gen_label": cur.gen_label,
            "receipt": receipt.to_dict(),
        }

    def rollback(self, target_version: int, expected_version: int | None = None) -> dict[str, Any]:
        cur = self.gen_vault.current_state()
        ver = cur.version_seq if expected_version is None else int(expected_version)
        res = self.gen_vault.rollback_to_version(expected_version=ver, target_version=target_version)
        return res.to_dict()

    def update_policy(self, updates: dict[str, Any], expected_version: int | None = None) -> dict[str, Any]:
        cur = self.gen_vault.current_state()
        ver = cur.version_seq if expected_version is None else int(expected_version)
        res = self.gen_vault.update_policy_and_advance(expected_version=ver, policy_updates=updates)
        return res.to_dict()

    def export_ledger(self, target_path: str | Path | None = None) -> dict[str, Any]:
        path = Path(target_path) if target_path else self.ledger_export_path
        res = self.ledger.export_json_atomic(path)
        return {
            "exported": res.exported,
            "status_code": res.status_code,
            "target_path": res.target_path,
            "entry_count": res.entry_count,
            "tail_hash": res.tail_hash,
            "error_detail": res.error_detail,
        }

    def evaluate_queries(self, cases: list[dict[str, Any]], k: int = 5) -> dict[str, Any]:
        return self.evaluator.evaluate_batch(cases, k=k).to_dict()

    def run_demo_scenario(self) -> dict[str, Any]:
        sample_dir = _default_sample_dir()
        deltas = json.loads((sample_dir / "charge_deltas_mixed.json").read_text(encoding="utf-8"))
        incidents = json.loads((sample_dir / "leakrate_incidents.json").read_text(encoding="utf-8"))
        eval_cases = json.loads((sample_dir / "eval_queries_dirty.json").read_text(encoding="utf-8"))

        ingest_report = self.ingest_deltas(deltas)
        before_revoke_ver = ingest_report["generation"]["version_seq"]
        revoke_report = self.revoke_leak_incident(incidents[0])
        search_after_revoke = self.search_slots("Inconel 718", 985.0, 0.02, "N2", "VacQuench-HP", top_k=5)
        rollback_report = self.rollback(target_version=before_revoke_ver)
        search_after_rollback = self.search_slots("GH4169", 985.0, 0.02, "N2", "高压气淬", top_k=5)
        eval_report = self.evaluate_queries(eval_cases, k=5)
        chain_verify = self.ledger.verify_chain()

        return {
            "scenario": "demo",
            "ingest_report": ingest_report,
            "revoke_report": revoke_report,
            "search_after_revoke": search_after_revoke,
            "rollback_report": rollback_report,
            "search_after_rollback": search_after_rollback,
            "eval_report": eval_report,
            "ledger_chain": {
                "valid": chain_verify.valid,
                "checked_entries": chain_verify.checked_entries,
                "tail_hash": chain_verify.tail_hash,
            },
        }

    def run_degraded_scenario(self) -> dict[str, Any]:
        with tempfile.TemporaryDirectory() as tmpdir:
            blocker = Path(tmpdir) / "blocker_file"
            blocker.write_text("occupied-regular-file", encoding="utf-8")
            blocked_db = blocker / "nested_wal.sqlite"
            blocked_export = blocker / "nested_ledger.json"
            degraded_orch = VacuumFurnaceOrchestrator(
                config_dir=self.config_dir,
                db_path=blocked_db,
                ledger_export_path=blocked_export,
                auto_seed=True,
            )
            try:
                sample_dir = _default_sample_dir()
                dirty_deltas = json.loads((sample_dir / "charge_deltas_mixed.json").read_text(encoding="utf-8"))
                dirty_eval = json.loads((sample_dir / "eval_queries_dirty.json").read_text(encoding="utf-8"))
                ingest_res = degraded_orch.ingest_deltas(dirty_deltas)
                export_res = degraded_orch.export_ledger(blocked_export)
                eval_res = degraded_orch.evaluate_queries(dirty_eval, k=3)
                state = degraded_orch.gen_vault.current_state()
                return {
                    "scenario": "degraded",
                    "wal_degraded": state.wal_degraded,
                    "wal_degrade_code": state.wal_degrade_code,
                    "export_fallback": export_res,
                    "dirty_ingest_rejected": ingest_res["rejected"],
                    "duplicate_skipped": ingest_res["duplicate_skipped"],
                    "eval_buckets": eval_res["bucket_counts"],
                }
            finally:
                degraded_orch.close()

    def close(self) -> None:
        self.wal_store.close()
