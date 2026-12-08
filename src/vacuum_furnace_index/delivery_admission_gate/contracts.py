"""Contracts for delivery-window based charge admission gate.

The admission gate sits in front of the RRF retrieval entry. It classifies
candidate slots into strict / relaxed tiers against a delivery window and the
tightened process envelope, adjudicates urgent vs. normal zero-recall cases,
and emits idempotent, generation-bound admission receipts.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any

# Order priority tiers
ORDER_PRIORITY_URGENT = "URGENT"
ORDER_PRIORITY_NORMAL = "NORMAL"
ALLOWED_ORDER_PRIORITIES = frozenset({ORDER_PRIORITY_URGENT, ORDER_PRIORITY_NORMAL})

# Admission tier labels on individual candidates
TIER_STRICT = "STRICT"
TIER_RELAXED = "RELAXED"

# Receipt-level decision status codes
STATUS_STRICT_ADMITTED = "STRICT_ADMITTED"
STATUS_RELAXED_ADMITTED = "RELAXED_ADMITTED"
STATUS_NO_SAFE_RELAXATION = "NO_SAFE_RELAXATION"
STATUS_STRICT_EMPTY_REJECTED = "STRICT_EMPTY_REJECTED"
STATUS_NO_CANDIDATE_AVAILABLE = "NO_CANDIDATE_AVAILABLE"
STATUS_STALE_GENERATION_CONFLICT = "STALE_GENERATION_CONFLICT"

# Reject reason codes recorded on receipts when no candidate is admitted
REASON_EMPTY_ACTIVE_POOL = "EMPTY_ACTIVE_POOL"
REASON_WINDOW_NOT_COVERED = "DELIVERY_WINDOW_NOT_COVERED"
REASON_NORMAL_ORDER_NO_RELAX = "NORMAL_ORDER_RELAXATION_FORBIDDEN"
REASON_SAFETY_MARGIN_INSUFFICIENT = "PROCESS_SAFETY_MARGIN_INSUFFICIENT"
REASON_ALL_RELAXED_LEAK_REVOKED = "RELAXED_POOL_WITHIN_LEAK_REVOCATION_RANGE"


@dataclass(frozen=True)
class DeliveryWindow:
    """Half-open UTC delivery window [window_start, window_end)."""

    window_start_utc: str
    window_end_utc: str
    start_epoch_s: float
    end_epoch_s: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "window_start_utc": self.window_start_utc,
            "window_end_utc": self.window_end_utc,
            "start_epoch_s": self.start_epoch_s,
            "end_epoch_s": self.end_epoch_s,
        }


@dataclass(frozen=True)
class AdmissionQuery:
    """Retrieval entry request carrying delivery window and order priority."""

    target_temp_c: float
    required_vacuum_pa: float
    quench_gas: str
    canonical_alloy: str
    delivery_window: DeliveryWindow
    order_priority: str = ORDER_PRIORITY_NORMAL
    canonical_process: str = ""
    fixture_type: str = ""
    top_k: int = 10
    client_idempotency_key: str = ""

    def canonical_payload(self) -> dict[str, Any]:
        return {
            "target_temp_c": round(float(self.target_temp_c), 4),
            "required_vacuum_pa": round(float(self.required_vacuum_pa), 8),
            "quench_gas": self.quench_gas,
            "canonical_alloy": self.canonical_alloy,
            "canonical_process": self.canonical_process,
            "fixture_type": self.fixture_type,
            "top_k": int(self.top_k),
            "order_priority": self.order_priority,
            "window_start_epoch_s": round(self.delivery_window.start_epoch_s, 3),
            "window_end_epoch_s": round(self.delivery_window.end_epoch_s, 3),
        }

    def query_signature(self) -> str:
        """Stable signature of the logical query, independent of generation version."""
        payload = self.canonical_payload()
        return hashlib.sha256(
            json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()[:16]

    def idempotency_key(self, config_hash: str) -> str:
        """Receipt idempotency key scoped to a generation config_hash.

        A client-supplied key wins; otherwise the key is derived from the query
        signature and the active generation hash, so the same logical query
        re-executed after a revocation/rollback forms a distinct key while
        identical repeats hit the same receipt.
        """
        if self.client_idempotency_key.strip():
            return self.client_idempotency_key.strip()
        material = {"query_sig": self.query_signature(), "config_hash": config_hash}
        return "ADM-" + hashlib.sha256(
            json.dumps(material, sort_keys=True).encode("utf-8")
        ).hexdigest()[:20]


@dataclass(frozen=True)
class AdmissionCandidate:
    """A candidate slot annotated with its admission tier and gate evidence."""

    slot_id: str
    furnace_id: str
    admission_tier: str
    band_distance: int
    window_covered: bool
    leak_rate_pa_per_h: float
    leak_within_safe_limit: bool
    safety_margin: float
    rrf_score: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
            "furnace_id": self.furnace_id,
            "admission_tier": self.admission_tier,
            "band_distance": self.band_distance,
            "window_covered": self.window_covered,
            "leak_rate_pa_per_h": round(self.leak_rate_pa_per_h, 6),
            "leak_within_safe_limit": self.leak_within_safe_limit,
            "safety_margin": round(self.safety_margin, 6),
            "rrf_score": round(self.rrf_score, 8),
        }


@dataclass(frozen=True)
class AdmissionDecision:
    """Risk / safety adjudication outcome for a zero-strict-recall situation."""

    delivery_risk_score: float
    delivery_risk_level: str
    process_safety_margin: float
    relaxed_allowed: bool
    reject_reason_code: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "delivery_risk_score": round(self.delivery_risk_score, 6),
            "delivery_risk_level": self.delivery_risk_level,
            "process_safety_margin": round(self.process_safety_margin, 6),
            "relaxed_allowed": self.relaxed_allowed,
            "reject_reason_code": self.reject_reason_code,
        }


@dataclass(frozen=True)
class AdmissionReceipt:
    """Generation-bound, idempotent admission receipt delivered to the caller."""

    receipt_id: str
    idempotency_key: str
    query_signature: str
    status_code: str
    order_priority: str
    config_hash: str
    version_seq: int
    delivery_window: DeliveryWindow
    decision: AdmissionDecision
    strict_candidates: tuple[AdmissionCandidate, ...] = field(default_factory=tuple)
    relaxed_candidates: tuple[AdmissionCandidate, ...] = field(default_factory=tuple)
    strict_pool_size: int = 0
    relaxed_pool_size: int = 0
    revoked_filtered_count: int = 0
    replayed: bool = False
    recorded_utc: str = ""

    @property
    def admitted_candidates(self) -> tuple[AdmissionCandidate, ...]:
        return tuple(self.strict_candidates) + tuple(self.relaxed_candidates)

    def to_dict(self) -> dict[str, Any]:
        return {
            "receipt_id": self.receipt_id,
            "idempotency_key": self.idempotency_key,
            "query_signature": self.query_signature,
            "status_code": self.status_code,
            "order_priority": self.order_priority,
            "config_hash": self.config_hash,
            "version_seq": self.version_seq,
            "delivery_window": self.delivery_window.to_dict(),
            "decision": self.decision.to_dict(),
            "strict_candidates": [c.to_dict() for c in self.strict_candidates],
            "relaxed_candidates": [c.to_dict() for c in self.relaxed_candidates],
            "admitted_candidates": [c.to_dict() for c in self.admitted_candidates],
            "strict_pool_size": self.strict_pool_size,
            "relaxed_pool_size": self.relaxed_pool_size,
            "revoked_filtered_count": self.revoked_filtered_count,
            "replayed": self.replayed,
            "recorded_utc": self.recorded_utc,
        }
