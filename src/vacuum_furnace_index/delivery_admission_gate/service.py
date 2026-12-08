"""Delivery-window admission gate service.

Tightened process-envelope retrieval entry:

* Strict candidates must stay inside the same hot-zone band AND their charge
  window must be fully covered by the requested delivery half-open window.
  Cross-band or non-covered slots never enter the strict tier.
* When the strict tier is empty, urgent orders may relax to an *adjacent*
  temperature band, but only if the process safety margin clears the
  configured floor. Normal orders never relax; the rejection boundary is
  adjudicated deterministically from delivery-risk and safety-margin scores.
* Any relaxed candidate whose leak rate lies inside the revocation range
  (tombstoned or baseline above threshold) is filtered and cannot appear on
  a receipt.
* Receipts are bound to a generation config_hash and recorded in an
  idempotency registry so concurrent replays and stale-generation reads
  never produce or reuse a second receipt.
"""

from __future__ import annotations

import threading
from datetime import datetime, timezone

from ..furnace_delta_stream import parse_utc_timestamp
from ..furnace_delta_stream.contracts import ChargeSlotDelta
from ..leakrate_revoker import LeakRateRevokerService
from ..quench_slot_search import QuenchSearchQuery, QuenchSlotSearchService
from ..tempzone_bitmap_idx import HOT_ZONE_BANDS, TempZoneBitmapIndexService, classify_hot_zone_band
from .contracts import (
    ALLOWED_ORDER_PRIORITIES,
    ORDER_PRIORITY_URGENT,
    REASON_ALL_RELAXED_LEAK_REVOKED,
    REASON_EMPTY_ACTIVE_POOL,
    REASON_NORMAL_ORDER_NO_RELAX,
    REASON_SAFETY_MARGIN_INSUFFICIENT,
    REASON_WINDOW_NOT_COVERED,
    STATUS_NO_CANDIDATE_AVAILABLE,
    STATUS_NO_SAFE_RELAXATION,
    STATUS_RELAXED_ADMITTED,
    STATUS_STALE_GENERATION_CONFLICT,
    STATUS_STRICT_ADMITTED,
    STATUS_STRICT_EMPTY_REJECTED,
    TIER_RELAXED,
    TIER_STRICT,
    AdmissionCandidate,
    AdmissionDecision,
    AdmissionQuery,
    AdmissionReceipt,
    DeliveryWindow,
)

# Ordered hot-zone bands so adjacency reduces to index distance.
BAND_ORDER: tuple[str, ...] = tuple(name for name, _low, _high in HOT_ZONE_BANDS)
BAND_INDEX: dict[str, int] = {name: idx for idx, name in enumerate(BAND_ORDER)}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_delivery_window(window_start_utc: str, window_end_utc: str) -> DeliveryWindow:
    """Parse and validate a half-open UTC delivery window."""
    start_iso, start_s = parse_utc_timestamp(window_start_utc)
    end_iso, end_s = parse_utc_timestamp(window_end_utc)
    if not (start_s < end_s):
        raise ValueError("delivery window must be a non-empty half-open interval [start, end)")
    return DeliveryWindow(
        window_start_utc=start_iso,
        window_end_utc=end_iso,
        start_epoch_s=start_s,
        end_epoch_s=end_s,
    )


def slot_fully_inside_window(slot: ChargeSlotDelta, window: DeliveryWindow) -> bool:
    """Strict coverage: the whole charge cycle [start, end) sits inside the delivery window."""
    return slot.start_epoch_s >= window.start_epoch_s and slot.end_epoch_s <= window.end_epoch_s


def band_distance(target_band: str, slot_band: str) -> int:
    return abs(BAND_INDEX[slot_band] - BAND_INDEX[target_band])


def is_adjacent_band(target_band: str, slot_band: str) -> bool:
    return band_distance(target_band, slot_band) == 1


class AdmissionGateService:
    """Adjudicates strict/relaxed admission and emits idempotent receipts."""

    def __init__(
        self,
        bitmap_index: TempZoneBitmapIndexService,
        revoker: LeakRateRevokerService,
        search_service: QuenchSlotSearchService,
        min_safety_margin: float = 0.35,
        urgent_risk_relax_threshold: float = 0.45,
        high_risk_level: str = "HIGH",
    ) -> None:
        if not (0.0 < float(min_safety_margin) <= 1.0):
            raise ValueError("min_safety_margin must be within (0.0, 1.0]")
        if not (0.0 <= float(urgent_risk_relax_threshold) <= 1.0):
            raise ValueError("urgent_risk_relax_threshold must be within [0.0, 1.0]")
        self._lock = threading.RLock()
        self._bitmap_index = bitmap_index
        self._revoker = revoker
        self._search_service = search_service
        self.min_safety_margin = float(min_safety_margin)
        self.urgent_risk_relax_threshold = float(urgent_risk_relax_threshold)
        self.high_risk_level = high_risk_level
        self._receipt_seq = 0
        self._receipt_by_key: dict[str, AdmissionReceipt] = {}

    # ------------------------------------------------------------------
    # Idempotency registry
    # ------------------------------------------------------------------
    def invalidate_registry(self) -> int:
        """Drop all receipts; used on generation rollback / cutover."""
        with self._lock:
            dropped = len(self._receipt_by_key)
            self._receipt_by_key.clear()
            return dropped

    def receipt_count(self) -> int:
        with self._lock:
            return len(self._receipt_by_key)

    def get_receipt(self, idempotency_key: str) -> AdmissionReceipt | None:
        with self._lock:
            return self._receipt_by_key.get(idempotency_key)

    # ------------------------------------------------------------------
    # Scoring helpers (deterministic, pure given inputs)
    # ------------------------------------------------------------------
    @staticmethod
    def _delivery_risk_score(window: DeliveryWindow, now_epoch_s: float) -> float:
        """0.0 (ample slack) -> 1.0 (window already missed).

        Linear in the fraction of the delivery horizon already consumed.
        Negative slack (deadline passed) saturates at 1.0.
        """
        horizon = max(1e-9, window.end_epoch_s - window.start_epoch_s)
        remaining = window.end_epoch_s - now_epoch_s
        consumed = 1.0 - (remaining / horizon)
        return max(0.0, min(1.0, consumed))

    @staticmethod
    def _risk_level(risk_score: float) -> str:
        if risk_score < 0.25:
            return "LOW"
        if risk_score < 0.5:
            return "MEDIUM"
        if risk_score < 0.75:
            return "HIGH"
        return "CRITICAL"

    def _candidate_safety_margin(self, slot: ChargeSlotDelta) -> float:
        """Process safety margin in [0, 1]: leak headroom over the revocation limit."""
        limit = max(1e-9, self._revoker.max_leak_rate_pa_per_h)
        margin = 1.0 - (slot.leak_rate_pa_per_h / limit)
        return max(0.0, min(1.0, margin))

    def _leak_within_safe_limit(self, slot: ChargeSlotDelta) -> bool:
        return slot.leak_rate_pa_per_h <= self._revoker.max_leak_rate_pa_per_h

    def _adjudicate(
        self,
        query: AdmissionQuery,
        window: DeliveryWindow,
        now_epoch_s: float,
        best_relaxed_margin: float,
        has_adjacent_pool: bool,
        has_safe_relaxed_pool: bool,
    ) -> AdmissionDecision:
        risk_score = self._delivery_risk_score(window, now_epoch_s)
        risk_level = self._risk_level(risk_score)
        if query.order_priority not in ALLOWED_ORDER_PRIORITIES:
            raise ValueError(f"unsupported order_priority: {query.order_priority}")

        if query.order_priority == ORDER_PRIORITY_URGENT:
            # Urgent orders relax only when delivery risk is material AND the
            # best adjacent-band candidate clears the process safety floor.
            risk_ok = risk_score >= self.urgent_risk_relax_threshold or risk_level in (
                "HIGH",
                "CRITICAL",
            )
            safety_ok = has_safe_relaxed_pool and best_relaxed_margin >= self.min_safety_margin
            relaxed_allowed = bool(risk_ok and safety_ok)
            if relaxed_allowed:
                reason = ""
            elif not has_adjacent_pool:
                reason = REASON_WINDOW_NOT_COVERED
            elif not has_safe_relaxed_pool:
                reason = REASON_ALL_RELAXED_LEAK_REVOKED
            elif not safety_ok:
                reason = REASON_SAFETY_MARGIN_INSUFFICIENT
            else:
                reason = REASON_WINDOW_NOT_COVERED
        else:
            # Normal orders never cross the tightened envelope; the boundary
            # is decided by the same two objective signals.
            relaxed_allowed = False
            reason = REASON_NORMAL_ORDER_NO_RELAX

        return AdmissionDecision(
            delivery_risk_score=risk_score,
            delivery_risk_level=risk_level,
            process_safety_margin=best_relaxed_margin,
            relaxed_allowed=relaxed_allowed,
            reject_reason_code=reason,
        )

    # ------------------------------------------------------------------
    # Candidate tiering
    # ------------------------------------------------------------------
    def _build_candidate(
        self,
        slot: ChargeSlotDelta,
        tier: str,
        target_band: str,
        window: DeliveryWindow,
        rrf_by_id: dict[str, float],
    ) -> AdmissionCandidate:
        slot_band = classify_hot_zone_band(slot.hot_zone_temp_c)
        return AdmissionCandidate(
            slot_id=slot.slot_id,
            furnace_id=slot.furnace_id,
            admission_tier=tier,
            band_distance=band_distance(target_band, slot_band),
            window_covered=slot_fully_inside_window(slot, window),
            leak_rate_pa_per_h=slot.leak_rate_pa_per_h,
            leak_within_safe_limit=self._leak_within_safe_limit(slot),
            safety_margin=self._candidate_safety_margin(slot),
            rrf_score=rrf_by_id.get(slot.slot_id, 0.0),
        )

    def _rrf_lookup(self, query: AdmissionQuery, pool: list[ChargeSlotDelta], config_hash: str) -> dict[str, float]:
        """Reuse the existing RRF+IPS search to attach a deterministic fusion score."""
        search_query = QuenchSearchQuery(
            target_temp_c=query.target_temp_c,
            required_vacuum_pa=query.required_vacuum_pa,
            quench_gas=query.quench_gas,
            canonical_alloy=query.canonical_alloy,
            canonical_process=query.canonical_process,
            fixture_type=query.fixture_type,
            top_k=max(query.top_k, len(pool)),
        )
        response = self._search_service.search(search_query, config_hash=config_hash)
        return {c.slot_id: c.rrf_score for c in response.candidates}

    # ------------------------------------------------------------------
    # Main entry
    # ------------------------------------------------------------------
    def admit(
        self,
        query: AdmissionQuery,
        config_hash: str,
        version_seq: int,
        now_epoch_s: float | None = None,
    ) -> AdmissionReceipt:
        window = query.delivery_window
        now_s = float(now_epoch_s) if now_epoch_s is not None else _now_epoch_seconds()
        idem_key = query.idempotency_key(config_hash)

        with self._lock:
            # Idempotent replay: the same key (same query + same generation)
            # returns the original receipt and never creates a second one.
            existing = self._receipt_by_key.get(idem_key)
            if existing is not None:
                return self._mark_replayed(existing)

            active_hash = self._bitmap_index.config_hash
            if active_hash != config_hash:
                # A late revocation, policy cutover, or rollback advanced the
                # generation while this request was in flight. The stale
                # candidate set must not be admitted, and no receipt is filed.
                return self._conflict_receipt(query, window, config_hash, version_seq, idem_key, now_s)

            all_active = self._bitmap_index.active_slot_records()
            unrevoked = self._revoker.filter_active_slots(all_active)
            # Tombstoned slots are usually already masked out of bitmap segments,
            # so the active-minus-unrevoked delta counts only tombstones that have
            # not yet been synced into the segments; full tombstone set covers the
            # rest. Union both sources without double-counting any slot.
            tombstoned = set(self._revoker.revoked_slot_ids())
            masked_in_segments = {s.slot_id for s in all_active if s.slot_id in tombstoned}
            revoked_filtered = len(tombstoned) + (
                len(all_active) - len(unrevoked) - len(masked_in_segments)
            )

            if not unrevoked:
                return self._file(
                    self._empty_receipt(
                        query, window, config_hash, version_seq, idem_key, now_s,
                        revoked_filtered, REASON_EMPTY_ACTIVE_POOL,
                    )
                )

            target_band = classify_hot_zone_band(query.target_temp_c)
            strict_slots: list[ChargeSlotDelta] = []
            adjacent_slots: list[ChargeSlotDelta] = []
            for slot in unrevoked:
                slot_band = classify_hot_zone_band(slot.hot_zone_temp_c)
                if slot_band == target_band and slot_fully_inside_window(slot, window):
                    strict_slots.append(slot)
                elif is_adjacent_band(target_band, slot_band):
                    # Cross-band or uncovered slots can never be strict; park them
                    # in the relaxed pool. Leak-range filtering is enforced during
                    # adjudication and again before receipt assembly.
                    adjacent_slots.append(slot)

            safe_adjacent = [s for s in adjacent_slots if self._leak_within_safe_limit(s)]
            rrf_by_id = self._rrf_lookup(query, unrevoked, config_hash)
            strict_slots.sort(key=lambda s: (-rrf_by_id.get(s.slot_id, 0.0), s.slot_id))
            safe_adjacent.sort(key=lambda s: (-rrf_by_id.get(s.slot_id, 0.0), s.slot_id))

            strict_candidates = tuple(
                self._build_candidate(s, TIER_STRICT, target_band, window, rrf_by_id)
                for s in strict_slots[: max(1, query.top_k)]
            )

            if strict_candidates:
                decision = AdmissionDecision(
                    delivery_risk_score=self._delivery_risk_score(window, now_s),
                    delivery_risk_level=self._risk_level(self._delivery_risk_score(window, now_s)),
                    process_safety_margin=1.0,
                    relaxed_allowed=False,
                    reject_reason_code="",
                )
                receipt = self._assemble_receipt(
                    query=query,
                    window=window,
                    config_hash=config_hash,
                    version_seq=version_seq,
                    idem_key=idem_key,
                    now_s=now_s,
                    status_code=STATUS_STRICT_ADMITTED,
                    decision=decision,
                    strict_candidates=strict_candidates,
                    relaxed_candidates=(),
                    strict_pool_size=len(strict_slots),
                    relaxed_pool_size=len(adjacent_slots),
                    revoked_filtered=revoked_filtered,
                )
                return self._file(receipt)

            # Strict tier empty: adjudicate the relaxation boundary.
            best_margin = max(
                (self._candidate_safety_margin(s) for s in safe_adjacent),
                default=0.0,
            )
            decision = self._adjudicate(
                query,
                window,
                now_s,
                best_margin,
                has_adjacent_pool=bool(adjacent_slots),
                has_safe_relaxed_pool=bool(safe_adjacent),
            )

            if decision.relaxed_allowed:
                # Only safe-limit adjacent slots can ever appear on the receipt;
                # anything inside the leak revocation range is excluded here.
                relaxed_candidates = tuple(
                    self._build_candidate(s, TIER_RELAXED, target_band, window, rrf_by_id)
                    for s in safe_adjacent[: max(1, query.top_k)]
                )
                relaxed_candidates = tuple(c for c in relaxed_candidates if c.leak_within_safe_limit)
                receipt = self._assemble_receipt(
                    query=query,
                    window=window,
                    config_hash=config_hash,
                    version_seq=version_seq,
                    idem_key=idem_key,
                    now_s=now_s,
                    status_code=STATUS_RELAXED_ADMITTED,
                    decision=decision,
                    strict_candidates=(),
                    relaxed_candidates=relaxed_candidates,
                    strict_pool_size=0,
                    relaxed_pool_size=len(safe_adjacent),
                    revoked_filtered=revoked_filtered,
                )
                return self._file(receipt)

            status = (
                STATUS_NO_SAFE_RELAXATION
                if query.order_priority == ORDER_PRIORITY_URGENT
                else STATUS_STRICT_EMPTY_REJECTED
            )
            receipt = self._assemble_receipt(
                query=query,
                window=window,
                config_hash=config_hash,
                version_seq=version_seq,
                idem_key=idem_key,
                now_s=now_s,
                status_code=status,
                decision=decision,
                strict_candidates=(),
                relaxed_candidates=(),
                strict_pool_size=0,
                relaxed_pool_size=len(safe_adjacent),
                revoked_filtered=revoked_filtered,
            )
            return self._file(receipt)

    # ------------------------------------------------------------------
    # Receipt assembly / registry bookkeeping
    # ------------------------------------------------------------------
    def _next_receipt_id(self) -> str:
        self._receipt_seq += 1
        return f"ADM-RCPT-{self._receipt_seq:06d}"

    def _assemble_receipt(
        self,
        query: AdmissionQuery,
        window: DeliveryWindow,
        config_hash: str,
        version_seq: int,
        idem_key: str,
        now_s: float,
        status_code: str,
        decision: AdmissionDecision,
        strict_candidates: tuple[AdmissionCandidate, ...],
        relaxed_candidates: tuple[AdmissionCandidate, ...],
        strict_pool_size: int,
        relaxed_pool_size: int,
        revoked_filtered: int,
    ) -> AdmissionReceipt:
        return AdmissionReceipt(
            receipt_id=self._next_receipt_id(),
            idempotency_key=idem_key,
            query_signature=query.query_signature(),
            status_code=status_code,
            order_priority=query.order_priority,
            config_hash=config_hash,
            version_seq=version_seq,
            delivery_window=window,
            decision=decision,
            strict_candidates=strict_candidates,
            relaxed_candidates=relaxed_candidates,
            strict_pool_size=strict_pool_size,
            relaxed_pool_size=relaxed_pool_size,
            revoked_filtered_count=revoked_filtered,
            replayed=False,
            recorded_utc=_utc_now_iso(),
        )

    def _empty_receipt(
        self,
        query: AdmissionQuery,
        window: DeliveryWindow,
        config_hash: str,
        version_seq: int,
        idem_key: str,
        now_s: float,
        revoked_filtered: int,
        reason: str,
    ) -> AdmissionReceipt:
        decision = AdmissionDecision(
            delivery_risk_score=self._delivery_risk_score(window, now_s),
            delivery_risk_level=self._risk_level(self._delivery_risk_score(window, now_s)),
            process_safety_margin=0.0,
            relaxed_allowed=False,
            reject_reason_code=reason,
        )
        return self._assemble_receipt(
            query=query,
            window=window,
            config_hash=config_hash,
            version_seq=version_seq,
            idem_key=idem_key,
            now_s=now_s,
            status_code=STATUS_NO_CANDIDATE_AVAILABLE,
            decision=decision,
            strict_candidates=(),
            relaxed_candidates=(),
            strict_pool_size=0,
            relaxed_pool_size=0,
            revoked_filtered=revoked_filtered,
        )

    def _conflict_receipt(
        self,
        query: AdmissionQuery,
        window: DeliveryWindow,
        config_hash: str,
        version_seq: int,
        idem_key: str,
        now_s: float,
    ) -> AdmissionReceipt:
        # Conflict receipts are deliberately NOT stored: a retried request on
        # the new generation must be adjudicated fresh and get its own receipt.
        decision = AdmissionDecision(
            delivery_risk_score=self._delivery_risk_score(window, now_s),
            delivery_risk_level=self._risk_level(self._delivery_risk_score(window, now_s)),
            process_safety_margin=0.0,
            relaxed_allowed=False,
            reject_reason_code=STATUS_STALE_GENERATION_CONFLICT,
        )
        return AdmissionReceipt(
            receipt_id="ADM-CONFLICT",
            idempotency_key=idem_key,
            query_signature=query.query_signature(),
            status_code=STATUS_STALE_GENERATION_CONFLICT,
            order_priority=query.order_priority,
            config_hash=config_hash,
            version_seq=version_seq,
            delivery_window=window,
            decision=decision,
            recorded_utc=_utc_now_iso(),
        )

    def _file(self, receipt: AdmissionReceipt) -> AdmissionReceipt:
        self._receipt_by_key[receipt.idempotency_key] = receipt
        return receipt

    @staticmethod
    def _mark_replayed(receipt: AdmissionReceipt) -> AdmissionReceipt:
        # Return an annotated shallow copy; the stored canonical receipt stays
        # immutable and remains the single source of truth.
        return AdmissionReceipt(
            receipt_id=receipt.receipt_id,
            idempotency_key=receipt.idempotency_key,
            query_signature=receipt.query_signature,
            status_code=receipt.status_code,
            order_priority=receipt.order_priority,
            config_hash=receipt.config_hash,
            version_seq=receipt.version_seq,
            delivery_window=receipt.delivery_window,
            decision=receipt.decision,
            strict_candidates=receipt.strict_candidates,
            relaxed_candidates=receipt.relaxed_candidates,
            strict_pool_size=receipt.strict_pool_size,
            relaxed_pool_size=receipt.relaxed_pool_size,
            revoked_filtered_count=receipt.revoked_filtered_count,
            replayed=True,
            recorded_utc=receipt.recorded_utc,
        )


def _now_epoch_seconds() -> float:
    return datetime.now(timezone.utc).timestamp()
