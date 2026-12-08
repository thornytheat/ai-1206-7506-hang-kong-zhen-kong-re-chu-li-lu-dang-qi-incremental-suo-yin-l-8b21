"""Service logic for incremental charge-lot delta ingestion and canonicalization."""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any, Iterable

from .contracts import (
    ALLOWED_QUENCH_GASES,
    MAX_HOT_ZONE_TEMP_C,
    MAX_VACUUM_PA,
    MIN_HOT_ZONE_TEMP_C,
    MIN_VACUUM_PA,
    AlloyProcessEquivalenceRegistry,
    ChargeSlotDelta,
    DeltaIngestOutcome,
    RejectedDeltaRecord,
)


def parse_utc_timestamp(raw: str) -> tuple[str, float]:
    """Normalize ISO-8601 timestamp string to canonical UTC string and epoch seconds."""
    text = str(raw).strip()
    if not text:
        raise ValueError("empty timestamp")
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    utc_dt = dt.astimezone(timezone.utc)
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ"), utc_dt.timestamp()


def _normalize_quench_gas(raw: Any) -> str:
    token = str(raw).strip().upper()
    mapping = {"N2": "N2", "NITROGEN": "N2", "AR": "Ar", "ARGON": "Ar", "HE": "He", "HELIUM": "He"}
    return mapping.get(token, "")


def _parse_finite_float(value: Any) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(parsed):
        return None
    return parsed


class FurnaceDeltaStreamService:
    """Validates, canonicalizes, and deduplicates vacuum furnace charge-lot deltas."""

    def __init__(
        self,
        alloy_groups: Iterable[Iterable[str]] = (),
        process_groups: Iterable[Iterable[str]] = (),
    ) -> None:
        self._alloy_registry = AlloyProcessEquivalenceRegistry()
        self._process_registry = AlloyProcessEquivalenceRegistry()
        self.register_equivalence_groups(alloy_groups=alloy_groups, process_groups=process_groups)
        self._seen_fingerprints: dict[tuple[str, int], str] = {}
        self._accepted_by_slot: dict[str, ChargeSlotDelta] = {}

    def register_equivalence_groups(
        self,
        alloy_groups: Iterable[Iterable[str]] = (),
        process_groups: Iterable[Iterable[str]] = (),
    ) -> None:
        # Sort groups and members before registration so initial group ordering is irrelevant
        sorted_alloys = sorted(
            (tuple(sorted(str(m).strip() for m in grp if str(m).strip())) for grp in alloy_groups),
            key=lambda g: g[0] if g else "",
        )
        for grp in sorted_alloys:
            if grp:
                self._alloy_registry.merge_group(grp)

        sorted_procs = sorted(
            (tuple(sorted(str(m).strip() for m in grp if str(m).strip())) for grp in process_groups),
            key=lambda g: g[0] if g else "",
        )
        for grp in sorted_procs:
            if grp:
                self._process_registry.merge_group(grp)

    def fold_alloy_alias(self, raw_alloy: str) -> str:
        return self._alloy_registry.canonical_of(raw_alloy)

    def fold_process_alias(self, raw_process: str) -> str:
        return self._process_registry.canonical_of(raw_process)

    def _validate_single_record(self, raw: dict[str, Any]) -> tuple[ChargeSlotDelta | None, RejectedDeltaRecord | None]:
        slot_id = str(raw.get("slot_id", "")).strip()
        if not slot_id:
            return None, RejectedDeltaRecord("", -1, "MISSING_SLOT_ID", "slot_id must be non-empty", dict(raw))

        furnace_id = str(raw.get("furnace_id", "")).strip().upper()
        if not furnace_id:
            return None, RejectedDeltaRecord(slot_id, -1, "MISSING_FURNACE_ID", "furnace_id must be non-empty", dict(raw))

        raw_seq = raw.get("delta_seq")
        if isinstance(raw_seq, bool) or not isinstance(raw_seq, int) or raw_seq < 1:
            return None, RejectedDeltaRecord(slot_id, -1, "INVALID_DELTA_SEQ", f"invalid delta_seq={raw_seq}", dict(raw))

        temp_c = _parse_finite_float(raw.get("hot_zone_temp_c"))
        if temp_c is None or temp_c < MIN_HOT_ZONE_TEMP_C or temp_c > MAX_HOT_ZONE_TEMP_C:
            return None, RejectedDeltaRecord(
                slot_id, raw_seq, "OUT_OF_BAND_TEMP_C", f"hot_zone_temp_c={raw.get('hot_zone_temp_c')} out of [200, 2200]", dict(raw)
            )

        vac_pa = _parse_finite_float(raw.get("ultimate_vacuum_pa"))
        if vac_pa is None or vac_pa < MIN_VACUUM_PA or vac_pa > MAX_VACUUM_PA:
            return None, RejectedDeltaRecord(
                slot_id, raw_seq, "MALFORMED_VACUUM_PA", f"ultimate_vacuum_pa={raw.get('ultimate_vacuum_pa')} invalid", dict(raw)
            )

        quench_gas = _normalize_quench_gas(raw.get("quench_gas", ""))
        if quench_gas not in ALLOWED_QUENCH_GASES:
            return None, RejectedDeltaRecord(
                slot_id, raw_seq, "UNSUPPORTED_QUENCH_GAS", f"quench_gas={raw.get('quench_gas')} not in N2/Ar/He", dict(raw)
            )

        leak_rate = _parse_finite_float(raw.get("leak_rate_pa_per_h", 0.0))
        if leak_rate is None or leak_rate < 0.0:
            return None, RejectedDeltaRecord(
                slot_id, raw_seq, "MALFORMED_LEAK_RATE", f"leak_rate_pa_per_h={raw.get('leak_rate_pa_per_h')} invalid", dict(raw)
            )

        try:
            start_utc, start_epoch = parse_utc_timestamp(str(raw.get("start_utc", "")))
            end_utc, end_epoch = parse_utc_timestamp(str(raw.get("end_utc", "")))
        except ValueError as exc:
            return None, RejectedDeltaRecord(slot_id, raw_seq, "INVALID_TIME_WINDOW", str(exc), dict(raw))

        if start_epoch >= end_epoch:
            return None, RejectedDeltaRecord(
                slot_id, raw_seq, "INVALID_TIME_WINDOW", f"start_utc {start_utc} >= end_utc {end_utc}", dict(raw)
            )

        raw_alloy = str(raw.get("alloy_code", "")).strip()
        raw_process = str(raw.get("process_route", "")).strip()
        if not raw_alloy or not raw_process:
            return None, RejectedDeltaRecord(
                slot_id, raw_seq, "MISSING_ALLOY_OR_PROCESS", "alloy_code and process_route are required", dict(raw)
            )

        canon_alloy = self._alloy_registry.canonical_of(raw_alloy)
        canon_proc = self._process_registry.canonical_of(raw_process)
        fixture_type = str(raw.get("fixture_type", "GENERAL_TRAY")).strip().upper() or "GENERAL_TRAY"
        exposure_pos = max(1, int(raw.get("exposure_pos", 1)))
        fill_ratio = _parse_finite_float(raw.get("fixture_fill_ratio", 0.75))
        if fill_ratio is None or not (0.0 < fill_ratio <= 1.0):
            fill_ratio = 0.75

        delta = ChargeSlotDelta(
            slot_id=slot_id,
            furnace_id=furnace_id,
            delta_seq=raw_seq,
            canonical_alloy=canon_alloy,
            canonical_process=canon_proc,
            raw_alloy=raw_alloy,
            raw_process=raw_process,
            hot_zone_temp_c=temp_c,
            ultimate_vacuum_pa=vac_pa,
            quench_gas=quench_gas,
            fixture_type=fixture_type,
            start_utc=start_utc,
            end_utc=end_utc,
            start_epoch_s=start_epoch,
            end_epoch_s=end_epoch,
            leak_rate_pa_per_h=leak_rate,
            exposure_pos=exposure_pos,
            fixture_fill_ratio=fill_ratio,
        )
        return delta, None

    def ingest_batch(self, records: Iterable[dict[str, Any]]) -> DeltaIngestOutcome:
        # Sort incoming records by (slot_id, delta_seq) before state mutation for order invariance
        materialized = [dict(item) for item in records]
        materialized.sort(
            key=lambda r: (
                str(r.get("slot_id", "")),
                int(r["delta_seq"]) if isinstance(r.get("delta_seq"), int) and not isinstance(r.get("delta_seq"), bool) else -1,
            )
        )
        accepted_list: list[ChargeSlotDelta] = []
        rejected_list: list[RejectedDeltaRecord] = []
        duplicate_skipped = 0

        for raw in materialized:
            delta, err = self._validate_single_record(raw)
            if err is not None:
                rejected_list.append(err)
                continue
            assert delta is not None
            key = (delta.slot_id, delta.delta_seq)
            fp = delta.payload_fingerprint()
            existing_fp = self._seen_fingerprints.get(key)
            if existing_fp is not None:
                if existing_fp == fp:
                    duplicate_skipped += 1
                else:
                    rejected_list.append(
                        RejectedDeltaRecord(
                            delta.slot_id,
                            delta.delta_seq,
                            "CONFLICTING_SEQ_PAYLOAD",
                            "same (slot_id, delta_seq) with differing canonical payload",
                            raw,
                        )
                    )
                continue
            self._seen_fingerprints[key] = fp
            prior = self._accepted_by_slot.get(delta.slot_id)
            if prior is None or delta.delta_seq >= prior.delta_seq:
                self._accepted_by_slot[delta.slot_id] = delta
            accepted_list.append(delta)

        return DeltaIngestOutcome(
            accepted=tuple(sorted(accepted_list, key=lambda d: (d.delta_seq, d.slot_id))),
            rejected=tuple(rejected_list),
            duplicate_skipped=duplicate_skipped,
            canonical_alloy_classes=self._alloy_registry.export_mapping(),
            canonical_process_classes=self._process_registry.export_mapping(),
        )

    def current_slots(self) -> list[ChargeSlotDelta]:
        return [self._accepted_by_slot[k] for k in sorted(self._accepted_by_slot)]
