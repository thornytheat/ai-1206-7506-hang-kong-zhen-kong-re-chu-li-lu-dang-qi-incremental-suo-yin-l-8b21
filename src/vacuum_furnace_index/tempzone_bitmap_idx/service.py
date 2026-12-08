"""Segment-level bitmap inverted index with atomic compaction and config_hash cache."""

from __future__ import annotations

import threading
from typing import Iterable

from ..furnace_delta_stream.contracts import ChargeSlotDelta
from .contracts import (
    BitmapQueryResult,
    BitmapSegment,
    SegmentMergeReport,
    classify_hot_zone_band,
    classify_vacuum_tier,
)


class TempZoneBitmapIndexService:
    """Manages immutable bitmap index segments and config_hash-keyed query caching."""

    def __init__(self, initial_config_hash: str = "bootstrap") -> None:
        self._lock = threading.RLock()
        self._config_hash = initial_config_hash
        self._segments: list[BitmapSegment] = []
        self._segment_seq = 0
        self._revoked_ids: set[str] = set()
        self._query_cache: dict[tuple[str, str | None, str | None, str | None, str | None], tuple[str, ...]] = {}
        self.cache_hits = 0
        self.cache_misses = 0

    @property
    def config_hash(self) -> str:
        with self._lock:
            return self._config_hash

    def invalidate_cache(self, new_config_hash: str) -> int:
        with self._lock:
            dropped = len(self._query_cache)
            self._query_cache.clear()
            self._config_hash = new_config_hash
            return dropped

    def _build_segment(self, segment_id: str, slots: Iterable[ChargeSlotDelta], revoked: set[str]) -> BitmapSegment:
        ordered = sorted({slot.slot_id: slot for slot in slots}.values(), key=lambda s: s.slot_id)
        slot_ids = tuple(s.slot_id for s in ordered)
        slots_by_id = {s.slot_id: s for s in ordered}
        band_masks: dict[str, int] = {}
        vacuum_masks: dict[str, int] = {}
        gas_masks: dict[str, int] = {}
        alloy_masks: dict[str, int] = {}
        tombstone_mask = 0

        for pos, slot in enumerate(ordered):
            bit = 1 << pos
            band = classify_hot_zone_band(slot.hot_zone_temp_c)
            vac = classify_vacuum_tier(slot.ultimate_vacuum_pa)
            band_masks[band] = band_masks.get(band, 0) | bit
            vacuum_masks[vac] = vacuum_masks.get(vac, 0) | bit
            gas_masks[slot.quench_gas] = gas_masks.get(slot.quench_gas, 0) | bit
            alloy_masks[slot.canonical_alloy] = alloy_masks.get(slot.canonical_alloy, 0) | bit
            if slot.slot_id in revoked:
                tombstone_mask |= bit

        return BitmapSegment(
            segment_id=segment_id,
            slot_ids=slot_ids,
            slots_by_id=slots_by_id,
            band_masks=band_masks,
            vacuum_masks=vacuum_masks,
            gas_masks=gas_masks,
            alloy_masks=alloy_masks,
            tombstone_mask=tombstone_mask,
        )

    def append_segment(self, deltas: Iterable[ChargeSlotDelta], config_hash: str | None = None) -> BitmapSegment:
        materialized = list(deltas)
        with self._lock:
            if config_hash and config_hash != self._config_hash:
                self._config_hash = config_hash
                self._query_cache.clear()
            self._segment_seq += 1
            seg_id = f"SEG-{self._segment_seq:04d}"
            # Supersede older copies of updated slot_ids in prior segments via tombstone bit
            incoming_ids = {d.slot_id for d in materialized}
            if incoming_ids:
                for prev in self._segments:
                    for idx, sid in enumerate(prev.slot_ids):
                        if sid in incoming_ids:
                            prev.tombstone_mask |= 1 << idx
            seg = self._build_segment(seg_id, materialized, self._revoked_ids)
            self._segments.append(seg)
            self._query_cache.clear()
            return seg

    def apply_revocations(self, revoked_slot_ids: Iterable[str], config_hash: str | None = None) -> int:
        targets = set(revoked_slot_ids)
        with self._lock:
            self._revoked_ids.update(targets)
            newly_masked = 0
            for seg in self._segments:
                for idx, sid in enumerate(seg.slot_ids):
                    bit = 1 << idx
                    if sid in targets and not (seg.tombstone_mask & bit):
                        seg.tombstone_mask |= bit
                        newly_masked += 1
            if config_hash:
                self._config_hash = config_hash
            self._query_cache.clear()
            return newly_masked

    def sync_revoked_set(self, active_revoked_ids: Iterable[str], config_hash: str | None = None) -> None:
        revoked_set = set(active_revoked_ids)
        with self._lock:
            self._revoked_ids = revoked_set
            # Rebuild tombstone masks while keeping superseded duplicate shadow bits for older segments
            seen_latest: set[str] = set()
            for seg in reversed(self._segments):
                new_tomb = 0
                for idx, sid in enumerate(seg.slot_ids):
                    if sid in revoked_set or sid in seen_latest:
                        new_tomb |= 1 << idx
                    else:
                        seen_latest.add(sid)
                seg.tombstone_mask = new_tomb
            if config_hash:
                self._config_hash = config_hash
            self._query_cache.clear()

    def compact_segments(self, config_hash: str | None = None) -> SegmentMergeReport:
        with self._lock:
            source_count = len(self._segments)
            active_slots_map: dict[str, ChargeSlotDelta] = {}
            purged = 0
            for seg in self._segments:
                active = seg.active_mask()
                for idx, sid in enumerate(seg.slot_ids):
                    if active & (1 << idx):
                        active_slots_map[sid] = seg.slots_by_id[sid]
                    else:
                        purged += 1
            self._segment_seq += 1
            merged_id = f"SEG-COMPACT-{self._segment_seq:04d}"
            merged_seg = self._build_segment(merged_id, active_slots_map.values(), self._revoked_ids)
            # Atomic swap of segment list under lock
            self._segments = [merged_seg] if merged_seg.slot_ids else []
            if config_hash:
                self._config_hash = config_hash
            self._query_cache.clear()
            return SegmentMergeReport(
                merged_segment_id=merged_id,
                source_segment_count=source_count,
                retained_slots=len(merged_seg.slot_ids),
                purged_tombstones=purged,
                config_hash=self._config_hash,
            )

    def query_slots(
        self,
        temp_band: str | None = None,
        vacuum_tier: str | None = None,
        quench_gas: str | None = None,
        canonical_alloy: str | None = None,
        config_hash: str | None = None,
    ) -> BitmapQueryResult:
        with self._lock:
            active_hash = config_hash or self._config_hash
            cache_key = (active_hash, temp_band, vacuum_tier, quench_gas, canonical_alloy)
            cached = self._query_cache.get(cache_key)
            total_active = sum(seg.active_count() for seg in self._segments)
            if cached is not None and active_hash == self._config_hash:
                self.cache_hits += 1
                return BitmapQueryResult(
                    slot_ids=cached,
                    config_hash=self._config_hash,
                    cache_hit=True,
                    segment_count=len(self._segments),
                    total_active_slots=total_active,
                )
            self.cache_misses += 1
            matched: list[str] = []
            for seg in self._segments:
                matched.extend(
                    seg.iter_matching_ids(
                        temp_band=temp_band,
                        vacuum_tier=vacuum_tier,
                        quench_gas=quench_gas,
                        canonical_alloy=canonical_alloy,
                    )
                )
            deduped = tuple(sorted(set(matched)))
            if active_hash == self._config_hash:
                self._query_cache[cache_key] = deduped
            return BitmapQueryResult(
                slot_ids=deduped,
                config_hash=self._config_hash,
                cache_hit=False,
                segment_count=len(self._segments),
                total_active_slots=total_active,
            )

    def active_slot_records(self) -> list[ChargeSlotDelta]:
        with self._lock:
            out: dict[str, ChargeSlotDelta] = {}
            for seg in self._segments:
                active = seg.active_mask()
                for idx, sid in enumerate(seg.slot_ids):
                    if active & (1 << idx):
                        out[sid] = seg.slots_by_id[sid]
            return [out[k] for k in sorted(out)]

    def snapshot_counts(self) -> dict[str, int]:
        with self._lock:
            return {
                "segment_count": len(self._segments),
                "active_slots": sum(seg.active_count() for seg in self._segments),
                "revoked_count": len(self._revoked_ids),
                "cache_entries": len(self._query_cache),
            }
