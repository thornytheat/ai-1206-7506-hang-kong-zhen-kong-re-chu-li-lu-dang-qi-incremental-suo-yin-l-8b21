"""Multi-signal search service combining inverted hot-zone match and sparse TF-IDF cosine via RRF."""

from __future__ import annotations

import math
import threading
from collections import Counter

from ..furnace_delta_stream.contracts import ChargeSlotDelta
from ..leakrate_revoker import LeakRateRevokerService
from ..tempzone_bitmap_idx import (
    TempZoneBitmapIndexService,
    classify_hot_zone_band,
    classify_vacuum_tier,
)
from .contracts import QuenchSearchCandidate, QuenchSearchQuery, QuenchSearchResponse


def compute_rrf_score(
    hotzone_rank: int,
    sparse_rank: int,
    rrf_k: int = 60,
    hotzone_weight: float = 0.62,
    sparse_weight: float = 0.38,
    ips_weight: float = 1.0,
) -> float:
    """Scale-invariant Reciprocal Rank Fusion adjusted by IPS exposure debiasing weight."""
    if rrf_k <= 0:
        raise ValueError("rrf_k must be positive")
    base_rrf = (hotzone_weight / (rrf_k + hotzone_rank)) + (sparse_weight / (rrf_k + sparse_rank))
    return base_rrf * ips_weight


def _slot_sparse_tokens(slot: ChargeSlotDelta) -> list[str]:
    tokens = [
        f"GAS:{slot.quench_gas}",
        f"ALLOY:{slot.canonical_alloy}",
        f"PROC:{slot.canonical_process}",
        f"FIX:{slot.fixture_type}",
        f"BAND:{classify_hot_zone_band(slot.hot_zone_temp_c)}",
    ]
    return tokens


def _query_sparse_tokens(query: QuenchSearchQuery) -> list[str]:
    tokens = [
        f"GAS:{query.quench_gas}",
        f"ALLOY:{query.canonical_alloy}",
        f"BAND:{classify_hot_zone_band(query.target_temp_c)}",
    ]
    if query.canonical_process:
        tokens.append(f"PROC:{query.canonical_process}")
    if query.fixture_type:
        tokens.append(f"FIX:{query.fixture_type}")
    return tokens


class QuenchSlotSearchService:
    """Fuses hot-zone inverted match and sparse quench/fixture cosine via scale-invariant RRF."""

    def __init__(
        self,
        bitmap_index: TempZoneBitmapIndexService,
        revoker: LeakRateRevokerService,
        rrf_k: int = 60,
        hotzone_weight: float = 0.62,
        sparse_weight: float = 0.38,
        ips_decay_gamma: float = 0.35,
        ips_min_propensity: float = 0.15,
    ) -> None:
        self._lock = threading.RLock()
        self._bitmap_index = bitmap_index
        self._revoker = revoker
        self.rrf_k = max(1, int(rrf_k))
        self.hotzone_weight = float(hotzone_weight)
        self.sparse_weight = float(sparse_weight)
        self.ips_decay_gamma = float(ips_decay_gamma)
        self.ips_min_propensity = float(ips_min_propensity)
        self._config_hash = bitmap_index.config_hash
        self._cache: dict[tuple[str, str], QuenchSearchResponse] = {}
        self.cache_hits = 0
        self.cache_misses = 0

    def invalidate_cache(self, new_config_hash: str) -> int:
        with self._lock:
            dropped = len(self._cache)
            self._cache.clear()
            self._config_hash = new_config_hash
            return dropped

    def update_fusion_params(
        self,
        rrf_k: int | None = None,
        hotzone_weight: float | None = None,
        sparse_weight: float | None = None,
        new_config_hash: str | None = None,
    ) -> None:
        with self._lock:
            if rrf_k is not None:
                self.rrf_k = max(1, int(rrf_k))
            if hotzone_weight is not None:
                self.hotzone_weight = float(hotzone_weight)
            if sparse_weight is not None:
                self.sparse_weight = float(sparse_weight)
            if new_config_hash:
                self._config_hash = new_config_hash
            self._cache.clear()

    def _ips_debias_weight(self, exposure_pos: int) -> float:
        pos = max(1, int(exposure_pos))
        propensity = max(self.ips_min_propensity, pos ** (-self.ips_decay_gamma))
        # Normalize against pos=1 propensity=1.0 so lower positions get bounded boost
        return min(3.0, 1.0 / propensity)

    @staticmethod
    def _hotzone_branch_score(slot: ChargeSlotDelta, query: QuenchSearchQuery) -> float:
        temp_diff = abs(slot.hot_zone_temp_c - query.target_temp_c)
        temp_term = 25.0 * math.exp(-((temp_diff / 45.0) ** 2))
        if slot.ultimate_vacuum_pa <= query.required_vacuum_pa:
            vac_margin = math.log10(max(1e-9, query.required_vacuum_pa / max(1e-9, slot.ultimate_vacuum_pa)))
            vac_term = 12.0 + min(8.0, 3.0 * vac_margin)
        else:
            ratio = slot.ultimate_vacuum_pa / max(1e-9, query.required_vacuum_pa)
            vac_term = max(0.1, 6.0 / ratio)
        band_bonus = 5.0 if classify_hot_zone_band(slot.hot_zone_temp_c) == classify_hot_zone_band(query.target_temp_c) else 0.0
        return (temp_term + vac_term + band_bonus) * max(1e-9, query.hotzone_scale)

    @staticmethod
    def _sparse_branch_scores(
        slots: list[ChargeSlotDelta],
        query: QuenchSearchQuery,
    ) -> dict[str, float]:
        doc_count = max(1, len(slots))
        df: Counter[str] = Counter()
        doc_vecs: dict[str, Counter[str]] = {}
        for slot in slots:
            toks = _slot_sparse_tokens(slot)
            doc_vecs[slot.slot_id] = Counter(toks)
            for tok in set(toks):
                df[tok] += 1

        q_tf = Counter(_query_sparse_tokens(query))
        q_weights: dict[str, float] = {}
        for tok, freq in q_tf.items():
            idf = math.log((doc_count + 1.0) / (df.get(tok, 0) + 1.0)) + 1.0
            q_weights[tok] = freq * idf
        q_norm = math.sqrt(sum(v * v for v in q_weights.values())) or 1.0

        scores: dict[str, float] = {}
        for slot in slots:
            d_tf = doc_vecs[slot.slot_id]
            d_weights = {
                tok: freq * (math.log((doc_count + 1.0) / (df.get(tok, 0) + 1.0)) + 1.0)
                for tok, freq in d_tf.items()
            }
            d_norm = math.sqrt(sum(v * v for v in d_weights.values())) or 1.0
            dot = sum(q_weights[t] * d_weights.get(t, 0.0) for t in q_weights)
            cosine = dot / (q_norm * d_norm)
            scores[slot.slot_id] = cosine * max(1e-9, query.sparse_scale)
        return scores

    def search(self, query: QuenchSearchQuery, config_hash: str | None = None) -> QuenchSearchResponse:
        with self._lock:
            active_hash = config_hash or self._bitmap_index.config_hash or self._config_hash
            if active_hash != self._config_hash:
                self._cache.clear()
                self._config_hash = active_hash
            sig = query.signature()
            # Only serve from cache when unscaled standard retrieval is requested
            cacheable = query.hotzone_scale == 1.0 and query.sparse_scale == 1.0
            if cacheable and (active_hash, sig) in self._cache:
                self.cache_hits += 1
                prev = self._cache[(active_hash, sig)]
                return QuenchSearchResponse(
                    candidates=prev.candidates,
                    config_hash=prev.config_hash,
                    cache_hit=True,
                    bitmap_prefilter_count=prev.bitmap_prefilter_count,
                    revoked_filtered_count=prev.revoked_filtered_count,
                )

            self.cache_misses += 1
            all_active = self._bitmap_index.active_slot_records()
            unrevoked = self._revoker.filter_active_slots(all_active)
            revoked_filtered = len(all_active) - len(unrevoked)

            target_band = classify_hot_zone_band(query.target_temp_c)
            target_vac = classify_vacuum_tier(query.required_vacuum_pa)
            bm_res = self._bitmap_index.query_slots(
                temp_band=target_band,
                quench_gas=query.quench_gas,
                config_hash=active_hash,
            )
            prefilter_ids = set(bm_res.slot_ids)
            pool = [s for s in unrevoked if s.slot_id in prefilter_ids]
            if not pool:
                # Broaden to unrevoked active slots matching vacuum tier or full unrevoked pool
                vac_res = self._bitmap_index.query_slots(vacuum_tier=target_vac, config_hash=active_hash)
                vac_ids = set(vac_res.slot_ids)
                pool = [s for s in unrevoked if s.slot_id in vac_ids] or list(unrevoked)

            if not pool:
                empty_resp = QuenchSearchResponse(
                    candidates=(),
                    config_hash=active_hash,
                    cache_hit=False,
                    bitmap_prefilter_count=len(prefilter_ids),
                    revoked_filtered_count=revoked_filtered,
                )
                if cacheable:
                    self._cache[(active_hash, sig)] = empty_resp
                return empty_resp

            hot_scores = {s.slot_id: self._hotzone_branch_score(s, query) for s in pool}
            sparse_scores = self._sparse_branch_scores(pool, query)

            hot_ranked = sorted(pool, key=lambda s: (-hot_scores[s.slot_id], s.slot_id))
            sparse_ranked = sorted(pool, key=lambda s: (-sparse_scores[s.slot_id], s.slot_id))
            hot_rank_map = {s.slot_id: rank for rank, s in enumerate(hot_ranked, 1)}
            sparse_rank_map = {s.slot_id: rank for rank, s in enumerate(sparse_ranked, 1)}

            max_leak = max(1e-6, self._revoker.max_leak_rate_pa_per_h)
            candidates: list[QuenchSearchCandidate] = []
            for slot in pool:
                h_rank = hot_rank_map[slot.slot_id]
                s_rank = sparse_rank_map[slot.slot_id]
                ips_w = self._ips_debias_weight(slot.exposure_pos)
                rrf = compute_rrf_score(
                    hotzone_rank=h_rank,
                    sparse_rank=s_rank,
                    rrf_k=self.rrf_k,
                    hotzone_weight=self.hotzone_weight,
                    sparse_weight=self.sparse_weight,
                    ips_weight=ips_w,
                )
                thermal_feat = math.exp(-((abs(slot.hot_zone_temp_c - query.target_temp_c) / 100.0) ** 2))
                vac_feat = max(0.0, min(1.0, query.required_vacuum_pa / max(1e-9, slot.ultimate_vacuum_pa)))
                leak_feat = max(0.0, 1.0 - (slot.leak_rate_pa_per_h / max_leak))
                candidates.append(
                    QuenchSearchCandidate(
                        slot_id=slot.slot_id,
                        furnace_id=slot.furnace_id,
                        hotzone_raw_score=hot_scores[slot.slot_id],
                        sparse_raw_score=sparse_scores[slot.slot_id],
                        hotzone_rank=h_rank,
                        sparse_rank=s_rank,
                        ips_weight=ips_w,
                        rrf_score=rrf,
                        thermal_match_feat=thermal_feat,
                        vacuum_margin_feat=vac_feat,
                        fixture_util_feat=slot.fixture_fill_ratio,
                        leak_safety_feat=leak_feat,
                    )
                )

            candidates.sort(key=lambda c: (-c.rrf_score, c.slot_id))
            capped = tuple(candidates[: max(1, query.top_k)])
            resp = QuenchSearchResponse(
                candidates=capped,
                config_hash=active_hash,
                cache_hit=False,
                bitmap_prefilter_count=len(prefilter_ids),
                revoked_filtered_count=revoked_filtered,
            )
            if cacheable:
                self._cache[(active_hash, sig)] = resp
            return resp
