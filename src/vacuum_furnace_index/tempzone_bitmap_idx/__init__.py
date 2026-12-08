"""Bitmask segment index for furnace hot-zone temperature bands, vacuum levels, and quench gases."""

from .contracts import (
    HOT_ZONE_BANDS,
    VACUUM_LEVEL_TIERS,
    BitmapQueryResult,
    BitmapSegment,
    SegmentMergeReport,
    classify_hot_zone_band,
    classify_vacuum_tier,
)
from .service import TempZoneBitmapIndexService

__all__ = [
    "BitmapQueryResult",
    "BitmapSegment",
    "HOT_ZONE_BANDS",
    "SegmentMergeReport",
    "TempZoneBitmapIndexService",
    "VACUUM_LEVEL_TIERS",
    "classify_hot_zone_band",
    "classify_vacuum_tier",
]
