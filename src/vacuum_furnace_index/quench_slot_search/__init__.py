"""Multi-signal quench slot retrieval fusing hot-zone and sparse branches via RRF + IPS."""

from .contracts import (
    QuenchSearchCandidate,
    QuenchSearchQuery,
    QuenchSearchResponse,
)
from .service import QuenchSlotSearchService, compute_rrf_score

__all__ = [
    "QuenchSearchCandidate",
    "QuenchSearchQuery",
    "QuenchSearchResponse",
    "QuenchSlotSearchService",
    "compute_rrf_score",
]
