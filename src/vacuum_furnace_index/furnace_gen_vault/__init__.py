"""Atomic generation vault coordinating SQLite WAL locks and downstream cache invalidation."""

from .contracts import (
    DEFAULT_STAGE_DAG,
    GenerationTransitionResult,
    StageDagValidationError,
)
from .service import FurnaceGenVaultService, compute_config_hash, validate_stage_dag

__all__ = [
    "DEFAULT_STAGE_DAG",
    "FurnaceGenVaultService",
    "GenerationTransitionResult",
    "StageDagValidationError",
    "compute_config_hash",
    "validate_stage_dag",
]
