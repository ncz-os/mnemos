"""Compatibility exports for deletion-log operations."""

from mnemos.persistence.deletion_log import (
    VALID_REQUEST_KINDS as VALID_REQUEST_KINDS,
    _source_array as _source_array,
    _validate_request_kind as _validate_request_kind,
    fetch_deletion_log as fetch_deletion_log,
    log_morpheus_run_memory_deletions as log_morpheus_run_memory_deletions,
    log_target_memory_deletions as log_target_memory_deletions,
)
