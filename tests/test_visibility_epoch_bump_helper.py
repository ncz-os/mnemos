"""The visibility-epoch bump helper logs failures and never raises."""

import logging

import pytest

from mnemos.core import lifecycle


@pytest.mark.asyncio
async def test_bump_visibility_epoch_logs_warning_and_does_not_raise(monkeypatch, caplog):
    async def _boom() -> int:
        raise RuntimeError("epoch store down")

    monkeypatch.setattr(lifecycle, "_vis_epoch_get_incr", _boom)

    with caplog.at_level(logging.WARNING, logger=lifecycle.logger.name):
        await lifecycle.bump_visibility_epoch("unit_test_context")

    warnings = [
        record
        for record in caplog.records
        if record.levelno == logging.WARNING and record.name == lifecycle.logger.name
    ]
    assert warnings, "a failed epoch bump must log a warning"
    assert any("unit_test_context" in record.getMessage() for record in warnings)
    assert all(record.exc_info for record in warnings)
