from datetime import date, timedelta
from typing import get_args

import pytest
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import ValidationError

from warehouse.events import Event
from warehouse.metrics import CATALOG, Metric, metric_sql, window


def test_catalog_covers_every_tool_metric():
    assert set(CATALOG) == set(get_args(Metric))
    for name, spec in CATALOG.items():
        for grain in (*spec.grains, "window"):
            query = metric_sql(name, grain)
            assert "$1" in query and "$2" in query
        assert spec.sources and spec.unit and spec.chart_formats


def test_date_contract():
    last = date(2025, 6, 1)
    assert window(None, last, 30) == (last - timedelta(days=29), last)
    for start, end in [
        (last, last - timedelta(days=1)),
        (last - timedelta(days=366), last),
        (last, date.max),
    ]:
        with pytest.raises(ToolError, match="invalid_window"):
            window(start, end)


def test_events_require_version_identity_and_aware_time():
    event = {
        "schema_version": 1,
        "event_id": "00000000-0000-4000-a000-000000000001",
        "user_id": "00000000-0000-4000-a000-000000000002",
        "session_id": "session",
        "event_name": "page_view",
        "occurred_at": "2025-01-01T00:00:00Z",
    }
    assert Event.model_validate(event).schema_version == 1
    for change in [
        {"schema_version": 2},
        {"user_id": 1},
        {"occurred_at": "2025-01-01"},
        {"session_id": ""},
    ]:
        with pytest.raises(ValidationError):
            Event.model_validate({**event, **change})
