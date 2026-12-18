from datetime import date, datetime, timezone
import json
from src.common_params import (
    _serialize_rejected_payload,
    _to_date_or_none,
    _to_int_or_none,
    _to_timestamp_or_none,
)


def test_normalizers_handle_edge_cases():
    assert _to_date_or_none("2025-03-15T10:20:30") == date(2025, 3, 15)
    assert _to_date_or_none("") is None
    assert _to_timestamp_or_none("2025-03-15T10:20:30Z") == datetime(
        2025, 3, 15, 10, 20, 30, tzinfo=timezone.utc
    )
    assert _to_int_or_none("42.0") == 42
    assert _to_int_or_none(None, default=0) == 0
    assert _to_int_or_none(float("nan"), default=None) is None

    serialized = _serialize_rejected_payload({"MISSING_CATALOG_ITEM": 3})
    assert json.loads(serialized) == {"MISSING_CATALOG_ITEM": 3}
