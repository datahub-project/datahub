"""Tests for the time-shift utility."""

import json

from datahub.cli.datapack.time_shift import _walk_and_shift

ONE_DAY_MS = 86400 * 1000


class TestWalkAndShift:
    def test_shift_last_observed(self) -> None:
        data = {"systemMetadata": {"lastObserved": 1000, "runId": "test"}}
        result = _walk_and_shift(data, delta_ms=500)
        assert result["systemMetadata"]["lastObserved"] == 1500
        assert result["systemMetadata"]["runId"] == "test"

    def test_shift_timestamp_millis(self) -> None:
        data = {"timestampMillis": 2000, "value": 42}
        result = _walk_and_shift(data, delta_ms=1000)
        assert result["timestampMillis"] == 3000
        assert result["value"] == 42

    def test_shift_last_updated_timestamp(self) -> None:
        data = {"lastUpdatedTimestamp": 5000}
        result = _walk_and_shift(data, delta_ms=-2000)
        assert result["lastUpdatedTimestamp"] == 3000

    def test_shift_audit_stamp(self) -> None:
        data = {"time": 1000, "actor": "urn:li:corpuser:admin"}
        result = _walk_and_shift(data, delta_ms=500)
        assert result["time"] == 1500
        assert result["actor"] == "urn:li:corpuser:admin"

    def test_no_shift_time_without_actor(self) -> None:
        """'time' alone is too generic -- should not be shifted."""
        data = {"time": 1000, "value": "something"}
        result = _walk_and_shift(data, delta_ms=500)
        assert result["time"] == 1000

    def test_nested_shift(self) -> None:
        data = {
            "aspects": [
                {"timestampMillis": 100},
                {
                    "ownership": {
                        "lastModified": {"time": 200, "actor": "urn:li:corpuser:admin"}
                    }
                },
            ]
        }
        result = _walk_and_shift(data, delta_ms=50)
        assert result["aspects"][0]["timestampMillis"] == 150
        assert result["aspects"][1]["ownership"]["lastModified"]["time"] == 250

    def test_clamp_to_zero(self) -> None:
        data = {"lastObserved": 100}
        result = _walk_and_shift(data, delta_ms=-200)
        assert result["lastObserved"] == 0

    def test_extra_fields(self) -> None:
        data = {"customTime": 1000, "other": "value"}
        result = _walk_and_shift(data, delta_ms=100, extra_fields={"customTime"})
        assert result["customTime"] == 1100

    def test_non_numeric_timestamp_field_ignored(self) -> None:
        data = {"lastObserved": "not-a-number"}
        result = _walk_and_shift(data, delta_ms=100)
        assert result["lastObserved"] == "not-a-number"


class TestSerializedAspectShift:
    def _record(self, payload: dict) -> dict:
        return {
            "entityUrn": "urn:li:dataProduct:orders",
            "aspectName": "dataProductProperties",
            "aspect": {
                "value": json.dumps(payload),
                "contentType": "application/json",
            },
        }

    def test_shifts_timestamps_inside_json_string(self) -> None:
        record = self._record(
            {
                "name": "Orders",
                "lastModified": {"time": 1000, "actor": "urn:li:corpuser:a"},
            }
        )
        result = _walk_and_shift(record, delta_ms=500)

        assert isinstance(result["aspect"]["value"], str)
        payload = json.loads(result["aspect"]["value"])
        assert payload["lastModified"]["time"] == 1500
        assert payload["name"] == "Orders"

    def test_string_without_timestamps_is_byte_identical(self) -> None:
        record = self._record({"name": "Orders", "tags": [1, 2]})
        record["aspect"]["value"] = '{"name":"Orders","tags":[1,2]}'
        result = _walk_and_shift(record, delta_ms=500)
        assert result["aspect"]["value"] == '{"name":"Orders","tags":[1,2]}'

    def test_non_json_content_type_untouched(self) -> None:
        record = {
            "aspect": {
                "value": '{"lastObserved": 1000}',
                "contentType": "text/plain",
            }
        }
        result = _walk_and_shift(record, delta_ms=500)
        assert result["aspect"]["value"] == '{"lastObserved": 1000}'
