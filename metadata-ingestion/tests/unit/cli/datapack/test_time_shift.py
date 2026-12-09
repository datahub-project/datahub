"""Tests for the time-shift utility."""

import json
from typing import Dict

import pytest

from datahub.cli.datapack.time_shift import (
    _walk_and_shift,
    iter_shifted_timestamps,
    parse_time_shift_path,
    parse_time_shift_paths,
    shift_timestamps,
)
from tests.unit.json_test_helpers import json_at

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


def _mcp(aspect_name: str, payload: Dict[str, object]) -> Dict[str, object]:
    return {
        "entityUrn": "urn:li:assertion:a1",
        "aspectName": aspect_name,
        "aspect": {"json": payload},
    }


class TestAspectTimestampPaths:
    def test_assertion_summary_moves_with_its_run_events(self) -> None:
        runs = [(1000, "SUCCESS"), (2000, "FAILURE"), (3000, "SUCCESS")]
        records = [
            _mcp(
                "assertionRunEvent",
                {"timestampMillis": ts, "result": {"type": outcome}},
            )
            for ts, outcome in runs
        ]
        records.append(
            _mcp(
                "assertionRunSummary",
                {"lastPassedAtMillis": 3000, "lastFailedAtMillis": 2000},
            )
        )

        shifted = _walk_and_shift(records, delta_ms=ONE_DAY_MS)

        def newest(outcome: str) -> int:
            return max(
                r["aspect"]["json"]["timestampMillis"]
                for r in shifted[:-1]
                if r["aspect"]["json"]["result"]["type"] == outcome
            )

        summary = shifted[-1]["aspect"]["json"]
        assert summary["lastPassedAtMillis"] == newest("SUCCESS")
        assert summary["lastFailedAtMillis"] == newest("FAILURE")

    def test_durations_and_offsets_stay_put(self) -> None:
        run = _mcp(
            "dataProcessInstanceRunEvent",
            {"timestampMillis": 5000, "durationMillis": 4000},
        )
        freshness = _mcp(
            "assertionInfo",
            {"freshnessAssertion": {"schedule": {"cron": {"windowStartOffsetMs": 60}}}},
        )

        shifted = _walk_and_shift([run, freshness], delta_ms=ONE_DAY_MS)

        assert shifted[0]["aspect"]["json"] == {
            "timestampMillis": 5000 + ONE_DAY_MS,
            "durationMillis": 4000,
        }
        assert shifted[1] == freshness

    def test_field_name_is_matched_per_aspect(self) -> None:
        incidents = _mcp(
            "incidentsSummary",
            {"activeIncidentDetails": [{"createdAt": 1000, "type": "OPERATIONAL"}]},
        )
        # createdAt is an instant here too, but the internal token aspect is
        # not in the table, so the same name does not move.
        token = _mcp("dataHubAccessTokenInfo", {"createdAt": 1000})

        shifted = _walk_and_shift([incidents, token], delta_ms=500)

        details = shifted[0]["aspect"]["json"]["activeIncidentDetails"]
        assert details[0]["createdAt"] == 1500
        assert shifted[1]["aspect"]["json"]["createdAt"] == 1000

    def test_partition_start_moves_only_on_timeseries_or_unknown_aspects(
        self,
    ) -> None:
        partition: Dict[str, object] = {
            "partitionSpec": {
                "timePartition": {
                    "startTimeMillis": 1000,
                    "length": {"multiple": 1, "unit": "DAY"},
                }
            }
        }
        profile = _mcp("datasetProfile", partition)
        serialized_profile = {
            "aspectName": "datasetProfile",
            "aspect": {
                "contentType": "application/json",
                "value": json.dumps(partition),
            },
        }
        unknown = _mcp("someCloudOnlyRunEvent", partition)
        properties = _mcp("datasetProperties", partition)
        mce_profile = {
            "proposedSnapshot": {
                "com.linkedin.pegasus2avro.metadata.snapshot.DatasetSnapshot": {
                    "urn": "urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)",
                    "aspects": [
                        {"com.linkedin.pegasus2avro.dataset.DatasetProfile": partition}
                    ],
                }
            }
        }

        shifted = _walk_and_shift(
            [profile, unknown, properties, mce_profile, serialized_profile],
            delta_ms=500,
        )

        def start(body: Dict) -> int:
            return body["partitionSpec"]["timePartition"]["startTimeMillis"]

        def length(body: Dict) -> Dict:
            return body["partitionSpec"]["timePartition"]["length"]

        assert start(shifted[0]["aspect"]["json"]) == 1500
        assert length(shifted[0]["aspect"]["json"]) == {"multiple": 1, "unit": "DAY"}
        serialized = json.loads(shifted[4]["aspect"]["value"])
        assert start(serialized) == 1500
        assert length(serialized) == {"multiple": 1, "unit": "DAY"}
        assert start(shifted[1]["aspect"]["json"]) == 1500
        assert start(shifted[2]["aspect"]["json"]) == 1000
        snapshot = shifted[3]["proposedSnapshot"][
            "com.linkedin.pegasus2avro.metadata.snapshot.DatasetSnapshot"
        ]
        assert (
            start(
                snapshot["aspects"][0][
                    "com.linkedin.pegasus2avro.dataset.DatasetProfile"
                ]
            )
            == 1500
        )

    def test_serialized_aspect_value_and_mce_snapshot(self) -> None:
        serialized = {
            "aspectName": "assertionRunSummary",
            "aspect": {
                "contentType": "application/json",
                "value": json.dumps({"lastErroredAtMillis": 1000}),
            },
        }
        mce = {
            "proposedSnapshot": {
                "com.linkedin.pegasus2avro.metadata.snapshot.DatasetSnapshot": {
                    "urn": "urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)",
                    "aspects": [
                        {
                            "com.linkedin.pegasus2avro.dataset.DatasetProperties": {
                                "created": {"time": 1000},
                                "customProperties": {"created": "1000"},
                            }
                        },
                        {
                            "com.linkedin.pegasus2avro.common.Deprecation": {
                                "deprecated": True,
                                "decommissionTime": 1000,
                                "note": "",
                                "actor": "urn:li:corpuser:a",
                            }
                        },
                    ],
                }
            }
        }

        shifted = _walk_and_shift([serialized, mce], delta_ms=500)

        assert json.loads(shifted[0]["aspect"]["value"]) == {
            "lastErroredAtMillis": 1500
        }
        snapshot = shifted[1]["proposedSnapshot"][
            "com.linkedin.pegasus2avro.metadata.snapshot.DatasetSnapshot"
        ]
        properties, deprecation = (
            next(iter(aspect.values())) for aspect in snapshot["aspects"]
        )
        assert properties["created"] == {"time": 1500}
        assert properties["customProperties"] == {"created": "1000"}
        assert deprecation["decommissionTime"] == 1500
        # The planned decommission time moves but is not a reference candidate.
        assert list(iter_shifted_timestamps([serialized, mce])) == [1000, 1000]


def test_pack_declared_paths_shift_fields_the_table_does_not_know() -> None:
    record = {
        "aspectName": "exampleRunEvent",
        "aspect": {
            "json": {
                "timestampMillis": 1_000,
                "result": {"example": {"atMs": 2_000, "count": 3}},
                "items": [{"example": {"atMs": 4_000}}],
            }
        },
    }
    paths = {
        "exampleRunEvent": frozenset({"result.example.atMs", "items.example.atMs"})
    }
    without = shift_timestamps(record, 10)
    with_paths = shift_timestamps(record, 10, aspect_paths=paths)
    assert json_at(without, "aspect", "json", "result", "example", "atMs") == 2_000
    shifted = json_at(with_paths, "aspect", "json")
    assert json_at(shifted, "timestampMillis") == 1_010
    assert json_at(shifted, "result", "example") == {"atMs": 2_010, "count": 3}
    # List levels are skipped.
    assert json_at(shifted, "items", 0, "example", "atMs") == 4_010
    # Paths are per aspect: another aspect with the same field is untouched.
    other = {**record, "aspectName": "otherAspect"}
    other_shifted = shift_timestamps(other, 10, aspect_paths=paths)
    assert (
        json_at(other_shifted, "aspect", "json", "result", "example", "atMs") == 2_000
    )


def test_parse_time_shift_paths_reports_invalid_entries() -> None:
    parsed = parse_time_shift_paths(
        {"goodAspect": ["a.b", "bad path", 5], "worse": "a.b", "bad-name": ["a"]}
    )
    assert parsed.paths == {"goodAspect": frozenset({"a.b"})}
    assert len(parsed.problems) == 4
    assert parse_time_shift_paths(None).paths == {}
    assert parse_time_shift_paths(["a"]).problems
    assert parse_time_shift_path("exampleAspect:x.y") == ("exampleAspect", "x.y")
    with pytest.raises(ValueError):
        parse_time_shift_path("no-colon")
