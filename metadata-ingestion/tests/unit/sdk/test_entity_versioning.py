from datahub.ingestion.graph.entity_versioning import is_version_snapshot_marker

HEAD = "urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)"
SNAPSHOT = "urn:li:dataset:(urn:li:dataPlatform:hive,db.t~v1,PROD)"


def test_only_a_marker_naming_the_entity_itself_marks_a_snapshot() -> None:
    assert is_version_snapshot_marker({"versionSnapshot": SNAPSHOT}, SNAPSHOT)
    # Side effects copy a snapshot's system metadata onto writes to HEAD.
    assert not is_version_snapshot_marker({"versionSnapshot": SNAPSHOT}, HEAD)
    assert not is_version_snapshot_marker(None, SNAPSHOT)
    assert not is_version_snapshot_marker("not a dict", SNAPSHOT)
