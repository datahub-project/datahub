from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.source.powerbi_report_server.report_server import Mapper
from datahub.metadata.schema_classes import StatusClass
from datahub.utilities.dedup_list import deduplicate_list


def work_unit(work_unit_id: str) -> Mapper.EquableMetadataWorkUnit:
    return Mapper.EquableMetadataWorkUnit(
        id=work_unit_id,
        mcp=MetadataChangeProposalWrapper(
            entityUrn="urn:li:dashboard:(powerbi,dashboard-1)",
            aspect=StatusClass(removed=False),
        ),
    )


def test_work_units_with_the_same_id_are_equal() -> None:
    # distinct string objects, as ids built at runtime are
    first = work_unit("".join(["report", "-1"]))
    second = work_unit("".join(["report", "-1"]))

    assert first.id is not second.id
    assert first == second
    assert hash(first) == hash(second)
    assert len(deduplicate_list([first, second])) == 1


def test_work_units_with_different_ids_are_not_equal() -> None:
    first = work_unit("report-1")
    second = work_unit("report-2")

    assert first != second
    assert len(deduplicate_list([first, second])) == 2


def test_work_unit_is_not_equal_to_another_type() -> None:
    assert work_unit("report-1") != "report-1"
