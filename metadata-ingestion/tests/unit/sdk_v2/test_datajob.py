import pathlib
import re
from datetime import datetime, timezone
from typing import Callable, Optional, Set
from unittest import mock

import pytest

import datahub.metadata.schema_classes as models
from datahub.emitter.mcp_builder import ContainerKey
from datahub.errors import ItemNotFoundError
from datahub.metadata.urns import (
    CorpUserUrn,
    DataFlowUrn,
    DataJobUrn,
    DataPlatformInstanceUrn,
    DataPlatformUrn,
    DatasetUrn,
    DomainUrn,
    TagUrn,
)
from datahub.sdk.container import Container
from datahub.sdk.dataflow import DataFlow
from datahub.sdk.datajob import DataJob
from datahub.testing.sdk_v2_helpers import assert_entity_golden
from datahub.utilities.urns.error import InvalidUrnError

GOLDEN_DIR = pathlib.Path(__file__).parent / "datajob_golden"
GOLDEN_DIR.mkdir(exist_ok=True)


def test_datajob_basic(pytestconfig: pytest.Config) -> None:
    # Create a dataflow first
    flow = DataFlow(
        platform="airflow",
        name="example_dag",
    )

    # Create a basic datajob
    job = DataJob(
        flow=flow,
        name="example_task",
    )

    # Check URN setup
    assert DataJob.get_urn_type() == DataJobUrn
    assert isinstance(job.urn, DataJobUrn)
    assert (
        str(job.urn)
        == "urn:li:dataJob:(urn:li:dataFlow:(airflow,example_dag,PROD),example_task)"
    )
    assert str(job.urn) in repr(job)

    # Check basic attributes
    assert job.platform == flow.platform
    assert job.platform_instance is None
    assert job.browse_path == [flow.urn]
    assert job.tags is None
    assert job.terms is None
    assert job.created is None
    assert job.last_modified is None
    assert job.description is None
    assert job.custom_properties == {}
    assert job.domain is None
    assert job.name == "example_task"

    # Validate errors for non-existent attributes
    with pytest.raises(AttributeError):
        assert job.extra_attribute  # type: ignore
    with pytest.raises(AttributeError):
        job.extra_attribute = "slots should reject extra fields"  # type: ignore

    # Validate golden file
    assert_entity_golden(job, GOLDEN_DIR / "test_datajob_basic_golden.json")


def test_datajob_complex() -> None:
    # Create a dataflow first
    flow = DataFlow(
        platform="airflow",
        platform_instance="my_instance",
        name="example_dag",
    )

    created = datetime(2025, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
    updated = datetime(2025, 1, 9, 3, 4, 6, tzinfo=timezone.utc)

    # Create a complex datajob with all attributes
    job = DataJob(
        flow=flow,
        name="complex_task",
        display_name="Complex Task",
        description="A complex data processing task",
        external_url="https://example.com/airflow/task",
        created=created,
        last_modified=updated,
        custom_properties={
            "schedule": "daily",
            "owner_team": "data-engineering",
        },
        tags=[TagUrn("tag1"), TagUrn("tag2")],
        owners=[
            CorpUserUrn("admin@datahubproject.io"),
        ],
    )

    # Check attributes
    assert job.name == "complex_task"
    assert job.display_name == "Complex Task"
    assert job.description == "A complex data processing task"
    assert job.external_url == "https://example.com/airflow/task"
    assert job.created == created
    assert job.last_modified == updated
    assert job.custom_properties == {
        "schedule": "daily",
        "owner_team": "data-engineering",
    }
    assert job.platform == flow.platform
    assert job.platform == DataPlatformUrn("airflow")
    assert job.platform_instance == flow.platform_instance
    assert job.platform_instance == DataPlatformInstanceUrn("airflow", "my_instance")
    assert job.browse_path == [flow.urn]

    # Validate golden file
    assert_entity_golden(job, GOLDEN_DIR / "test_datajob_complex_golden.json")


def test_client_get_datajob() -> None:
    """Test retrieving DataJobs using client.entities.get()."""
    # Set up mock
    mock_client = mock.MagicMock()
    mock_entities = mock.MagicMock()
    mock_client.entities = mock_entities

    # Create a test flow URN
    flow = DataFlow(
        platform="airflow",
        name="test_dag",
    )

    # Basic retrieval
    job_urn = DataJobUrn.create_from_ids(
        job_id="test_task",
        data_flow_urn=str(flow.urn),
    )
    expected_job = DataJob(
        flow=flow,
        name="test_task",
        description="A test data job",
    )
    mock_entities.get.return_value = expected_job

    result = mock_client.entities.get(job_urn)
    assert result == expected_job
    mock_entities.get.assert_called_once_with(job_urn)
    mock_entities.get.reset_mock()

    # String URN
    urn_str = "urn:li:dataJob:(urn:li:dataFlow:(airflow,example_dag,PROD),string_task)"
    mock_entities.get.return_value = DataJob(
        flow=flow,
        name="string_task",
    )
    result = mock_client.entities.get(urn_str)
    mock_entities.get.assert_called_once_with(urn_str)
    mock_entities.get.reset_mock()

    # Complex job with properties
    test_date = datetime(2023, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    complex_job = DataJob(
        flow=flow,
        name="complex_task",
        description="Complex test job",
        display_name="My Complex Task",
        external_url="https://example.com/task",
        created=test_date,
        last_modified=test_date,
        custom_properties={"env": "production", "owner_team": "data-eng"},
    )

    # Set relationships and tags
    complex_job.set_tags([TagUrn("important"), TagUrn("data-pipeline")])
    complex_job.set_domain(DomainUrn("Data Engineering"))
    complex_job.set_owners([CorpUserUrn("john@example.com")])

    complex_job_urn = DataJobUrn.create_from_ids(
        job_id="complex_task",
        data_flow_urn=str(flow.urn),
    )
    mock_entities.get.return_value = complex_job

    result = mock_client.entities.get(complex_job_urn)
    assert result.name == "complex_task"
    assert result.display_name == "My Complex Task"
    assert result.created == test_date
    assert result.description == "Complex test job"
    assert result.tags is not None
    assert result.domain is not None
    assert result.owners is not None
    mock_entities.get.assert_called_once_with(complex_job_urn)
    mock_entities.get.reset_mock()

    # Not found case
    error_message = f"Entity {complex_job_urn} not found"
    mock_entities.get.side_effect = ItemNotFoundError(error_message)
    with pytest.raises(ItemNotFoundError, match=re.escape(error_message)):
        mock_client.entities.get(complex_job_urn)


def test_datajob_init_with_flow_urn() -> None:
    # Create a dataflow first
    flow = DataFlow(
        platform="airflow",
        name="example_dag",
        platform_instance="my_instance",
    )

    # Create a datajob with the flow URN
    job = DataJob(
        flow_urn=flow.urn,
        platform_instance="my_instance",
        name="example_task",
    )

    print("\n")
    print("job.flow_urn:", job.flow_urn)
    print("flow.urn:", flow.urn)
    print("job.platform_instance:", job.platform_instance)
    print("flow.platform_instance:", flow.platform_instance)
    print("job.name:", job.name)
    print("flow.name:", flow.name)

    assert job.flow_urn == flow.urn
    assert job.platform_instance == flow.platform_instance
    assert job.name == "example_task"

    assert_entity_golden(
        job, GOLDEN_DIR / "test_datajob_init_with_flow_urn_golden.json"
    )


def test_invalid_init() -> None:
    with pytest.raises(
        ValueError,
        match=re.escape(
            "You must provide either: 1. a DataFlow object, or 2. a DataFlowUrn (and a platform_instance config if required)"
        ),
    ):
        DataJob(
            name="example_task",
            platform_instance="my_instance",
        )


def test_datajob_browse_path_without_container() -> None:
    # Create a dataflow without a container
    flow = DataFlow(
        platform="airflow",
        name="example_dag",
    )

    # Create a datajob with the flow
    job = DataJob(
        flow=flow,
        name="example_task",
    )

    # Check that parent and browse paths are set correctly
    assert job.parent_container is None
    assert job.browse_path == [flow.urn]

    assert_entity_golden(
        job, GOLDEN_DIR / "test_datajob_browse_path_without_container_golden.json"
    )


def test_datajob_browse_path_entry_uses_flow_urn_as_id() -> None:
    connection_id = "ede922d9-70ff-411b-a77d-27538f0d4da4"
    flow = DataFlow(
        platform="airbyte",
        name=connection_id,
        display_name="SourceA → TargetA",
    )
    job = DataJob(
        flow=flow,
        name=f"{connection_id}_table_one",
        display_name="table_one",
    )

    browse_paths = job._get_aspect(models.BrowsePathsV2Class)
    assert browse_paths is not None
    assert len(browse_paths.path) == 1
    entry = browse_paths.path[0]
    assert entry.id == str(flow.urn)
    assert entry.urn == str(flow.urn)


def test_datajob_browse_path_with_container() -> None:
    # Create a container
    container = Container(
        container_key=ContainerKey(
            platform="airflow", name="my_container", instance="my_instance"
        ),
        display_name="My Container",
    )
    # Create a dataflow with the container
    flow = DataFlow(
        platform="airflow",
        name="example_dag",
        parent_container=container,
    )

    # Create a datajob with the flow
    job = DataJob(
        flow=flow,
        name="example_task",
    )

    # Check that parent and browse paths are set correctly
    assert flow.parent_container == container.urn
    assert flow.browse_path == [container.urn]

    # The job's browse path should extend the flow's browse path with the job name
    expected_job_path = [container.urn, flow.urn]
    assert job.browse_path == expected_job_path

    # Use golden file for verification
    assert_entity_golden(job, GOLDEN_DIR / "test_datajob_browse_path_golden.json")


def test_datajob_browse_path_with_containers() -> None:
    # Create a container
    container1 = Container(
        container_key=ContainerKey(
            platform="airflow", name="my_container1", instance="my_instance"
        ),
        display_name="My Container",
    )

    container2 = Container(
        container_key=ContainerKey(
            platform="airflow", name="my_container2", instance="my_instance"
        ),
        display_name="My Container",
        parent_container=container1,
    )

    # Create a dataflow with the container
    flow = DataFlow(
        platform="airflow",
        name="example_dag",
        parent_container=container2,
    )

    # Create a datajob with the flow
    job = DataJob(
        flow=flow,
        name="example_task",
    )

    # Check that parent and browse paths are set correctly
    assert flow.parent_container == container2.urn
    assert flow.browse_path == [container1.urn, container2.urn]
    assert job.browse_path == [container1.urn, container2.urn, flow.urn]

    assert_entity_golden(
        job, GOLDEN_DIR / "test_datajob_browse_path_with_containers_golden.json"
    )


def test_datajob_inlets_outlets() -> None:
    # Create a dataflow first
    flow = DataFlow(
        platform="airflow",
        name="example_dag",
    )

    # Create a datajob with the flow
    job = DataJob(
        flow=flow,
        name="example_task",
        inlets=[
            "urn:li:dataset:(urn:li:dataPlatform:airflow,example_dataset1,PROD)",
            "urn:li:dataset:(urn:li:dataPlatform:airflow,example_dataset2,PROD)",
        ],
        outlets=["urn:li:dataset:(urn:li:dataPlatform:airflow,example_dataset3,PROD)"],
    )

    assert job.inlets == [
        DatasetUrn.from_string(
            "urn:li:dataset:(urn:li:dataPlatform:airflow,example_dataset1,PROD)"
        ),
        DatasetUrn.from_string(
            "urn:li:dataset:(urn:li:dataPlatform:airflow,example_dataset2,PROD)"
        ),
    ]
    assert job.outlets == [
        DatasetUrn.from_string(
            "urn:li:dataset:(urn:li:dataPlatform:airflow,example_dataset3,PROD)"
        ),
    ]

    assert_entity_golden(job, GOLDEN_DIR / "test_datajob_inlets_outlets_golden.json")


def test_datajob_invalid_inlets_outlets() -> None:
    # Create a dataflow first
    flow = DataFlow(
        platform="airflow",
        name="example_dag",
    )

    # Create a datajob with the flow
    job = DataJob(
        flow=flow,
        name="example_task",
    )

    with pytest.raises(InvalidUrnError):
        job.set_inlets(
            ["urn:li:dataJob:(urn:li:dataFlow:(airflow,example_dag,PROD),example_task)"]
        )

    with pytest.raises(InvalidUrnError):
        job.set_outlets(
            ["urn:li:datajob:(urn:li:dataFlow:(airflow,example_dag,PROD),example_task)"]
        )


def test_datajob_with_non_prod_env() -> None:
    """Test that DataJob correctly handles non-PROD environments (issue #15381)."""
    # Test with valid non-PROD env
    flow_urn_dev = DataFlowUrn(
        orchestrator="airflow", flow_id="test_dag", cluster="DEV"
    )
    job_dev = DataJob(name="test_task", flow_urn=flow_urn_dev)

    # Verify URN contains DEV (not PROD)
    assert "DEV" in str(job_dev.urn)
    assert "PROD" not in str(job_dev.urn)
    assert job_dev.flow_urn.cluster == "DEV"
    assert job_dev.env == "DEV"

    # Test with invalid env type (should not crash, env should be None)
    flow_urn_invalid = DataFlowUrn(
        orchestrator="airflow", flow_id="test_dag", cluster="TESTING"
    )
    job_invalid = DataJob(name="test_task", flow_urn=flow_urn_invalid)

    # Verify URN contains TESTING (preserved), but env property is None
    assert "TESTING" in str(job_invalid.urn)
    assert job_invalid.flow_urn.cluster == "TESTING"
    assert job_invalid.env is None  # Invalid env type returns None

    # Test with flow parameter and non-PROD env
    flow_qa = DataFlow(platform="airflow", name="test_dag", env="QA")
    job_qa = DataJob(name="test_task", flow=flow_qa)

    assert "QA" in str(job_qa.urn)
    assert job_qa.env == "QA"


def test_datajob_lowercase_cluster_normalized_in_aspect() -> None:
    """Lowercase cluster (Airflow default 'prod') is preserved in the URN but uppercased
    in the DataJobInfo aspect, which requires a FabricType enum value."""
    flow = DataFlow(platform="airflow", name="dag", env="prod")
    job = DataJob(flow=flow, name="task")

    # URN identity must keep the original lowercase cluster.
    assert flow.urn.cluster == "prod"
    assert "prod" in str(job.urn)
    assert "PROD" not in str(job.urn)
    # Aspect env must be uppercase for the Environment search filter.
    assert job.env == "PROD"


def test_datajob_new_from_graph_preserves_cluster() -> None:
    """_new_from_graph must reconstruct the DataJob (and its embedded DataFlow URN) with
    the exact cluster from the URN — not silently replace it with DEFAULT_ENV."""
    # Simulate an Airflow-created entity: flow URN cluster is lowercase "prod".
    job_urn = DataJobUrn.from_string(
        "urn:li:dataJob:(urn:li:dataFlow:(airflow,dag_name,prod),task_name)"
    )
    aspects: models.AspectBag = {
        "dataJobInfo": models.DataJobInfoClass(
            name="task_name",
            type=models.AzkabanJobTypeClass.COMMAND,
            env="PROD",  # stored uppercase in the aspect
        ),
    }
    job = DataJob._new_from_graph(job_urn, aspects)

    # The embedded flow URN must keep "prod", not be promoted to "PROD".
    assert job.flow_urn.cluster == "prod"
    assert "prod" in str(job.urn)
    assert "PROD" not in str(job.urn)
    # Aspect env comes from the graph (already uppercase).
    assert job.env == "PROD"


def test_datajob_set_inlets_outlets_replaces() -> None:
    old = DatasetUrn("snowflake", "db.old")
    new = DatasetUrn("snowflake", "db.new")
    job = DataJob(
        flow=DataFlow(platform="airflow", name="dag"),
        name="task",
        inlets=[old],
        outlets=[old],
    )

    job.set_inlets([new, new])
    job.set_outlets([new, new])

    assert job.inlets == [new]
    assert job.outlets == [new]


def test_datajob_add_remove_inlet_outlet() -> None:
    a = DatasetUrn("snowflake", "db.a")
    b = DatasetUrn("snowflake", "db.b")
    job = DataJob(
        flow=DataFlow(platform="airflow", name="dag"),
        name="task",
        inlets=[a],
        outlets=[a],
    )

    job.add_inlet(b)
    job.add_inlet(b)
    job.add_outlet(b)
    job.remove_outlet(a)

    assert job.inlets == [a, b]
    assert job.outlets == [b]


def test_datajob_set_fine_grained_lineages_replaces() -> None:
    def lineage(column: str) -> models.FineGrainedLineageClass:
        return models.FineGrainedLineageClass(
            upstreamType=models.FineGrainedLineageUpstreamTypeClass.FIELD_SET,
            downstreamType=models.FineGrainedLineageDownstreamTypeClass.FIELD,
            upstreams=[
                f"urn:li:schemaField:({DatasetUrn('snowflake', 'db.a')},{column})"
            ],
        )

    job = DataJob(
        flow=DataFlow(platform="airflow", name="dag"),
        name="task",
        fine_grained_lineages=[lineage("old")],
    )

    job.set_fine_grained_lineages([lineage("new"), lineage("new")])
    assert job.fine_grained_lineages == [lineage("new")]

    job.add_fine_grained_lineage(lineage("other"))
    job.add_fine_grained_lineage(lineage("other"))
    assert job.fine_grained_lineages == [lineage("new"), lineage("other")]


def _bare_job() -> DataJob:
    return DataJob(flow=DataFlow(platform="airflow", name="dag"), name="task")


def _emitted_aspect_names(job: DataJob) -> Set[Optional[str]]:
    return {mcp.aspectName for mcp in job.as_mcps()}


@pytest.mark.parametrize(
    "mutate",
    [
        lambda job: job.remove_inlet(DatasetUrn("snowflake", "db.a")),
        lambda job: job.remove_outlet(DatasetUrn("snowflake", "db.a")),
        lambda job: job.set_inlets([]),
        lambda job: job.set_outlets([]),
        lambda job: job.set_fine_grained_lineages([]),
    ],
    ids=["remove_inlet", "remove_outlet", "set_inlets", "set_outlets", "set_fgl"],
)
def test_datajob_no_op_without_aspect_emits_no_inputoutput(
    mutate: Callable[[DataJob], None],
) -> None:
    # An empty dataJobInputOutput would clear every server-side inlet and
    # outlet when the job is upserted.
    job = _bare_job()
    mutate(job)
    assert "dataJobInputOutput" not in _emitted_aspect_names(job)


def test_datajob_reading_inlets_outlets_emits_no_inputoutput() -> None:
    job = _bare_job()
    # Unset reads as None, so it can be told apart from an explicit [].
    assert job.inlets is None
    assert job.outlets is None
    assert "dataJobInputOutput" not in _emitted_aspect_names(job)


def test_datajob_set_inlets_rejects_bad_input_atomically() -> None:
    a = DatasetUrn("snowflake", "db.a")
    job = DataJob(
        flow=DataFlow(platform="airflow", name="dag"), name="task", inlets=[a]
    )
    with pytest.raises(InvalidUrnError):
        job.set_inlets([DatasetUrn("snowflake", "db.b"), "not-an-urn"])
    assert job.inlets == [a]


def test_datajob_add_fine_grained_lineage_without_aspect() -> None:
    lineage = models.FineGrainedLineageClass(
        upstreamType=models.FineGrainedLineageUpstreamTypeClass.FIELD_SET,
        downstreamType=models.FineGrainedLineageDownstreamTypeClass.FIELD,
        upstreams=[f"urn:li:schemaField:({DatasetUrn('snowflake', 'db.a')},col_a)"],
    )
    job = _bare_job()
    job.add_fine_grained_lineage(lineage)

    aspect = job._get_datajob_inputoutput_props()
    assert aspect is not None
    assert aspect.fineGrainedLineages == [lineage]
    assert aspect.inputDatasets == [] and aspect.outputDatasets == []
