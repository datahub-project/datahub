import json
from datetime import datetime, timezone
from typing import Dict, List, Union
from unittest.mock import patch

from datahub.api.entities.platformresource.platform_resource import (
    PlatformResource,
    PlatformResourceKey,
)
from datahub.ingestion.graph.client import DatahubClientConfig, DataHubGraph
from datahub.ingestion.source.redshift.config import RedshiftConfig
from datahub.ingestion.source.redshift.datashares import (
    InboundDatashare,
    OutboundDatashare,
    OutboundSharePlatformResource,
    RedshiftDatasharesHelper,
    RedshiftTable,
    RedshiftView,
)
from datahub.ingestion.source.redshift.redshift_schema import (
    PartialInboundDatashare,
    RedshiftDatabase,
)
from datahub.ingestion.source.redshift.report import RedshiftReport
from datahub.metadata.schema_classes import (
    PlatformResourceInfoClass,
    SerializedValueClass,
    SerializedValueContentTypeClass,
)
from datahub.sql_parsing.sql_parsing_aggregator import KnownLineageMapping


def get_redshift_config():
    return RedshiftConfig(
        host_port="localhost:5439",
        database="XXXXXXX",
        username="XXXXXXXXX",
        password="XXXX_password",
        platform_instance="consumer_instance",
    )


def get_datahub_graph():
    """
    Mock DataHubGraph instance for testing purposes.
    """
    graph = DataHubGraph(DatahubClientConfig(server="xxxx"))
    return graph


class TestDatasharesHelper:
    def test_generate_lineage_success(self):
        """
        Test generate_lineage method when share and graph exist, resources are found,
        and upstream namespace and database are successfully identified.
        """
        # Setup
        config = get_redshift_config()
        report = RedshiftReport()
        graph = get_datahub_graph()
        helper = RedshiftDatasharesHelper(config, report, graph)

        # Mock input data
        share = InboundDatashare(
            producer_namespace="producer_namespace",
            share_name="test_share",
            consumer_database="consumer_db",
        )
        tables: Dict[str, List[Union[RedshiftTable, RedshiftView]]] = {
            "schema1": [
                RedshiftTable(name="table1", comment=None, created=None),
                RedshiftTable(name="table2", comment=None, created=None),
            ],
            "schema2": [RedshiftTable(name="table3", comment=None, created=None)],
        }

        # Mock PlatformResource.search_by_key
        def mock_search_by_key(*args, **kwargs):
            resource = PlatformResource.create(
                key=PlatformResourceKey(
                    platform="redshift",
                    platform_instance="producer_instance",
                    resource_type="OUTBOUND_DATASHARE",
                    primary_key="producer_namespace.some_share",
                ),
                value=OutboundSharePlatformResource(
                    namespace="producer_namespace",
                    platform_instance="producer_instance",
                    env="PROD",
                    source_database="producer_db",
                    share_name="test_share",
                ),
            )

            return [resource]

        with patch.object(PlatformResource, "search_by_key") as mocked_method:
            mocked_method.side_effect = mock_search_by_key
            result = list(helper.generate_lineage(share, tables))
        # Assert
        assert len(result) == 3
        expected_mappings = [
            KnownLineageMapping(
                upstream_urn="urn:li:dataset:(urn:li:dataPlatform:redshift,producer_instance.producer_db.schema1.table1,PROD)",
                downstream_urn="urn:li:dataset:(urn:li:dataPlatform:redshift,consumer_instance.consumer_db.schema1.table1,PROD)",
            ),
            KnownLineageMapping(
                upstream_urn="urn:li:dataset:(urn:li:dataPlatform:redshift,producer_instance.producer_db.schema1.table2,PROD)",
                downstream_urn="urn:li:dataset:(urn:li:dataPlatform:redshift,consumer_instance.consumer_db.schema1.table2,PROD)",
            ),
            KnownLineageMapping(
                upstream_urn="urn:li:dataset:(urn:li:dataPlatform:redshift,producer_instance.producer_db.schema2.table3,PROD)",
                downstream_urn="urn:li:dataset:(urn:li:dataPlatform:redshift,consumer_instance.consumer_db.schema2.table3,PROD)",
            ),
        ]
        assert result == expected_mappings

    def test_generate_lineage_success_partial_inbound_share(self):
        """
        Test generate_lineage method when share and graph exist, resources are found,
        and upstream namespace and database are successfully identified.
        """
        # Setup
        config = get_redshift_config()
        report = RedshiftReport()
        graph = get_datahub_graph()
        helper = RedshiftDatasharesHelper(config, report, graph)

        # Mock input data
        share = PartialInboundDatashare(
            producer_namespace_prefix="producer_na",
            share_name="test_share",
            consumer_database="consumer_db",
        )
        tables: Dict[str, List[Union[RedshiftTable, RedshiftView]]] = {
            "schema1": [
                RedshiftTable(name="table1", comment=None, created=None),
                RedshiftTable(name="table2", comment=None, created=None),
            ],
            "schema2": [RedshiftTable(name="table3", comment=None, created=None)],
        }

        # Mock PlatformResource.search_by_key
        def mock_search_by_filters(*args, **kwargs):
            resource = PlatformResource.create(
                key=PlatformResourceKey(
                    platform="redshift",
                    platform_instance="producer_instance",
                    resource_type="OUTBOUND_DATASHARE",
                    primary_key="producer_namespace.some_share",
                ),
                value=OutboundSharePlatformResource(
                    namespace="producer_namespace",
                    platform_instance="producer_instance",
                    env="PROD",
                    source_database="producer_db",
                    share_name="test_share",
                ),
            )

            return [resource]

        with patch.object(PlatformResource, "search_by_filters") as mocked_method:
            mocked_method.side_effect = mock_search_by_filters
            result = list(helper.generate_lineage(share, tables))
        # Assert
        assert len(result) == 3
        expected_mappings = [
            KnownLineageMapping(
                upstream_urn="urn:li:dataset:(urn:li:dataPlatform:redshift,producer_instance.producer_db.schema1.table1,PROD)",
                downstream_urn="urn:li:dataset:(urn:li:dataPlatform:redshift,consumer_instance.consumer_db.schema1.table1,PROD)",
            ),
            KnownLineageMapping(
                upstream_urn="urn:li:dataset:(urn:li:dataPlatform:redshift,producer_instance.producer_db.schema1.table2,PROD)",
                downstream_urn="urn:li:dataset:(urn:li:dataPlatform:redshift,consumer_instance.consumer_db.schema1.table2,PROD)",
            ),
            KnownLineageMapping(
                upstream_urn="urn:li:dataset:(urn:li:dataPlatform:redshift,producer_instance.producer_db.schema2.table3,PROD)",
                downstream_urn="urn:li:dataset:(urn:li:dataPlatform:redshift,consumer_instance.consumer_db.schema2.table3,PROD)",
            ),
        ]
        assert result == expected_mappings

    def test_generate_lineage_missing_graph_reports_warning(self):
        """
        Test generate_lineage when share is provided but graph is not available.

        This test verifies that the method correctly handles the case where an InboundDatashare
        is provided, but the DataHubGraph is not available. It should set the
        self.is_shared_database flag to True and log a warning about missing upstream lineage.
        """
        # Setup
        config = get_redshift_config()
        report = RedshiftReport()
        graph = None
        helper = RedshiftDatasharesHelper(config, report, graph)

        share = InboundDatashare(
            producer_namespace="test_namespace",
            share_name="test_share",
            consumer_database="test_db",
        )
        tables: Dict[str, List[Union[RedshiftTable, RedshiftView]]] = {}

        # Execute
        list(helper.generate_lineage(share, tables))

        # Assert
        assert len(report.warnings) == 1

        assert (
            list(report.warnings)[0].title
            == "Upstream lineage of inbound datashare will be missing"
        )
        assert "Missing datahub graph" in list(report.warnings)[0].message

    def test_generate_lineage_missing_producer_platform_resource(self):
        """
        Test generate_lineage when share is provided, graph exists, but no resources are found.

        This test verifies that the method handles the case where an inbound datashare is provided,
        the DataHubGraph is available, but no platform resources are found for the producer namespace.
        It should result in a warning being reported and no lineage mappings being generated.
        """
        # Setup
        config = get_redshift_config()
        report = RedshiftReport()
        graph = get_datahub_graph()
        helper = RedshiftDatasharesHelper(config, report, graph)

        # Create a mock InboundDatashare
        share = InboundDatashare(
            share_name="test_share",
            producer_namespace="test_namespace",
            consumer_database="test_db",
        )

        # Create mock tables
        tables: Dict[str, List[Union[RedshiftTable, RedshiftView]]] = {
            "schema1": [RedshiftTable(name="table1", created=None, comment=None)]
        }

        # Mock the PlatformResource.search_by_key to return an empty list
        with patch.object(PlatformResource, "search_by_key") as mocked_method:
            mocked_method.return_value = []
            result = list(helper.generate_lineage(share, tables))

        # Assertions
        assert len(result) == 0, "No lineage mappings should be generated"
        assert len(report.infos) == 1
        assert (
            list(report.infos)[0].title
            == "Upstream lineage of inbound datashare will be missing"
        )
        assert "Missing platform resource" in list(report.infos)[0].message

    def test_generate_lineage_malformed_share_platform_resource(self):
        """
        Test generate_lineage method when share and graph exist, resources are found,
        but upstream_share is None due to error in parsing resource info.

        This test verifies that the method handles the case where the upstream namespace is found,
        but we failed to parse the value.
        It should result in a warning being reported and no lineage mappings being generated.
        """
        # Setup
        config = get_redshift_config()
        report = RedshiftReport()
        graph = get_datahub_graph()
        helper = RedshiftDatasharesHelper(config, report, graph)

        share = InboundDatashare(
            producer_namespace="produer_namespace",
            share_name="test_share",
            consumer_database="consumer_db",
        )
        tables: Dict[str, List[Union[RedshiftTable, RedshiftView]]] = {
            "schema1": [RedshiftTable(name="table1", comment=None, created=None)]
        }

        # Mock PlatformResource.search_by_key to return a resource
        def mock_search_by_key(*args, **kwargs):
            resource = PlatformResource.create(
                key=PlatformResourceKey(
                    platform="redshift",
                    platform_instance="producer_instance",
                    resource_type="OUTBOUND_DATASHARE",
                    primary_key="producer_namespace.some_share",
                ),
                value={
                    "namespace": "producer_namespace",
                    "platform_instance": "producer_instance",
                    "env": "PROD",
                    "outbound_share_name_to_source_database": {},  # Empty dict to simulate missing share
                },
            )

            return [resource]

        with patch.object(PlatformResource, "search_by_key") as mocked_method:
            mocked_method.side_effect = mock_search_by_key
            result = list(helper.generate_lineage(share, tables))

        assert len(result) == 0
        warning_messages = [w.message for w in report.warnings]
        assert any(
            "Failed to parse platform resource for outbound datashare" in m
            for m in warning_messages
        )
        assert any(
            "Could not parse any matching OUTBOUND_DATASHARE PlatformResource" in m
            for m in warning_messages
        )

    def test_generate_lineage_prefers_resource_with_platform_instance(self):
        config = get_redshift_config()
        report = RedshiftReport()
        graph = get_datahub_graph()
        helper = RedshiftDatasharesHelper(config, report, graph)

        share = PartialInboundDatashare(
            producer_namespace_prefix="producer-ns-",
            share_name="my_share",
            consumer_database="consumer_db",
        )
        tables: Dict[str, List[Union[RedshiftTable, RedshiftView]]] = {
            "schema1": [RedshiftTable(name="table1", comment=None, created=None)],
        }

        def mock_search_by_filters(*args, **kwargs):
            stale = PlatformResource.create(
                key=PlatformResourceKey(
                    platform="redshift",
                    platform_instance=None,
                    resource_type="OUTBOUND_DATASHARE",
                    primary_key="producer-ns-1.my_share",
                ),
                value=OutboundSharePlatformResource(
                    namespace="producer-ns-1",
                    platform_instance=None,
                    env="PROD",
                    source_database="producer_db",
                    share_name="my_share",
                ),
            )
            current = PlatformResource.create(
                key=PlatformResourceKey(
                    platform="redshift",
                    platform_instance="producer_instance",
                    resource_type="OUTBOUND_DATASHARE",
                    primary_key="producer-ns-1.my_share",
                ),
                value=OutboundSharePlatformResource(
                    namespace="producer-ns-1",
                    platform_instance="producer_instance",
                    env="PROD",
                    source_database="producer_db",
                    share_name="my_share",
                ),
            )
            return [stale, current]

        with patch.object(PlatformResource, "search_by_filters") as mocked_method:
            mocked_method.side_effect = mock_search_by_filters
            result = list(helper.generate_lineage(share, tables))

        assert len(result) == 1
        assert result[0] == KnownLineageMapping(
            upstream_urn=(
                "urn:li:dataset:(urn:li:dataPlatform:redshift,"
                "producer_instance.producer_db.schema1.table1,PROD)"
            ),
            downstream_urn=(
                "urn:li:dataset:(urn:li:dataPlatform:redshift,"
                "consumer_instance.consumer_db.schema1.table1,PROD)"
            ),
        )

    def test_generate_lineage_falls_back_when_only_legacy_resource(self):
        config = get_redshift_config()
        report = RedshiftReport()
        graph = get_datahub_graph()
        helper = RedshiftDatasharesHelper(config, report, graph)

        share = PartialInboundDatashare(
            producer_namespace_prefix="ns-",
            share_name="legacy_share",
            consumer_database="c",
        )
        tables: Dict[str, List[Union[RedshiftTable, RedshiftView]]] = {
            "s": [RedshiftTable(name="t", comment=None, created=None)],
        }

        def mock_search_by_filters(*args, **kwargs):
            return [
                PlatformResource.create(
                    key=PlatformResourceKey(
                        platform="redshift",
                        platform_instance=None,
                        resource_type="OUTBOUND_DATASHARE",
                        primary_key="ns-1.legacy_share",
                    ),
                    value=OutboundSharePlatformResource(
                        namespace="ns-1",
                        platform_instance=None,
                        env="PROD",
                        source_database="src_db",
                        share_name="legacy_share",
                    ),
                )
            ]

        with patch.object(PlatformResource, "search_by_filters") as mocked_method:
            mocked_method.side_effect = mock_search_by_filters
            result = list(helper.generate_lineage(share, tables))

        assert len(result) == 1
        assert result[0].upstream_urn == (
            "urn:li:dataset:(urn:li:dataPlatform:redshift,src_db.s.t,PROD)"
        )

    def test_generate_lineage_shared_database_with_no_tables(self):
        """
        Test generate_lineage with valid share but empty tables dictionary.
        """
        config = get_redshift_config()
        report = RedshiftReport()
        graph = get_datahub_graph()  # Mock or actual instance
        helper = RedshiftDatasharesHelper(config, report, graph)

        share = InboundDatashare(
            producer_namespace="producer_namespace",
            consumer_database="db",
            share_name="share",
        )
        tables: Dict[str, List[Union[RedshiftTable, RedshiftView]]] = {}

        with patch.object(PlatformResource, "search_by_key") as mocked_method:
            mocked_method.return_value = []
            result = list(helper.generate_lineage(share, tables))

        assert len(result) == 0

    def test_to_platform_resource_success(self):
        """
        Test the to_platform_resource method when shares list is not empty.

        This test verifies that the method correctly processes a non-empty list of OutboundDatashare objects,
        generates the appropriate PlatformResource, and yields the expected MetadataChangeProposalWrapper objects.
        It also checks that the outbound_shares_count in the report is set correctly.
        """
        # Setup
        config = RedshiftConfig(
            host_port="test_host",
            database="test_db",
            username="test_user",
            password="test_pass",
            platform_instance="test_instance",
        )
        report = RedshiftReport()
        helper = RedshiftDatasharesHelper(config, report, None)

        # Create test data
        shares = [
            OutboundDatashare(
                producer_namespace="test_namespace",
                share_name="share1",
                source_database="db1",
            ),
            OutboundDatashare(
                producer_namespace="test_namespace",
                share_name="share2",
                source_database="db2",
            ),
        ]

        # Execute the method
        result = list(helper.to_platform_resource(shares))

        # Assertions
        assert len(result) > 0, (
            "Expected at least one MetadataChangeProposalWrapper to be yielded"
        )
        assert report.outbound_shares_count == 2, (
            "Expected outbound_shares_count to be 2"
        )

        # Select by aspect: dataPlatformInstance is emitted ahead of each info aspect.
        info_mcps = [m for m in result if m.aspectName == "platformResourceInfo"]
        first_mcp = info_mcps[0]
        assert first_mcp.entityType == "platformResource", (
            "Expected entityType to be platformResource"
        )
        assert first_mcp.aspectName == "platformResourceInfo", (
            "Expected aspectName to be platformResourceInfo"
        )

        info = first_mcp.aspect
        assert isinstance(info, PlatformResourceInfoClass)

        assert info.resourceType == "OUTBOUND_DATASHARE"
        assert info.primaryKey == "test_namespace.share1"

        assert isinstance(info.value, SerializedValueClass)
        assert info.value.contentType == SerializedValueContentTypeClass.JSON
        blob1 = json.loads(info.value.blob)
        assert blob1["namespace"] == "test_namespace"
        assert blob1["platform_instance"] == "test_instance"
        assert blob1["env"] == "PROD"
        assert blob1["source_database"] == "db1"
        assert blob1["share_name"] == "share1"
        assert "ingested_at" in blob1
        # Python 3.10 fromisoformat doesn't accept 'Z'; replace before parsing.
        datetime.fromisoformat(blob1["ingested_at"].replace("Z", "+00:00"))

        fourth_mcp = info_mcps[1]
        assert fourth_mcp.entityType == "platformResource", (
            "Expected entityType to be platformResource"
        )
        assert fourth_mcp.aspectName == "platformResourceInfo", (
            "Expected aspectName to be platformResourceInfo"
        )

        info = fourth_mcp.aspect
        assert isinstance(info, PlatformResourceInfoClass)

        assert info.resourceType == "OUTBOUND_DATASHARE"
        assert info.primaryKey == "test_namespace.share2"

        assert isinstance(info.value, SerializedValueClass)
        assert info.value.contentType == SerializedValueContentTypeClass.JSON
        blob4 = json.loads(info.value.blob)
        assert blob4["namespace"] == "test_namespace"
        assert blob4["platform_instance"] == "test_instance"
        assert blob4["env"] == "PROD"
        assert blob4["source_database"] == "db2"
        assert blob4["share_name"] == "share2"
        assert "ingested_at" in blob4
        # Python 3.10 fromisoformat doesn't accept 'Z'; replace before parsing.
        datetime.fromisoformat(blob4["ingested_at"].replace("Z", "+00:00"))

    def test_to_platform_resource_edge_case_single_share(self):
        """
        Test the to_platform_resource method with a single share.
        This edge case should still produce a valid result.
        """
        config = get_redshift_config()
        report = RedshiftReport()
        helper = RedshiftDatasharesHelper(config, report, None)

        share = OutboundDatashare(
            producer_namespace="test", share_name="share1", source_database="db1"
        )

        result = list(helper.to_platform_resource([share]))

        assert len(result) > 0
        assert report.outbound_shares_count == 1

    def test_to_platform_resource_empty_input(self):
        """
        Test the to_platform_resource method with an empty list of shares.
        This should set the outbound_shares_count to 0 and return an empty iterable.
        """
        config = get_redshift_config()
        report = RedshiftReport()
        helper = RedshiftDatasharesHelper(config, report, None)

        result = list(helper.to_platform_resource([]))

        assert len(result) == 0
        assert report.outbound_shares_count == 0

    def test_to_platform_resource_exception_handling(self):
        """
        Test the exception handling in the to_platform_resource method.
        This should catch the exception and add a warning to the report.
        """
        config = get_redshift_config()
        report = RedshiftReport()
        helper = RedshiftDatasharesHelper(config, report, None)

        # Create a share with invalid data to trigger an exception
        invalid_share = OutboundDatashare(
            producer_namespace=None,  # type:ignore
            share_name="x",
            source_database="y",
        )

        list(helper.to_platform_resource([invalid_share]))

        assert len(report.warnings) == 1
        assert (
            list(report.warnings)[0].title
            == "Downstream lineage to outbound datashare may not work"
        )

    def test_generate_lineage_prefers_most_recently_ingested_resource(self):
        config = get_redshift_config()
        report = RedshiftReport()
        graph = get_datahub_graph()
        helper = RedshiftDatasharesHelper(config, report, graph)

        share = PartialInboundDatashare(
            producer_namespace_prefix="ns-",
            share_name="my_share",
            consumer_database="consumer_db",
        )
        tables: Dict[str, List[Union[RedshiftTable, RedshiftView]]] = {
            "s": [RedshiftTable(name="t", comment=None, created=None)],
        }

        older = datetime(2025, 1, 1, tzinfo=timezone.utc)
        newer = datetime(2026, 1, 1, tzinfo=timezone.utc)

        def mock_search_by_filters(*args, **kwargs):
            return [
                PlatformResource.create(
                    key=PlatformResourceKey(
                        platform="redshift",
                        platform_instance="old_instance",
                        resource_type="OUTBOUND_DATASHARE",
                        primary_key="ns-1.my_share",
                    ),
                    value=OutboundSharePlatformResource(
                        namespace="ns-1",
                        platform_instance="old_instance",
                        env="PROD",
                        source_database="src_old",
                        share_name="my_share",
                        ingested_at=older,
                    ),
                ),
                PlatformResource.create(
                    key=PlatformResourceKey(
                        platform="redshift",
                        platform_instance="new_instance",
                        resource_type="OUTBOUND_DATASHARE",
                        primary_key="ns-1.my_share",
                    ),
                    value=OutboundSharePlatformResource(
                        namespace="ns-1",
                        platform_instance="new_instance",
                        env="STG",
                        source_database="src_new",
                        share_name="my_share",
                        ingested_at=newer,
                    ),
                ),
            ]

        with patch.object(PlatformResource, "search_by_filters") as mocked:
            mocked.side_effect = mock_search_by_filters
            result = list(helper.generate_lineage(share, tables))

        assert len(result) == 1
        assert result[0].upstream_urn == (
            "urn:li:dataset:(urn:li:dataPlatform:redshift,new_instance.src_new.s.t,STG)"
        )
        assert len(report.warnings) == 1
        assert (
            list(report.warnings)[0].title
            == "Multiple matching outbound datashare PlatformResources"
        )

    def test_generate_lineage_modern_resource_beats_legacy_resource(self):
        config = get_redshift_config()
        report = RedshiftReport()
        graph = get_datahub_graph()
        helper = RedshiftDatasharesHelper(config, report, graph)

        share = PartialInboundDatashare(
            producer_namespace_prefix="ns-",
            share_name="my_share",
            consumer_database="consumer_db",
        )
        tables: Dict[str, List[Union[RedshiftTable, RedshiftView]]] = {
            "s": [RedshiftTable(name="t", comment=None, created=None)],
        }

        ingestion_ts = datetime(2026, 1, 1, tzinfo=timezone.utc)

        def mock_search_by_filters(*args, **kwargs):
            return [
                PlatformResource.create(
                    key=PlatformResourceKey(
                        platform="redshift",
                        platform_instance=None,
                        resource_type="OUTBOUND_DATASHARE",
                        primary_key="ns-1.my_share",
                    ),
                    value=OutboundSharePlatformResource(
                        namespace="ns-1",
                        platform_instance=None,
                        env="PROD",
                        source_database="src_legacy",
                        share_name="my_share",
                    ),
                ),
                PlatformResource.create(
                    key=PlatformResourceKey(
                        platform="redshift",
                        platform_instance="new_instance",
                        resource_type="OUTBOUND_DATASHARE",
                        primary_key="ns-1.my_share",
                    ),
                    value=OutboundSharePlatformResource(
                        namespace="ns-1",
                        platform_instance="new_instance",
                        env="STG",
                        source_database="src_new",
                        share_name="my_share",
                        ingested_at=ingestion_ts,
                    ),
                ),
            ]

        with patch.object(PlatformResource, "search_by_filters") as mocked:
            mocked.side_effect = mock_search_by_filters
            result = list(helper.generate_lineage(share, tables))

        assert len(result) == 1
        assert result[0].upstream_urn == (
            "urn:li:dataset:(urn:li:dataPlatform:redshift,new_instance.src_new.s.t,STG)"
        )
        assert len(report.warnings) == 1
        assert (
            list(report.warnings)[0].title
            == "Multiple matching outbound datashare PlatformResources"
        )

    def test_database_get_inbound_datashare_success(self):
        db = RedshiftDatabase(
            name="db",
            type="shared",
            options='{"datashare_name":"xxx","datashare_producer_account":"1234","datashare_producer_namespace":"yyy"}',
        )

        assert db.get_inbound_share() == InboundDatashare(
            share_name="xxx",
            producer_namespace="yyy",
            consumer_database="db",
        )

    def test_database_get_partial_inbound_datashare_success(self):
        db = RedshiftDatabase(
            name="db",
            type="shared",
            options='{"datashare_name":"xxx","datashare_producer_account":"1234","datashare_producer_namespace":"yy',
        )

        assert db.get_inbound_share() == PartialInboundDatashare(
            share_name="xxx",
            producer_namespace_prefix="yy",
            consumer_database="db",
        )

    def test_database_no_inbound_datashare(self):
        db = RedshiftDatabase(
            name="db",
            type="local",
            options=None,
        )

        assert db.get_inbound_share() is None

    def test_shared_database_no_inbound_datashare(self):
        db = RedshiftDatabase(
            name="db",
            type="shared",
            options=None,
        )

        assert db.get_inbound_share() is None

    def test_outbound_share_naive_ingested_at_coerced_to_utc(self):
        naive_dt = datetime(2026, 1, 1, 12, 0, 0)
        resource = OutboundSharePlatformResource(
            namespace="ns",
            env="PROD",
            source_database="db",
            share_name="share",
            ingested_at=naive_dt,
        )
        assert resource.ingested_at is not None
        assert resource.ingested_at.tzinfo is not None
        assert resource.ingested_at == naive_dt.replace(tzinfo=timezone.utc)
