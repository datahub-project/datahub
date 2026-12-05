"""Smoke tests for the demo-data source and `datahub datapack` CLI.

Tests run against a live DataHub instance and verify:
  1. `datahub datapack list` returns registry packs
  2. `datahub datapack load` of an isolation pack ingests a dataset test_e2e does not use
  3. `datahub datapack unload` of that pack removes only that dataset
  4. demo-data source with showcase-ecommerce loads rich metadata
  5. a structured property reloaded after a hard unload is renamed, because
     the search index keeps the deleted property's field
"""

import json
import logging
from pathlib import Path
from typing import Dict, List

import pytest

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import EmitMode
from datahub.ingestion.graph.client import DataHubGraph
from datahub.metadata.schema_classes import (
    StatusClass,
    StructuredPropertiesClass,
    StructuredPropertyDefinitionClass,
)
from tests.e2e.utils import (
    execute_graphql,
    materialize_with_unique_name,
    run_datahub_cmd,
    unique_suffix,
    with_test_retry,
)
from utilities.consistency_utils import wait_for_writes_to_sync
from utilities.domains import Domain

logger = logging.getLogger(__name__)

pytestmark = pytest.mark.domain(Domain.INGESTION)

# Not present in bootstrap_mce.json. The token is only the dataset key, so a
# run-unique rewrite does not touch the description.
_ISOLATION_PACK_FILE = Path(__file__).parent / "isolation_probe.json"
_ISOLATION_NAME = "isolation_probe"

# Showcase pack definitions file sets status.removed=false then propertyDefinition.
# After datapack unload (rollback), these entities are soft-deleted with no definition.
SHOWCASE_STRUCTURED_PROPERTY_URNS: List[str] = [
    "urn:li:structuredProperty:showcase.retentionPeriod",
    "urn:li:structuredProperty:showcase.dataFreshnessSla",
    "urn:li:structuredProperty:showcase.escalationContact",
    "urn:li:structuredProperty:showcase.dataQualityScore",
    "urn:li:structuredProperty:showcase.costCenter",
]


def _datapack_cli_env(auth_session) -> Dict[str, str]:
    return {
        "DATAHUB_GMS_URL": auth_session.gms_url(),
        "DATAHUB_GMS_TOKEN": auth_session.gms_token(),
    }


def _restore_soft_deleted_showcase_structured_properties(
    graph: DataHubGraph,
) -> None:
    """Undelete showcase properties so a subsequent datapack load can upsert definitions.

    Datapack unload soft-deletes via rollback; reload sends status + propertyDefinition
    in one async file, and propertyDefinition validation can run before status commits.
    This helper performs a synchronous status write first when tombstones are present.
    """
    restore_mcps: List[MetadataChangeProposalWrapper] = []
    for urn in SHOWCASE_STRUCTURED_PROPERTY_URNS:
        if not graph.exists(urn):
            continue
        status = graph.get_aspect(urn, StatusClass)
        if status is None or not status.removed:
            continue
        restore_mcps.append(
            MetadataChangeProposalWrapper(
                entityUrn=urn,
                aspect=StatusClass(removed=False),
            )
        )

    if not restore_mcps:
        return

    logger.info(
        "Restoring %d soft-deleted showcase structured properties before datapack load",
        len(restore_mcps),
    )
    graph.emit_mcps(restore_mcps, emit_mode=EmitMode.SYNC_PRIMARY)
    wait_for_writes_to_sync(mcp_only=True)


class TestDatapackCLI:
    """Test the `datahub datapack` CLI commands."""

    @pytest.mark.p0
    def test_datapack_list(self):
        """datahub datapack list returns available packs."""
        result = run_datahub_cmd(["datapack", "list", "--format", "json"])
        assert result.exit_code == 0, f"CLI failed: {result.output}"
        packs = json.loads(result.output)
        assert "bootstrap" in packs
        assert "showcase-ecommerce" in packs

    def test_datapack_info(self):
        """datahub datapack info shows pack details."""
        result = run_datahub_cmd(["datapack", "info", "bootstrap"])
        assert result.exit_code == 0, f"CLI failed: {result.output}"
        assert "bootstrap" in result.output
        assert "verified" in result.output


def _search_dataset_urns(auth_session, query_text: str) -> List[str]:
    query = f"""{{
        search(input: {{type: DATASET, query: "{query_text}", start: 0, count: 10}}) {{
            searchResults {{
                entity {{
                    urn
                }}
            }}
        }}
    }}"""
    res = execute_graphql(auth_session, query)
    return [hit["entity"]["urn"] for hit in res["data"]["search"]["searchResults"]]


class TestDemoDataBootstrap:
    """Load and unload a pack whose URNs are not in bootstrap_mce.json."""

    def test_load_and_unload_isolation_pack(self, auth_session, tmp_path):
        """A run-unique pack is searchable after load and gone after unload."""
        pack_file, unique_name = materialize_with_unique_name(
            str(_ISOLATION_PACK_FILE), _ISOLATION_NAME, tmp_path
        )
        dataset_urn = (
            f"urn:li:dataset:(urn:li:dataPlatform:datapacksmoke,{unique_name},PROD)"
        )
        pack_name = f"datapack-smoke-{unique_name}"
        cli_env = _datapack_cli_env(auth_session)
        unloaded = False

        def _unload() -> None:
            nonlocal unloaded
            result = run_datahub_cmd(
                ["datapack", "unload", pack_name],
                env=cli_env,
            )
            assert result.exit_code == 0, f"CLI failed: {result.output}"
            unloaded = True

        try:
            result = run_datahub_cmd(
                [
                    "datapack",
                    "load",
                    pack_name,
                    "--url",
                    Path(pack_file).resolve().as_uri(),
                    "--trust-custom",
                    "--no-time-shift",
                ],
                env=cli_env,
            )
            assert result.exit_code == 0, f"CLI failed: {result.output}"

            @with_test_retry()
            def _check_loaded() -> None:
                urns = _search_dataset_urns(auth_session, unique_name)
                assert dataset_urn in urns, (
                    f"Expected isolation dataset after loading the pack, got {urns}"
                )

            _check_loaded()
            _unload()

            @with_test_retry()
            def _check_gone() -> None:
                urns = _search_dataset_urns(auth_session, unique_name)
                assert dataset_urn not in urns, (
                    f"Expected isolation dataset to be gone after unload, got {urns}"
                )

            _check_gone()
        finally:
            if not unloaded:
                try:
                    cleanup = run_datahub_cmd(
                        ["datapack", "unload", pack_name],
                        env=cli_env,
                    )
                    if cleanup.exit_code != 0:
                        logger.warning(
                            "cleanup failed for datapack %s: %s",
                            pack_name,
                            cleanup.output,
                        )
                except Exception:
                    logger.warning(
                        "cleanup failed for datapack %s", pack_name, exc_info=True
                    )


class TestShowcaseData:
    """Test loading the showcase-ecommerce data pack.

    This verifies the full datapack pipeline with a larger, richer pack
    that includes lineage, governance, glossary, domains, and data products.
    """

    @pytest.fixture(scope="class", autouse=True)
    def _load_and_cleanup(self, auth_session, openapi_graph_client):
        """Load showcase-ecommerce once for the class; hard-unload after all tests.e2e."""
        cli_env = _datapack_cli_env(auth_session)
        _restore_soft_deleted_showcase_structured_properties(openapi_graph_client)

        logger.info("Loading showcase-ecommerce data pack")
        result = run_datahub_cmd(
            [
                "datapack",
                "load",
                "showcase-ecommerce",
                "--no-time-shift",
            ],
            env=cli_env,
        )
        assert result.exit_code == 0, f"CLI failed: {result.output}"
        yield
        logger.info("Unloading showcase-ecommerce data pack (hard delete)")
        run_datahub_cmd(
            ["datapack", "unload", "showcase-ecommerce", "--hard"],
            env=cli_env,
        )

    def test_showcase_has_datasets(self, auth_session):
        """Showcase pack should contain datasets."""

        @with_test_retry()
        def _check():
            query = """{
                search(input: {type: DATASET, query: "*", start: 0, count: 0}) {
                    total
                }
            }"""
            res = execute_graphql(auth_session, query)
            total = res["data"]["search"]["total"]
            assert total > 10, f"Expected many datasets from showcase pack, got {total}"

        _check()

    def test_showcase_has_dashboards(self, auth_session):
        """Showcase pack should contain dashboards."""

        @with_test_retry()
        def _check():
            query = """{
                search(input: {type: DASHBOARD, query: "*", start: 0, count: 0}) {
                    total
                }
            }"""
            res = execute_graphql(auth_session, query)
            total = res["data"]["search"]["total"]
            assert total > 0, f"Expected dashboards from showcase pack, got {total}"

        _check()

    def test_showcase_has_glossary_terms(self, auth_session):
        """Showcase pack should contain glossary terms."""

        @with_test_retry()
        def _check():
            query = """{
                search(input: {type: GLOSSARY_TERM, query: "*", start: 0, count: 0}) {
                    total
                }
            }"""
            res = execute_graphql(auth_session, query)
            total = res["data"]["search"]["total"]
            assert total > 0, f"Expected glossary terms from showcase pack, got {total}"

        _check()

    def test_showcase_has_structured_properties(self, auth_session):
        """Showcase pack should define structured properties before assignments."""

        @with_test_retry()
        def _check():
            query = """{
                search(
                    input: {
                        type: STRUCTURED_PROPERTY
                        query: "showcase"
                        start: 0
                        count: 0
                    }
                ) {
                    total
                }
            }"""
            res = execute_graphql(auth_session, query)
            total = res["data"]["search"]["total"]
            assert total > 0, f"Expected showcase structured properties, got {total}"

        _check()


def _write_reload_pack(directory: Path, property_id: str, dataset_urn: str) -> Path:
    """A two-file pack: a structured property definition, then an assignment."""
    property_urn = f"urn:li:structuredProperty:{property_id}"
    definitions = [
        {
            "entityType": "structuredProperty",
            "entityUrn": property_urn,
            "changeType": "UPSERT",
            "aspectName": "propertyDefinition",
            "aspect": {
                "json": {
                    "qualifiedName": property_id,
                    "displayName": "Datapack reload probe",
                    "valueType": "urn:li:dataType:datahub.string",
                    "cardinality": "SINGLE",
                    "entityTypes": ["urn:li:entityType:datahub.dataset"],
                }
            },
        }
    ]
    data = [
        {
            "entityType": "dataset",
            "entityUrn": dataset_urn,
            "changeType": "UPSERT",
            "aspectName": "structuredProperties",
            "aspect": {
                "json": {
                    "properties": [
                        {"propertyUrn": property_urn, "values": [{"string": "a"}]}
                    ]
                }
            },
        }
    ]
    index = {
        "files": [
            {"path": "02-definitions.json", "wait_for_completion": True},
            "03-data.json",
        ]
    }
    (directory / "02-definitions.json").write_text(json.dumps(definitions))
    (directory / "03-data.json").write_text(json.dumps(data))
    index_file = directory / "index.json"
    index_file.write_text(json.dumps(index))
    return index_file


class TestStructuredPropertyReload:
    """Pins the loader's rename against the server's real rejection text."""

    def test_reload_after_hard_unload_renames_the_property(
        self, auth_session, openapi_graph_client, tmp_path
    ):
        # Search field names come from the qualified name, so keep it simple.
        property_id = f"datapacksmoke_reload_{unique_suffix()}"
        renamed_urn = f"urn:li:structuredProperty:{property_id}_reload1"
        dataset_urn = (
            f"urn:li:dataset:(urn:li:dataPlatform:datapacksmoke,{property_id},PROD)"
        )
        index_url = _write_reload_pack(tmp_path, property_id, dataset_urn).as_uri()
        pack_name = f"datapack-smoke-{property_id}"
        cli_env = _datapack_cli_env(auth_session)
        load_args = [
            "datapack",
            "load",
            pack_name,
            "--url",
            index_url,
            "--trust-custom",
            "--no-time-shift",
            "--no-cache",
        ]

        def _hard_unload() -> None:
            result = run_datahub_cmd(
                ["datapack", "unload", pack_name, "--hard"], env=cli_env
            )
            assert result.exit_code == 0, f"CLI failed: {result.output}"

        try:
            result = run_datahub_cmd(load_args, env=cli_env)
            assert result.exit_code == 0, f"CLI failed: {result.output}"
            # The property's search field must exist before it is deleted.
            wait_for_writes_to_sync()
            _hard_unload()
            wait_for_writes_to_sync()

            result = run_datahub_cmd(load_args, env=cli_env)
            assert result.exit_code == 0, f"CLI failed: {result.output}"
            assert f"{property_id}_reload1" in result.output, result.output
            # 03-data.json is not waited, so its assignment may still be queued.
            wait_for_writes_to_sync()

            definition = openapi_graph_client.get_aspect(
                renamed_urn, StructuredPropertyDefinitionClass
            )
            assert definition is not None
            assert definition.qualifiedName == f"{property_id}_reload1"
            assigned = openapi_graph_client.get_aspect(
                dataset_urn, StructuredPropertiesClass
            )
            assert assigned is not None
            assert [p.propertyUrn for p in assigned.properties] == [renamed_urn]
        finally:
            cleanup = run_datahub_cmd(
                ["datapack", "unload", pack_name, "--hard"], env=cli_env
            )
            if cleanup.exit_code != 0:
                logger.warning(
                    "cleanup failed for datapack %s: %s", pack_name, cleanup.output
                )
