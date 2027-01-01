import importlib
import sys
from unittest import mock

import pytest

from datahub.ingestion.source.common.m_query import parser as shared_parser
from datahub.ingestion.source.powerbi.config import PowerBiDashboardSourceConfig
from datahub.ingestion.source.powerbi.dataplatform_instance_resolver import (
    BaseAbstractDataPlatformInstanceResolver,
    create_dataplatform_instance_resolver,
)

OLD_PARSER_MODULE = "datahub.ingestion.source.powerbi.m_query.parser"


def test_old_m_query_import_path_warns_and_aliases_shared_module() -> None:
    # Drop any cached alias so the shim runs (and warns) again in this test.
    sys.modules.pop(OLD_PARSER_MODULE, None)
    with pytest.warns(DeprecationWarning, match="common.m_query"):
        old_parser = importlib.import_module(OLD_PARSER_MODULE)

    assert old_parser is shared_parser
    # Patching through the old path must reach the code the engine runs.
    with mock.patch(f"{OLD_PARSER_MODULE}.get_upstream_tables") as patched:
        assert shared_parser.get_upstream_tables is patched


def test_server_resolver_keeps_powerbi_base_class() -> None:
    config = PowerBiDashboardSourceConfig(
        tenant_id="my-tenant",
        client_id="my-client",
        client_secret="my-secret",
        server_to_platform_instance={
            "my-server": {"platform_instance": "my_instance", "env": "PROD"}
        },
    )

    resolver = create_dataplatform_instance_resolver(config)

    assert isinstance(resolver, BaseAbstractDataPlatformInstanceResolver)
