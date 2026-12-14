from typing import Dict

import pytest
from pydantic import ValidationError

from datahub.ingestion.source.powerbi.config import PowerBiDashboardSourceConfig


class TestPowerBiConfig:
    """Test PowerBI configuration validation."""

    base_config = {"tenant_id": "fake", "client_id": "foo", "client_secret": "bar"}

    @pytest.mark.parametrize(
        "config_dict,expected_config_or_exception",
        [
            # Valid configurations
            pytest.param(
                {
                    **base_config,
                    "dsn_to_database_schema": {
                        "dsn1": "database1",
                        "dsn2": "database2",
                    },
                },
                PowerBiDashboardSourceConfig(
                    tenant_id="fake",
                    client_id="foo",
                    client_secret="bar",
                    dsn_to_database_schema={
                        "dsn1": "database1",
                        "dsn2": "database2",
                    },
                ),
                id="dsn_database_only_mapping_valid",
            ),
            pytest.param(
                {
                    **base_config,
                    "dsn_to_database_schema": {
                        "dsn1": "database1.schema1",
                        "dsn2": "database2.schema2",
                    },
                },
                PowerBiDashboardSourceConfig(
                    tenant_id="fake",
                    client_id="foo",
                    client_secret="bar",
                    dsn_to_database_schema={
                        "dsn1": "database1.schema1",
                        "dsn2": "database2.schema2",
                    },
                ),
                id="dsn_database_schema_mapping_valid",
            ),
            pytest.param(
                {
                    **base_config,
                    "dsn_to_database_schema": {
                        "dsn1": "database1",
                        "dsn2": "database2.schema2",
                    },
                },
                PowerBiDashboardSourceConfig(
                    tenant_id="fake",
                    client_id="foo",
                    client_secret="bar",
                    dsn_to_database_schema={
                        "dsn1": "database1",
                        "dsn2": "database2.schema2",
                    },
                ),
                id="dsn_mixed_mapping_valid",
            ),
            pytest.param(
                {**base_config, "dsn_to_database_schema": {}},
                PowerBiDashboardSourceConfig(
                    tenant_id="fake",
                    client_id="foo",
                    client_secret="bar",
                    dsn_to_database_schema={},
                ),
                id="dsn_empty_dict_valid",
            ),
            pytest.param(
                base_config,
                PowerBiDashboardSourceConfig(
                    tenant_id="fake",
                    client_id="foo",
                    client_secret="bar",
                ),
                id="dsn_omitted_field_defaults_to_empty_valid",
            ),
            pytest.param(
                {
                    **base_config,
                    "dsn_to_database_schema": {"dsn1": " database1 . schema1 "},
                },
                PowerBiDashboardSourceConfig(
                    tenant_id="fake",
                    client_id="foo",
                    client_secret="bar",
                    dsn_to_database_schema={"dsn1": "database1.schema1"},
                ),
                id="dsn_surrounding_whitespace_normalised",
            ),
            # Invalid configurations
            pytest.param(
                {
                    **base_config,
                    "dsn_to_database_schema": {"dsn1": "database.schema.extra"},
                },
                ValueError,
                id="dsn_too_many_dots_invalid",
            ),
            pytest.param(
                {**base_config, "dsn_to_database_schema": ["not", "a", "dict"]},
                ValidationError,
                id="dsn_non_dict_type_invalid",
            ),
            pytest.param(
                {**base_config, "dsn_to_database_schema": {"dsn1": "database."}},
                ValueError,
                id="dsn_trailing_dot_blank_schema_invalid",
            ),
            pytest.param(
                {**base_config, "dsn_to_database_schema": {"dsn1": ".schema"}},
                ValueError,
                id="dsn_leading_dot_blank_database_invalid",
            ),
        ],
    )
    def test_dsn_to_database_schema_config(
        self, config_dict, expected_config_or_exception
    ):
        """Test dsn_to_database_schema configuration validation."""
        if isinstance(expected_config_or_exception, type) and issubclass(
            expected_config_or_exception, Exception
        ):
            with pytest.raises(expected_config_or_exception):
                PowerBiDashboardSourceConfig.model_validate(config_dict)
        else:
            config = PowerBiDashboardSourceConfig.model_validate(config_dict)
            assert config == expected_config_or_exception

    def test_map_data_platform_postgresql_conversion(self):
        """Test that PostgreSql is converted to PostgreSQL."""
        config_dict = {
            **self.base_config,
            "dataset_type_mapping": {"PostgreSql": "postgres"},
        }
        config = PowerBiDashboardSourceConfig.model_validate(config_dict)
        assert "PostgreSQL" in config.dataset_type_mapping
        assert "PostgreSql" not in config.dataset_type_mapping

    def test_map_data_platform_no_postgresql(self):
        """Test map_data_platform when PostgreSql is not in value."""
        config_dict = {
            **self.base_config,
            "dataset_type_mapping": {"Snowflake": "snowflake"},
        }
        config = PowerBiDashboardSourceConfig.model_validate(config_dict)
        assert config.dataset_type_mapping == {"Snowflake": "snowflake"}

    def test_workspace_id_backward_compatibility(self):
        """Test workspace_id backward compatibility."""
        config_dict = {
            **self.base_config,
            "workspace_id": "test-id",
        }
        config = PowerBiDashboardSourceConfig.model_validate(config_dict)
        assert config.workspace_id_pattern.allow == ["^test-id$"]

    def test_workspace_id_ignored_when_pattern_set(self):
        """Test workspace_id is ignored when pattern is set."""
        config_dict = {
            **self.base_config,
            "workspace_id": "old-id",
            "workspace_id_pattern": {"allow": ["^new-id$"]},
        }
        config = PowerBiDashboardSourceConfig.model_validate(config_dict)
        assert config.workspace_id is None

    def test_raise_error_for_dataset_type_mapping(self):
        """Test error when both dataset_type_mapping and server_to_platform_instance are set."""
        config_dict = {
            **self.base_config,
            "dataset_type_mapping": {"PostgreSQL": "postgres"},
            "server_to_platform_instance": {"localhost": {"platform_instance": "test"}},
        }
        with pytest.raises(ValueError, match="dataset_type_mapping is deprecated"):
            PowerBiDashboardSourceConfig.model_validate(config_dict)

    def test_validate_extract_dataset_schema_false(self):
        """Test validate_extract_dataset_schema when extract_dataset_schema is False."""
        config_dict = {
            **self.base_config,
            "extract_dataset_schema": False,
            "extract_column_level_lineage": False,
        }
        config = PowerBiDashboardSourceConfig.model_validate(config_dict)
        assert config.extract_dataset_schema is False

    def test_validate_extract_column_level_lineage_false(self):
        """Test validate_extract_column_level_lineage early return when False."""
        config_dict = {
            **self.base_config,
            "extract_column_level_lineage": False,
        }
        config = PowerBiDashboardSourceConfig.model_validate(config_dict)
        assert config.extract_column_level_lineage is False

    def test_validate_extract_column_level_lineage_missing_flags(self):
        """Test validate_extract_column_level_lineage when required flags are missing."""
        config_dict = {
            **self.base_config,
            "extract_column_level_lineage": True,
            "native_query_parsing": False,
        }
        with pytest.raises(ValueError, match="Enable all these flags"):
            PowerBiDashboardSourceConfig.model_validate(config_dict)

    def test_validate_athena_table_platform_override_empty(self):
        """Test validate_athena_table_platform_override early return when empty."""
        config_dict = {
            **self.base_config,
            "athena_table_platform_override": [],
        }
        config = PowerBiDashboardSourceConfig.model_validate(config_dict)
        assert config.athena_table_platform_override == []

    def test_validate_athena_table_platform_override_invalid(self):
        """Test validate_athena_table_platform_override with invalid platform."""
        config_dict = {
            **self.base_config,
            "athena_table_platform_override": [
                {"database": "db", "table": "tbl", "platform": "invalid"}
            ],
        }
        with pytest.raises(ValueError, match="is not a recognized DataHub platform"):
            PowerBiDashboardSourceConfig.model_validate(config_dict)

    @pytest.mark.parametrize(
        "second, valid",
        [
            ({"database": "sales", "table": "orders", "platform": "mysql"}, False),
            (
                {
                    "database": "sales",
                    "table": "orders",
                    "platform": "postgres",
                    "env": "DEV",
                },
                False,
            ),
            ({"database": "sales", "table": "orders", "platform": "postgres"}, True),
            # A different DSN scope is a different entry, not a duplicate.
            (
                {
                    "dsn": "other",
                    "database": "sales",
                    "table": "orders",
                    "platform": "mysql",
                },
                True,
            ),
        ],
        ids=["platform-conflict", "env-conflict", "same-target", "other-dsn"],
    )
    def test_athena_override_case_only_duplicates(
        self, second: Dict[str, str], valid: bool
    ) -> None:
        """Override matching ignores case, so entries differing only in case
        would otherwise resolve silently by list order."""
        config_dict = {
            **self.base_config,
            "athena_table_platform_override": [
                {"database": "Sales", "table": "Orders", "platform": "postgres"},
                second,
            ],
        }
        if valid:
            PowerBiDashboardSourceConfig.model_validate(config_dict)
        else:
            with pytest.raises(ValidationError):
                PowerBiDashboardSourceConfig.model_validate(config_dict)

    @pytest.mark.parametrize(
        "field, first, second",
        [
            ("dsn_to_platform_name", "mysql", "postgres"),
            # "poſtgres" (long s) casefolds to "postgres", but the resolver maps
            # it to no platform, so the two keys would resolve differently.
            ("dsn_to_platform_name", "postgres", "poſtgres"),
            ("dsn_to_database_schema", "sales.dbo", "other.dbo"),
        ],
    )
    def test_dsn_keys_differing_only_in_case_with_conflicting_values_invalid(
        self, field: str, first: str, second: str
    ) -> None:
        """DSN lookups ignore case, so conflicting values would resolve by dict order."""
        config_dict = {**self.base_config, field: {"Prod": first, "PROD": second}}
        with pytest.raises(ValidationError):
            PowerBiDashboardSourceConfig.model_validate(config_dict)

    def test_dsn_keys_differing_only_in_braces_with_conflicting_values_invalid(
        self,
    ) -> None:
        """A braced and an unbraced key name the same DSN."""
        config_dict = {
            **self.base_config,
            "dsn_to_platform_name": {"{Prod}": "mysql", "Prod": "postgres"},
        }
        with pytest.raises(ValidationError):
            PowerBiDashboardSourceConfig.model_validate(config_dict)

    @pytest.mark.parametrize(
        "field, first, second",
        [
            ("dsn_to_platform_name", "mysql", "MySQL"),
            # Both spellings normalise to the redshift platform.
            ("dsn_to_platform_name", "Amazon Redshift", "AmazonRedshift"),
            ("dsn_to_database_schema", "sales.dbo", " sales . dbo "),
        ],
    )
    def test_dsn_keys_differing_only_in_case_with_same_value_allowed(
        self, field: str, first: str, second: str
    ) -> None:
        """Recipes written for exact-case lookup listed each DSN spelling with the
        same value; those must keep loading."""
        config_dict = {**self.base_config, field: {"Prod": first, "PROD": second}}
        PowerBiDashboardSourceConfig.model_validate(config_dict)

    @pytest.mark.parametrize("lowercase, valid", [(True, True), (False, False)])
    def test_dsn_database_schema_case_duplicates_follow_urn_lowercasing(
        self, lowercase: bool, valid: bool
    ) -> None:
        """Values differing only in case build the same URN when lineage URNs are
        lowercased, so they only conflict when lowercasing is off."""
        config_dict = {
            **self.base_config,
            "convert_lineage_urns_to_lowercase": lowercase,
            "dsn_to_database_schema": {"MyDsn": "Prod.Data", "MYDSN": "prod.data"},
        }
        if valid:
            PowerBiDashboardSourceConfig.model_validate(config_dict)
        else:
            with pytest.raises(ValidationError):
                PowerBiDashboardSourceConfig.model_validate(config_dict)

    def test_dsn_database_schema_shape_error_wins_over_case_duplicate(self) -> None:
        config_dict = {
            **self.base_config,
            "dsn_to_database_schema": {"DSN": "prod.", "dsn": "prod"},
        }
        with pytest.raises(ValidationError, match="must not be blank"):
            PowerBiDashboardSourceConfig.model_validate(config_dict)

    @pytest.mark.parametrize("platform_instance", ["", "   "])
    def test_athena_override_blank_platform_instance_invalid(
        self, platform_instance: str
    ) -> None:
        """A blank platform_instance would build a URN like '   .db.tbl'."""
        config_dict = {
            **self.base_config,
            "athena_table_platform_override": [
                {
                    "database": "db",
                    "table": "tbl",
                    "platform": "mysql",
                    "platform_instance": platform_instance,
                }
            ],
        }
        with pytest.raises(ValidationError):
            PowerBiDashboardSourceConfig.model_validate(config_dict)

    def test_athena_override_platform_instance_is_stripped(self) -> None:
        config_dict = {
            **self.base_config,
            "athena_table_platform_override": [
                {
                    "database": "db",
                    "table": "tbl",
                    "platform": "mysql",
                    "platform_instance": " mysql_prod ",
                }
            ],
        }
        config = PowerBiDashboardSourceConfig.model_validate(config_dict)
        assert config.athena_table_platform_override[0].platform_instance == (
            "mysql_prod"
        )

    @pytest.mark.parametrize("dsn", ["", "  "])
    def test_athena_override_blank_dsn_means_no_scoping(self, dsn: str) -> None:
        # Recipes from before DSN validation use dsn: "" for "any DSN".
        config_dict = {
            **self.base_config,
            "athena_table_platform_override": [
                {"database": "db", "table": "tbl", "platform": "mysql", "dsn": dsn}
            ],
        }
        config = PowerBiDashboardSourceConfig.model_validate(config_dict)
        assert config.athena_table_platform_override[0].dsn is None

    def test_athena_override_dsn_is_stripped(self) -> None:
        config_dict = {
            **self.base_config,
            "athena_table_platform_override": [
                {"database": "db", "table": "tbl", "platform": "mysql", "dsn": " d "}
            ],
        }
        config = PowerBiDashboardSourceConfig.model_validate(config_dict)
        assert config.athena_table_platform_override[0].dsn == "d"

    def test_athena_override_env_is_validated(self) -> None:
        def override_config(env: str) -> dict:
            return {
                **self.base_config,
                "athena_table_platform_override": [
                    {"database": "db", "table": "tbl", "platform": "mysql", "env": env}
                ],
            }

        config = PowerBiDashboardSourceConfig.model_validate(override_config("prod"))
        assert config.athena_table_platform_override[0].env == "PROD"
        with pytest.raises(ValidationError):
            PowerBiDashboardSourceConfig.model_validate(override_config("production"))

    def test_bigquery_external_query_unknown_platform_invalid(self):
        """Unknown external platform must be rejected at config validation."""
        config_dict = {
            **self.base_config,
            "bigquery_external_query_connection_to_platform": {
                "proj.us-east1.conn": {"platform": "not_a_platform"}
            },
        }
        with pytest.raises(ValueError, match="is not a recognized DataHub platform"):
            PowerBiDashboardSourceConfig.model_validate(config_dict)

    def test_bigquery_external_query_blank_default_schema_invalid(self):
        """Blank default_schema must be rejected (would produce a malformed URN)."""
        config_dict = {
            **self.base_config,
            "bigquery_external_query_connection_to_platform": {
                "proj.us-east1.conn": {"platform": "postgres", "default_schema": "  "}
            },
        }
        with pytest.raises(ValueError, match="must not be empty or whitespace"):
            PowerBiDashboardSourceConfig.model_validate(config_dict)

    def test_bigquery_external_query_valid_mapping(self):
        """A known platform with default_database is accepted and stripped."""
        config_dict = {
            **self.base_config,
            "bigquery_external_query_connection_to_platform": {
                "proj.us-east1.conn": {
                    "platform": "postgres",
                    "default_database": " ext_db ",
                }
            },
        }
        config = PowerBiDashboardSourceConfig.model_validate(config_dict)
        detail = config.bigquery_external_query_connection_to_platform[
            "proj.us-east1.conn"
        ]
        assert detail.platform == "postgres"
        assert detail.default_database == "ext_db"

    def test_bigquery_external_query_requires_advanced_sql_flags(self):
        """Mapping must fail-fast when native/advanced SQL lineage flags are off."""
        config_dict = {
            **self.base_config,
            # Disable CLL first so its flag-combo validator does not fire before the
            # EXTERNAL_QUERY mapping check under test.
            "extract_column_level_lineage": False,
            "native_query_parsing": False,
            "enable_advance_lineage_sql_construct": False,
            "bigquery_external_query_connection_to_platform": {
                "proj.us-east1.conn": {"platform": "postgres"}
            },
        }
        with pytest.raises(
            ValueError,
            match="bigquery_external_query_connection_to_platform requires these flags",
        ):
            PowerBiDashboardSourceConfig.model_validate(config_dict)

    def test_bigquery_external_query_requires_extract_lineage(self):
        """Mapping must fail-fast when extract_lineage is off, since federation
        resolution only runs while extracting lineage."""
        config_dict = {
            **self.base_config,
            # Keep the native/advanced SQL flags on so only extract_lineage is missing;
            # disable CLL so its flag-combo validator does not fire first.
            "extract_column_level_lineage": False,
            "native_query_parsing": True,
            "enable_advance_lineage_sql_construct": True,
            "extract_lineage": False,
            "bigquery_external_query_connection_to_platform": {
                "proj.us-east1.conn": {"platform": "postgres"}
            },
        }
        with pytest.raises(
            ValueError,
            match="bigquery_external_query_connection_to_platform requires these flags",
        ):
            PowerBiDashboardSourceConfig.model_validate(config_dict)

    def test_get_from_dataset_type_mapping_exact_match(self):
        """Test get_from_dataset_type_mapping with exact match."""
        config = PowerBiDashboardSourceConfig(
            tenant_id="fake",
            client_id="foo",
            client_secret="bar",
            dataset_type_mapping={"PostgreSQL": "postgres"},
        )
        assert config.get_from_dataset_type_mapping("PostgreSQL") == "postgres"

    def test_get_from_dataset_type_mapping_normalized_match(self):
        """Test get_from_dataset_type_mapping with normalized match."""
        config = PowerBiDashboardSourceConfig(
            tenant_id="fake",
            client_id="foo",
            client_secret="bar",
            dataset_type_mapping={"AmazonRedshift": "redshift"},
        )
        assert config.get_from_dataset_type_mapping("Amazon Redshift") == "redshift"

    def test_get_from_dataset_type_mapping_normalized_not_found(self):
        """Test get_from_dataset_type_mapping when normalized name not in mapping."""
        config = PowerBiDashboardSourceConfig(
            tenant_id="fake",
            client_id="foo",
            client_secret="bar",
            dataset_type_mapping={"PostgreSQL": "postgres"},
        )
        assert config.get_from_dataset_type_mapping("Amazon Redshift") is None

    def test_get_from_dataset_type_mapping_no_spaces(self):
        """Test get_from_dataset_type_mapping when platform has no spaces."""
        config = PowerBiDashboardSourceConfig(
            tenant_id="fake",
            client_id="foo",
            client_secret="bar",
            dataset_type_mapping={"PostgreSQL": "postgres"},
        )
        assert config.get_from_dataset_type_mapping("Unknown") is None

    def test_is_platform_in_dataset_type_mapping(self):
        """Test is_platform_in_dataset_type_mapping."""
        config = PowerBiDashboardSourceConfig(
            tenant_id="fake",
            client_id="foo",
            client_secret="bar",
            dataset_type_mapping={"PostgreSQL": "postgres"},
        )
        assert config.is_platform_in_dataset_type_mapping("PostgreSQL") is True
        assert config.is_platform_in_dataset_type_mapping("Unknown") is False
