from typing import Mapping, Optional, Protocol, Sequence, Union

from datahub.configuration.source_common import PlatformDetail
from datahub.ingestion.source.common.m_query.config import (
    BigQueryExternalQueryPlatformDetail,
    DataBricksPlatformDetail,
    DataPlatformPair,
    OraclePlatformDetail,
)
from datahub.metadata.schema_classes import (
    BooleanTypeClass,
    DateTypeClass,
    NullTypeClass,
    NumberTypeClass,
    StringTypeClass,
)

# The concrete DataHub type-class union carried by a model column. Declared here
# (rather than importing a connector's type) so the engine stays source-agnostic.
DataHubFieldType = Union[
    BooleanTypeClass, DateTypeClass, NullTypeClass, NumberTypeClass, StringTypeClass
]


class AthenaTableOverride(Protocol):
    # Structural view of an Athena federated-table platform override; the
    # engine only reads these attributes when redirecting ODBC/Athena lineage
    # to the real upstream platform.
    @property
    def database(self) -> str: ...

    @property
    def table(self) -> str: ...

    @property
    def platform(self) -> str: ...

    @property
    def dsn(self) -> Optional[str]: ...

    @property
    def platform_instance(self) -> Optional[str]: ...

    @property
    def env(self) -> Optional[str]: ...


class MQueryLineageConfig(Protocol):
    # The exact configuration surface the M-Query lineage engine reads. Any
    # connector (Power BI, Azure Analysis Services, …) can drive the engine by
    # providing an object with these attributes — no shared base class required.
    native_query_parsing: bool
    m_query_parse_timeout: int
    enable_advance_lineage_sql_construct: bool
    convert_lineage_urns_to_lowercase: bool

    # The mappings are read-only properties typed as ``Mapping`` (covariant in
    # the value) because the engine never mutates them: a connector may then
    # declare e.g. ``Dict[str, PlatformDetail]`` or its own ``Dict`` subtype
    # instead of matching these value types exactly.
    @property
    def server_to_platform_instance(
        self,
    ) -> Mapping[
        str, Union[OraclePlatformDetail, DataBricksPlatformDetail, PlatformDetail]
    ]: ...

    @property
    def dsn_to_platform_name(self) -> Mapping[str, str]: ...

    @property
    def dsn_to_database_schema(self) -> Mapping[str, str]: ...

    @property
    def bigquery_external_query_connection_to_platform(
        self,
    ) -> Mapping[str, BigQueryExternalQueryPlatformDetail]: ...

    # Read-only so mypy treats the element type covariantly: a connector's
    # ``List[<own override>]`` satisfies this as long as each element is
    # structurally an ``AthenaTableOverride``.
    @property
    def athena_table_platform_override(self) -> Sequence[AthenaTableOverride]: ...

    # The engine only uses this to warn when an Athena override targets a
    # platform the connector will later filter out; it still returns the
    # upstream, and dropping it is the connector's job. A connector without
    # such a filter returns True.
    def is_upstream_platform_in_dataset_type_mapping(
        self, platform_pair: DataPlatformPair
    ) -> bool: ...

    # Whether Power BI dataflows are ingested this run. A dataflow navigation
    # with no literal dataflowId/entity step is only worth a warning then; a
    # connector that never ingests dataflows returns False.
    @property
    def extract_dataflows(self) -> bool: ...

    # Whether M sources over a Fabric SQL analytics endpoint host are mapped
    # to the OneLake table behind it; a connector without Fabric items to
    # resolve them against returns False.
    @property
    def extract_fabric_endpoint_lineage(self) -> bool: ...


class MQueryColumn(Protocol):
    name: str

    # Read-only properties so a connector that derives these from other fields
    # (e.g. via ``@property``) conforms just as well as one exposing plain
    # settable attributes.
    @property
    def dataType(self) -> str: ...

    @property
    def datahubDataType(self) -> DataHubFieldType: ...

    # The column's name in the M query output when the model renamed it
    # (TMDL ``sourceColumn``); None when it is the display name.
    @property
    def source_column(self) -> Optional[str]: ...

    # Computed by DAX inside the model, so it has no column in the source and
    # gets no column-level lineage from the M query.
    @property
    def is_calculated(self) -> bool: ...


class MQueryTable(Protocol):
    # A model table carrying an M-Query ``expression``. ``full_name`` is used
    # only for logging/report context; ``name`` disambiguates unqualified
    # references in native SQL; ``columns`` feeds column-level lineage.
    name: str

    # Read-only properties so both a dataclass with plain fields (Power BI) and
    # a pydantic model deriving these via ``@property`` (Azure Analysis
    # Services) satisfy the protocol. ``columns`` is read-only for the same
    # reason plus covariance: a connector's ``List[<own column>]`` conforms
    # despite ``List`` being invariant.
    @property
    def full_name(self) -> str: ...

    @property
    def expression(self) -> Optional[str]: ...

    @property
    def columns(self) -> Optional[Sequence[MQueryColumn]]: ...
