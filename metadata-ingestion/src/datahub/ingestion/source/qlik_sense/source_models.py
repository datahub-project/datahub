from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set

from pydantic import BaseModel, ConfigDict

from datahub.ingestion.source.qlik_sense.config import FileStorageDetail
from datahub.ingestion.source.qlik_sense.data_classes import (
    App,
    SchemaField as QlikDatasetSchemaField,
)
from datahub.ingestion.source.qlik_sense.file_lineage import FilePlatform, FileStorage
from datahub.ingestion.source.qlik_sense.qvd_lineage import QvdWrite
from datahub.ingestion.source.qlik_sense.script_lineage import (
    ParsedScript,
    ScriptTableLineage,
)
from datahub.metadata.com.linkedin.pegasus2avro.dataset import (
    FineGrainedLineage,
    UpstreamLineage,
)
from datahub.utilities.str_enum import StrEnum


class GraphNamedPath(BaseModel):
    model_config = ConfigDict(frozen=True)

    path: Optional[str]
    # Whether the apps that may give the path were all read.
    all_read: bool


class FileStorageMatch(BaseModel):
    model_config = ConfigDict(frozen=True)

    storage: Optional[FileStorage]
    detail: Optional[FileStorageDetail]


class UntypedTable(BaseModel):
    model_config = ConfigDict(frozen=True)

    identifier: str
    schema_fields: List[QlikDatasetSchemaField]


class SpaceNeed(StrEnum):
    """What lineage needs from a space the API key can't see."""

    DATASETS = "datasets"
    INCLUDED_SCRIPTS = "included scripts"
    DATA_CONNECTIONS = "data connections"


# Dataclasses rather than models, as these are built per file or space lookup.
@dataclass
class UnseenSpace:
    # As first written, while the space is keyed by its lowercased name.
    name: str
    needs: Set[SpaceNeed] = field(default_factory=set)


class OnlyAddedTablesKey(BaseModel):
    model_config = ConfigDict(frozen=True)

    app_id: str
    reason: str


@dataclass(frozen=True)
class CataloguedFile:
    platform: FilePlatform
    # The path part of the file's QRI.
    path_id: str


class ScriptTableKey(BaseModel):
    """Loads of one dataset URN are one table, but a mapping load is kept
    apart."""

    model_config = ConfigDict(frozen=True)

    identifier: str
    mapping: bool


class QvdsUnknownReason(StrEnum):
    """Why the QVDs an app writes are not known this run."""

    SCRIPT_UNREAD = "its load script could not be read"
    DATA_CONNECTIONS_UNLISTED = "data connections could not be listed"
    UNRESOLVED_STORE = "a STORE path could not be resolved"
    CHECKPOINT_UNREAD = "its last read could not be loaded"
    NO_CHECKPOINT = "it has no last read to keep"
    RECORDED_BEFORE_QVDS = "its last read was recorded before QVD lineage"
    PARTLY_READ = "it was partly read, so its QVDs are from its last full read"
    NOT_LISTED = "they were not read"


class IncompleteLineageReason(StrEnum):
    """Why a table's lineage is only added to this run."""

    DATASETS_UNLISTED = "the Qlik datasets could not be listed"
    DATASET_WITHOUT_QRI = "a listed Qlik dataset has no QRI to match"
    UPSTREAM_GRAPH_UNREAD = "the app's upstream lineage graph could not be read"
    INCLUDED_FILE = "a file in its lineage graph may be loaded by an included script"
    VARIABLES_UNREAD = "the app's variables could not be read"
    FILE_PATHS_UNKNOWN = "the app loads files through paths the connector can't name"
    DATA_CONNECTIONS_UNLISTED = "the data connections could not be listed"
    SCRIPT_UNREAD = "the app's load script could not be read"
    TABLES_UNREAD = "the app's tables could not be read"
    FIELD_LINEAGE_UNREAD = "the table's field lineage could not be read"
    RELOAD_SQL_UNREAD = "the SQL of the app's last reload could not be read"
    DATABASE_TABLE_UNLABELLED = "a database table in the lineage graph has no label"
    FIELD_NAME_UNREAD = "a source field's name was not read"
    SOURCE_APP_TABLES_UNKNOWN = "the tables of a source app are not known this run"
    SOURCE_APP_GRAPH_TABLES_UNMATCHED = (
        "a source app has lineage graph tables matched to none of its tables"
    )


class ResolvedSource(BaseModel):
    model_config = ConfigDict(frozen=True)

    urn: Optional[str]
    # Why the source could not be told this run, if so.
    unknown_reason: Optional[IncompleteLineageReason]
    # The source app a reason is about, if it names one.
    app_id: Optional[str] = None

    @property
    def reason_text(self) -> Optional[str]:
        if self.unknown_reason is None:
            return None
        if self.app_id is None:
            return self.unknown_reason.value
        return f"{self.unknown_reason.value} ({self.app_id})"


class PartialRead(StrEnum):
    KEPT = "kept"
    LIMIT_REACHED = "limit_reached"
    NOT_KEPT = "not_kept"


class LastWriter(StrEnum):
    KEPT = "kept"
    NO_LONGER_STORES = "no_longer_stores"
    # Its app is deleted or no longer ingested.
    GONE = "gone"


@dataclass
class DatasetWriters:
    # App -> its tables that store into the dataset this run, or that the last
    # run saw storing into it and may still.
    tables_by_app: Dict[str, Set[str]] = field(default_factory=dict)
    # Tables the dataset's lineage graph no longer names but that are kept.
    kept: Set[str] = field(default_factory=set)
    # Tables that no longer store into the dataset, or whose apps are no
    # longer read, whose edges are removed.
    gone: Set[str] = field(default_factory=set)


class GraphNamedApps(BaseModel):
    apps: Set[str]
    # Whether an app keeps the dataset from its last read, as this run could
    # not tell its sources, such as when its upstream graph could not be read.
    graph_unread: bool


class UnreadBinarySource(BaseModel):
    model_config = ConfigDict(frozen=True)

    app_id: str
    source_app_id: str


class BinaryLink(BaseModel):
    """A table an app BINARY loads from another app, whose lineage is written
    once every app has been read."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    app_id: str
    source_app_id: str
    table: str
    dataset_urn: str
    fields: List[str]
    # An included script that is not read could change the table.
    additive: bool = False
    # Named like a script table Qlik renamed, such as `Sales-1` beside a
    # `Sales` load, so it is the file's only if the source app has it.
    maybe_renamed_script_table: bool = False
    # The table's lineage from the app's own script.
    upstream_urns: List[str] = []
    script_fields: List[FineGrainedLineage] = []


class ParsedApp(BaseModel):
    """The last app whose script was parsed, with the parse."""

    app: App
    parsed: ParsedScript


class BinaryLoad(BaseModel):
    """The tables an on-prem app's BINARY statement brings in, by identifier,
    the app file, by URN, when it is linked to the file, and the tables linked
    to the app the file was exported from, by URN."""

    tables: Dict[str, ScriptTableLineage] = {}
    paths: Dict[str, str] = {}
    links: Dict[str, BinaryLink] = {}


class PendingTableLineage(BaseModel):
    """What an app table's lineage is built from, kept until the end of the
    run when a source field's name, or a source app's tables, are only read
    later."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    app_id: str
    table_label: str
    dataset_urn: str
    # Table-level sources in Qlik's lineage graph, resolved when the lineage
    # is written.
    source_qris: List[str]
    script_upstream_urns: List[str]
    # Why the app's script or tables, or the table's field lineage, were not
    # read.
    incomplete_reason: Optional[IncompleteLineageReason]
    script_fields: List[FineGrainedLineage]
    field_source_qris: Dict[str, List[str]]


class PendingStoredFile(BaseModel):
    """An app's edges into a file it stores into on storage, written at the end
    of the run, when every app that may share a stored table has been seen."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    app_id: str
    file_urn: str
    writes: List[QvdWrite]
    # DataHub's lineage of the file; None when this app's edges are only added.
    current: Optional[UpstreamLineage]
    # Tables of the app whose edges into the file it may remove.
    app_table_urns: Set[str]
    # Only Parquet and text files have fields on storage; QVDs don't.
    has_field_schema: bool


class StorageFile(BaseModel):
    # None when the file is not linked on storage, as a full read leaves it.
    urn: Optional[str]


class ResolvedSources(BaseModel):
    urns: List[str] = []
    # Why sources could not be resolved this run.
    unknown_reasons: List[str] = []

    @property
    def complete(self) -> bool:
        return not self.unknown_reasons


class FileSourceResolution(BaseModel):
    urn: Optional[str] = None
    # The script reads the file through a connection whose storage, of the
    # file's platform, is known, so the file has a storage URN even when it
    # could not be told which.
    on_known_storage: bool = False
