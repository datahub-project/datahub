import datetime
import json
import logging
import os.path
import pathlib
from dataclasses import dataclass, field
from enum import auto
from typing import Any, Iterable, Iterator, List, Optional, Tuple, Type, Union

import ijson
from pydantic import field_validator
from pydantic.fields import Field
from typing_extensions import deprecated

from datahub.configuration.common import ConfigEnum
from datahub.configuration.validate_field_deprecation import pydantic_field_deprecated
from datahub.configuration.validate_field_rename import pydantic_renamed_field
from datahub.emitter.aspect import JSON_CONTENT_TYPE, JSON_PATCH_CONTENT_TYPE
from datahub.emitter.mcp import MetadataChangeProposalWrapper, mcps_from_mce
from datahub.errors import DataHubDeprecationWarning
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SourceCapability,
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import (
    CapabilityReport,
    TestableSource,
    TestConnectionReport,
)
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.api.workunit_processor import WorkunitProcessor
from datahub.ingestion.fs.fs_base import FileInfo, get_path_schema
from datahub.ingestion.fs.fs_registry import fs_registry
from datahub.ingestion.source.state.stale_entity_removal_handler import (
    StaleEntityRemovalSourceReport,
    StatefulStaleMetadataRemovalConfig,
)
from datahub.ingestion.source.state.stateful_ingestion_base import (
    StatefulIngestionConfigBase,
    StatefulIngestionSourceBase,
)
from datahub.ingestion.workunit_processors.auto_stale_entity_removal import (
    AutoStaleEntityRemovalProcessor,
)
from datahub.ingestion.workunit_processors.auto_status_aspect import (
    AutoStatusAspectProcessor,
)
from datahub.ingestion.workunit_processors.auto_workunits_reporter import (
    AutoWorkunitsReporterProcessor,
)
from datahub.metadata.com.linkedin.pegasus2avro.mxe import (
    MetadataChangeEvent,
    MetadataChangeProposal,
)
from datahub.metadata.schema_classes import ChangeTypeClass, UsageAggregationClass
from datahub.utilities.deprecation import (
    called_from_datahub,
    deprecation_message,
    log_deprecation_once,
    warn_deprecated,
)

logger = logging.getLogger(__name__)

_ITERATE_GENERIC_FILE_MCE_DEPRECATION_MESSAGE = (
    "Reading MetadataChangeEvents with GenericFileSource.iterate_generic_file is deprecated "
    "and will be removed in a future release. Use a file of MCPs instead."
)
_READ_MCE_FILE_DEPRECATION_MESSAGE = (
    "Reading MetadataChangeEvents with read_metadata_file is deprecated and will be removed "
    "in a future release. Use a file of MCPs instead."
)


class FileReadMode(ConfigEnum):
    STREAM = auto()
    BATCH = auto()
    AUTO = auto()


class FileSourceConfig(StatefulIngestionConfigBase):
    _filename = pydantic_field_deprecated(
        "filename",
        message="filename is deprecated. Use path instead.",
    )
    path: str = Field(
        description=(
            "File path to folder or file to ingest, or URL to a remote file. "
            "If pointed to a folder, all files with extension {file_extension} (default json) within that folder will be processed."
        )
    )
    file_extension: str = Field(
        ".json",
        description=(
            "When providing a folder to use to read files, set this field to control file extensions that you want the source to process. "
            "* is a special value that means process every file regardless of extension"
        ),
    )
    read_mode: FileReadMode = FileReadMode.AUTO
    aspect: Optional[str] = Field(
        default=None,
        description="Set to an aspect to only read this aspect for ingestion. Also applies to the aspects of MetadataChangeEvents in the file.",
    )
    parse_aspects: bool = Field(
        default=True,
        description=(
            "Parse each MCP's aspect into the SDK's aspect classes. When disabled, "
            "aspects are sent exactly as written in the file, including fields "
            "and aspects this SDK version does not define; the server validates "
            "them. MCE (proposedSnapshot) records are always parsed and converted to "
            "MCPs, with a deprecation warning."
        ),
    )
    count_all_before_starting: bool = Field(
        default=True,
        description=(
            "When enabled, counts total number of records in the file before starting. "
            "Used for accurate estimation of completion time. Turn it off if startup time is too high."
        ),
    )

    _minsize_for_streaming_mode_in_bytes: int = (
        100 * 1000 * 1000  # Must be at least 100MB before we use streaming mode
    )

    _filename_populates_path_if_present = pydantic_renamed_field(
        "filename", "path", print_warning=False
    )

    stateful_ingestion: Optional[StatefulStaleMetadataRemovalConfig] = None

    @field_validator("file_extension", mode="after")
    @classmethod
    def add_leading_dot_to_extension(cls, v: str) -> str:
        if v:
            if v.startswith("."):
                return v
            else:
                return "." + v
        return v


@dataclass
class FileSourceReport(StaleEntityRemovalSourceReport):
    total_num_files: int = 0
    num_files_completed: int = 0
    files_completed: list = field(default_factory=list)
    percentage_completion: str = "0%"
    estimated_time_to_completion_in_minutes: int = -1
    total_bytes_on_disk: Optional[int] = None
    total_bytes_read_completed_files: int = 0
    current_file_name: Optional[str] = None
    current_file_size: Optional[int] = None
    current_file_num_elements: Optional[int] = None
    current_file_bytes_read: Optional[int] = None
    current_file_elements_read: Optional[int] = None
    total_parse_time_in_seconds: float = 0
    total_count_time_in_seconds: float = 0
    total_deserialize_time_in_seconds: float = 0

    def add_deserialize_time(self, delta: datetime.timedelta) -> None:
        self.total_deserialize_time_in_seconds += round(delta.total_seconds(), 2)

    def add_parse_time(self, delta: datetime.timedelta) -> None:
        self.total_parse_time_in_seconds += round(delta.total_seconds(), 2)

    def add_count_time(self, delta: datetime.timedelta) -> None:
        self.total_count_time_in_seconds += round(delta.total_seconds(), 2)

    def append_total_bytes_on_disk(self, delta: int) -> None:
        if self.total_bytes_on_disk is not None:
            self.total_bytes_on_disk += delta
        else:
            self.total_bytes_on_disk = delta

    def reset_current_file_stats(self) -> None:
        self.current_file_name = None
        self.current_file_bytes_read = None
        self.current_file_num_elements = None
        self.current_file_elements_read = None

    def compute_stats(self) -> None:
        super().compute_stats()
        self.num_files_completed = len(self.files_completed)
        total_bytes_read = self.total_bytes_read_completed_files
        if self.current_file_bytes_read:
            total_bytes_read += self.current_file_bytes_read
        elif (
            self.current_file_elements_read
            and self.current_file_num_elements
            and self.current_file_size
        ):
            current_files_bytes_read = int(
                (self.current_file_elements_read / self.current_file_num_elements)
                * self.current_file_size
            )
            total_bytes_read += current_files_bytes_read
        percentage_completion = (
            100.0 * (total_bytes_read / self.total_bytes_on_disk)
            if self.total_bytes_on_disk
            else -1
        )

        if percentage_completion > 0:
            self.estimated_time_to_completion_in_minutes = int(
                (
                    self.running_time.total_seconds()
                    * (100 - percentage_completion)
                    / percentage_completion
                )
                / 60
            )
            self.percentage_completion = f"{percentage_completion:.2f}%"


@platform_name("Metadata File")
@config_class(FileSourceConfig)
@support_status(SupportStatus.GA)
@capability(SourceCapability.TEST_CONNECTION, "Enabled by default")
class GenericFileSource(StatefulIngestionSourceBase, TestableSource):
    """
    This plugin pulls metadata from a previously generated file.
    The [metadata file sink](../../../../metadata-ingestion/sink_docs/metadata-file.md) can produce such files, and a number of
    samples are included in the [examples/mce_files](../../../../metadata-ingestion/examples/mce_files) directory.
    MetadataChangeEvents in the file are deprecated; they are read as one MCP per aspect.
    """

    def __init__(self, ctx: PipelineContext, config: FileSourceConfig):
        super().__init__(config, ctx)
        self.ctx = ctx
        self.config = config
        self.report: FileSourceReport = FileSourceReport()

    @classmethod
    def create(cls, config_dict, ctx):
        config = FileSourceConfig.model_validate(config_dict)
        return cls(ctx, config)

    def get_filenames(self) -> Iterable[FileInfo]:
        path_str = str(self.config.path)
        schema = get_path_schema(path_str)
        fs_class = fs_registry.get(schema)
        fs = fs_class.create()
        for file_info in fs.list(path_str):
            if file_info.is_file and file_info.path.endswith(
                self.config.file_extension
            ):
                yield file_info

    def get_allowed_workunit_processors(self):
        # No helpers that create/remove workunits (replays existing metadata)
        processors: List[Type[WorkunitProcessor]] = [
            AutoWorkunitsReporterProcessor,
            AutoStaleEntityRemovalProcessor,
        ]
        if self.config.stateful_ingestion:
            processors.insert(0, AutoStatusAspectProcessor)
        return processors

    def get_workunits_internal(
        self,
    ) -> Iterable[MetadataWorkUnit]:
        for f in self.get_filenames():
            warned_mce = False
            for i, obj in self.iterate_generic_file(f):
                id = f"{f.path}:{i}"
                if isinstance(
                    obj, (MetadataChangeProposalWrapper, MetadataChangeProposal)
                ):
                    if (
                        self.config.aspect is not None
                        and obj.aspectName is not None
                        and obj.aspectName != self.config.aspect
                    ):
                        continue

                    if isinstance(obj, MetadataChangeProposalWrapper):
                        yield MetadataWorkUnit(id, mcp=obj)
                    else:
                        yield MetadataWorkUnit(id, mcp_raw=obj)
                else:
                    if not warned_mce:
                        warned_mce = True
                        self.report.warning(
                            title="MetadataChangeEvents are deprecated",
                            message="The file contains MetadataChangeEvents. They are converted to MCPs; "
                            "reading MetadataChangeEvents will be removed in a future release. "
                            "Rewrite the file as MCPs.",
                            context=f.path,
                        )
                    if not obj.proposedSnapshot.aspects:
                        self.report.warning(
                            title="Skipped empty MetadataChangeEvent",
                            message="Skipped a MetadataChangeEvent with no aspects",
                            context=f"{id} {obj.proposedSnapshot.urn}",
                        )
                        continue
                    try:
                        mcps = list(mcps_from_mce(obj))
                    except Exception as e:
                        self.report.failure(
                            title="Failed to convert MetadataChangeEvent",
                            message="Failed to convert MetadataChangeEvent to MCPs",
                            context=id,
                            exc=e,
                        )
                        continue
                    for mcp in mcps:
                        if (
                            self.config.aspect is None
                            or mcp.aspectName == self.config.aspect
                        ):
                            yield MetadataWorkUnit(f"{id}-{mcp.aspectName}", mcp=mcp)
            self.report.total_num_files += 1
            self.report.append_total_bytes_on_disk(f.size)

    def get_report(self):
        return self.report

    def close(self):
        super().close()

    def _iterate_file(self, file_status: FileInfo) -> Iterable[Any]:
        file_read_mode = self.config.read_mode
        if file_read_mode == FileReadMode.AUTO:
            if file_status.size < self.config._minsize_for_streaming_mode_in_bytes:
                file_read_mode = FileReadMode.BATCH
            else:
                file_read_mode = FileReadMode.STREAM

        # Open the file.
        schema = get_path_schema(file_status.path)
        fs_class = fs_registry.get(schema)
        fs = fs_class.create()
        self.report.current_file_name = file_status.path
        self.report.current_file_size = file_status.size
        fp = fs.open(file_status.path)

        with fp:
            if file_read_mode == FileReadMode.STREAM:
                yield from self._iterate_file_streaming(fp)
            else:
                yield from self._iterate_file_batch(fp)

        self.report.files_completed.append(file_status.path)
        self.report.num_files_completed += 1
        self.report.total_bytes_read_completed_files += self.report.current_file_size
        self.report.reset_current_file_stats()

    def _iterate_file_streaming(self, fp: Any) -> Iterable[Any]:
        # Count the number of elements in the file.
        if self.config.count_all_before_starting:
            count_start_time = datetime.datetime.now()
            parse_stream = ijson.parse(fp, use_float=True)
            total_elements = 0
            for _row in ijson.items(parse_stream, "item", use_float=True):
                total_elements += 1
            count_end_time = datetime.datetime.now()
            self.report.add_count_time(count_end_time - count_start_time)
            self.report.current_file_num_elements = total_elements
            fp.seek(0)

        # Read the file.
        self.report.current_file_elements_read = 0
        parse_start_time = datetime.datetime.now()
        parse_stream = ijson.parse(fp, use_float=True)
        for row in ijson.items(parse_stream, "item", use_float=True):
            parse_end_time = datetime.datetime.now()
            self.report.add_parse_time(parse_end_time - parse_start_time)
            self.report.current_file_elements_read += 1
            yield row

    def _iterate_file_batch(self, fp: Any) -> Iterable[Any]:
        # Read the file.
        contents = json.load(fp)

        # Maintain backwards compatibility with the single-object format.
        if isinstance(contents, list):
            for row in contents:
                yield row
        else:
            yield contents

    @deprecated(
        (
            "GenericFileSource.iterate_mce_file is deprecated and will be removed in a future "
            "release. Use read_metadata_file on a file of MCPs instead."
        ),
        category=DataHubDeprecationWarning,
    )
    def iterate_mce_file(self, path: str) -> Iterator[MetadataChangeEvent]:
        log_deprecation_once(deprecation_message(GenericFileSource.iterate_mce_file))
        schema = get_path_schema(path)
        fs_class = fs_registry.get(schema)
        fs = fs_class.create()
        file_status = fs.file_status(path)
        for obj in self._iterate_file(file_status):
            mce: MetadataChangeEvent = MetadataChangeEvent.from_obj(obj)
            yield mce

    def iterate_generic_file(
        self, file_status: FileInfo
    ) -> Iterator[
        Tuple[
            int,
            Union[
                MetadataChangeEvent,
                MetadataChangeProposalWrapper,
                MetadataChangeProposal,
            ],
        ]
    ]:
        warned = False
        for i, obj in enumerate(self._iterate_file(file_status)):
            try:
                deserialize_start_time = datetime.datetime.now()
                item = from_obj_for_file(obj, parse_aspects=self.config.parse_aspects)
                if item is None:
                    continue
                self.report.add_deserialize_time(
                    datetime.datetime.now() - deserialize_start_time
                )
            except Exception as e:
                self.report.failure(
                    message="Failed to deserialize metadata",
                    context=f"{file_status.path}-{i}",
                    exc=e,
                )
                continue
            # Checked at each yield, so the caller is the frame iterating this generator;
            # get_workunits_internal reports MCEs itself.
            if (
                not warned
                and isinstance(item, MetadataChangeEvent)
                and not called_from_datahub()
            ):
                warned = True
                warn_deprecated(_ITERATE_GENERIC_FILE_MCE_DEPRECATION_MESSAGE)
            yield i, item

    @staticmethod
    def test_connection(config_dict: dict) -> TestConnectionReport:
        config = FileSourceConfig.model_validate(config_dict)
        exists = os.path.exists(config.path)
        if not exists:
            return TestConnectionReport(
                basic_connectivity=CapabilityReport(
                    capable=False,
                    failure_reason=f"{config.path} doesn't appear to be a valid file or directory.",
                )
            )
        is_dir = os.path.isdir(config.path)
        failure_message = None
        readable = os.access(config.path, os.R_OK)
        if not readable:
            failure_message = f"Cannot read {config.path}"
        if is_dir:
            executable = os.access(config.path, os.X_OK)
            if not executable:
                failure_message = f"Do not have execute permissions in {config.path}"

        if failure_message:
            return TestConnectionReport(
                basic_connectivity=CapabilityReport(
                    capable=False, failure_reason=failure_message
                )
            )
        else:
            return TestConnectionReport(
                basic_connectivity=CapabilityReport(capable=True)
            )

    @staticmethod
    def close_if_possible(stream):
        if hasattr(stream, "close") and callable(stream.close):
            stream.close()


def from_obj_for_file(
    obj: dict,
    parse_aspects: bool = True,
) -> Union[
    MetadataChangeEvent,
    MetadataChangeProposal,
    MetadataChangeProposalWrapper,
    None,
]:
    item: Union[
        MetadataChangeEvent,
        MetadataChangeProposalWrapper,
        MetadataChangeProposal,
        UsageAggregationClass,
    ]

    if "proposedSnapshot" in obj:
        item = MetadataChangeEvent.from_obj(obj)
    elif "aspect" in obj and not parse_aspects:
        item = _raw_mcp_from_obj(obj)
    elif "aspect" in obj:
        item = MetadataChangeProposalWrapper.from_obj(obj)
    elif "bucket" in obj:
        item = UsageAggregationClass.from_obj(obj)
    else:
        raise ValueError(f"Unknown object type: {obj}")

    if not item.validate():
        raise ValueError(f"Failed to parse: {obj}")

    if isinstance(item, UsageAggregationClass):
        logger.warning(f"Dropping deprecated UsageAggregationClass: {item}")
        return None
    else:
        return item


def _raw_mcp_from_obj(obj: dict) -> MetadataChangeProposal:
    """An MCP whose aspect stays the JSON the file holds, with no typed round trip."""
    aspect = obj.get("aspect")
    if isinstance(aspect, dict) and "json" in aspect:
        # The emitter sends a PATCH only with the JSON Patch content type.
        content_type = (
            JSON_PATCH_CONTENT_TYPE
            if obj.get("changeType") == ChangeTypeClass.PATCH
            else JSON_CONTENT_TYPE
        )
        obj = {
            **obj,
            "aspect": {
                "contentType": content_type,
                "value": json.dumps(aspect["json"]),
            },
        }
    return MetadataChangeProposal.from_obj(obj)


def read_metadata_file(
    file: pathlib.Path,
) -> Iterable[
    Union[
        MetadataChangeEvent,
        MetadataChangeProposal,
        MetadataChangeProposalWrapper,
    ]
]:
    """Read a metadata file; each MetadataChangeEvent with aspects is read as one MCP per aspect."""
    # Decided here, not in the generator: a generator only sees the frame that iterates it.
    warn_on_mce = not called_from_datahub()
    return _read_metadata_file_as_mcps(file, warn_on_mce)


def _read_metadata_file_as_mcps(
    file: pathlib.Path, warn_on_mce: bool
) -> Iterator[
    Union[
        MetadataChangeEvent,
        MetadataChangeProposal,
        MetadataChangeProposalWrapper,
    ]
]:
    for item in _read_metadata_file_raw(file):
        if isinstance(item, MetadataChangeEvent):
            if warn_on_mce:
                warn_on_mce = False
                warn_deprecated(_READ_MCE_FILE_DEPRECATION_MESSAGE)
            yield from _mce_as_mcps(item)
        else:
            yield item


def _mce_as_mcps(
    mce: MetadataChangeEvent,
) -> List[Union[MetadataChangeEvent, MetadataChangeProposalWrapper]]:
    """Return the MCE's MCPs, or the MCE itself when it has no aspects or cannot be converted."""
    try:
        mcps = list(mcps_from_mce(mce))
    except Exception as e:
        # Kept as it is so one bad record does not fail the whole file.
        logger.warning(
            f"Could not convert the MetadataChangeEvent for {mce.proposedSnapshot.urn} "
            f"to MCPs; keeping it as it is: {e}"
        )
        return [mce]
    # An MCE without aspects has no MCPs; keep it so it is not silently lost.
    return [*mcps] if mcps else [mce]


def _read_metadata_file_raw(
    file: pathlib.Path,
) -> Iterator[
    Union[
        MetadataChangeEvent,
        MetadataChangeProposal,
        MetadataChangeProposalWrapper,
    ]
]:
    """Read a metadata file as written, MetadataChangeEvents included (for golden-file checks)."""
    with file.open("r") as f:
        for obj in json.load(f):
            item = from_obj_for_file(obj)
            if item:
                yield item
