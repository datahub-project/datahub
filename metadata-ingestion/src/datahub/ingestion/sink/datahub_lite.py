import logging
import os
from typing import List, Tuple, Union

from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import RecordEnvelope
from datahub.ingestion.api.sink import Sink, SinkReport, WriteCallback
from datahub.lite.lite_util import LiteLocalConfig, get_datahub_lite
from datahub.metadata.com.linkedin.pegasus2avro.mxe import (
    MetadataChangeEvent,
    MetadataChangeProposal,
)

logger = logging.getLogger(__name__)


class DataHubLiteSinkConfig(LiteLocalConfig):
    type: str = "sqlite"
    config: dict = {"file": os.path.expanduser("~/.datahub/lite/datahub.db")}


class DataHubLiteSink(Sink[DataHubLiteSinkConfig, SinkReport]):
    def __post_init__(self) -> None:
        self.datahub_lite = get_datahub_lite(self.config.model_dump())
        self._pending: List[Tuple[RecordEnvelope, WriteCallback]] = []

    def write_record_async(
        self,
        record_envelope: RecordEnvelope[
            Union[
                MetadataChangeEvent,
                MetadataChangeProposal,
                MetadataChangeProposalWrapper,
            ]
        ],
        write_callback: WriteCallback,
    ) -> None:
        record = record_envelope.record
        if not isinstance(record, (MetadataChangeEvent, MetadataChangeProposalWrapper)):
            self.report.report_warning(f"datahub-local does not support {type(record)}")
            return

        self._pending.append((record_envelope, write_callback))
        if len(self._pending) >= self.datahub_lite.write_batch_size:
            self.flush()

    def flush(self) -> None:
        pending, self._pending = self._pending, []
        if pending:
            self._write(pending)

    def _write(self, pending: List[Tuple[RecordEnvelope, WriteCallback]]) -> None:
        try:
            if len(pending) == 1:
                self.datahub_lite.write(pending[0][0].record)
            else:
                self.datahub_lite.write_batch(
                    [envelope.record for envelope, _ in pending]
                )
        except Exception as e:
            # An OSError means that the storage failed, not a record, and splitting
            # would only repeat it for every record.
            if len(pending) > 1 and not isinstance(e, OSError):
                # Nothing was written. Narrow the failure down to the records that
                # cause it, so that the others are still stored.
                middle = len(pending) // 2
                self._write(pending[:middle])
                self._write(pending[middle:])
                return
            for record_envelope, write_callback in pending:
                self.report.report_failure(
                    f"{record_envelope.metadata}: {type(e)}: {e}"
                )
                if write_callback:
                    write_callback.on_failure(record_envelope, e, {})
        else:
            for record_envelope, write_callback in pending:
                self.report.report_record_written(record_envelope)
                if write_callback:
                    write_callback.on_success(record_envelope, success_metadata={})

    def close(self):
        if self.datahub_lite:
            self.flush()
            self.datahub_lite.close()
