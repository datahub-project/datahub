import dataclasses
from dataclasses import field as dataclass_field

from datahub.ingestion.source.data_lake_common.unstructured.report import (
    UnstructuredSourceReport,
)
from datahub.utilities.lossy_collections import LossyList


@dataclasses.dataclass
class DataLakeSourceReport(UnstructuredSourceReport):
    files_scanned = 0
    filtered: LossyList[str] = dataclass_field(default_factory=LossyList)
    folders_scanned: int = 0

    def report_file_scanned(self) -> None:
        self.files_scanned += 1

    def report_folder_scanned(self) -> None:
        self.folders_scanned += 1

    def report_file_dropped(self, file: str) -> None:
        self.filtered.append(file)
