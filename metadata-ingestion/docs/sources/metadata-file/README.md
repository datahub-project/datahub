## Overview

Metadata File is a storage and lakehouse platform. Learn more in the [official Metadata File documentation](https://datahub.com/docs/).

The DataHub integration for Metadata File covers file/lakehouse metadata entities such as datasets, paths, and containers. It also captures stateful deletion detection.

## Concept Mapping

| Metadata File Concept                                   | DataHub Concept                               | Notes                                                                                                                          |
| ------------------------------------------------------- | --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| JSON file, or folder of files matching `file_extension` | Ingestion input                               | `path` can be a local file or folder, or a remote URL; the file is a JSON array of records (a single object is also accepted). |
| MetadataChangeProposal record (`aspect` key)            | The aspect on the entity named in `entityUrn` | Replayed as-is, any entity type and aspect; `aspect` config limits ingestion to one aspect name.                               |
| MetadataChangeEvent record (`proposedSnapshot` key)     | One aspect per snapshot aspect                | Deprecated; converted to MCPs with a warning.                                                                                  |
| Usage aggregation record (`bucket` key)                 | Not ingested                                  | Deprecated format; dropped with a warning.                                                                                     |
