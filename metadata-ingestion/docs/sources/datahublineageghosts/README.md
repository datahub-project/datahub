## Overview

The DataHub lineage ghosts report checks the lineage stored in your own DataHub instance. It lists the datasets that lineage points at but no source plugin ingested, and where each one was ingested instead. You can read more about lineage in the [lineage documentation](https://docs.datahub.com/docs/generated/lineage/lineage-feature-guide).

The report reads lineage and emits no metadata. Its results are the ingestion run report: a count of ghost datasets per platform, and for each ghost the ingested dataset with the same name under another platform instance.

## Concept Mapping

| Source Concept                         | DataHub Concept | Notes                                                                     |
| -------------------------------------- | --------------- | ------------------------------------------------------------------------- |
| Lineage edge to a dataset              | Lineage edges   | Read from `upstreamLineage` and `dataJobInputOutput`. Nothing is written. |
| Dataset that no source plugin ingested | Dataset         | Reported as a ghost: missing, soft-deleted, or created only by lineage.   |
