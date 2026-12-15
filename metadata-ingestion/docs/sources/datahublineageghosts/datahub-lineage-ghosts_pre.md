### Overview

A ghost is a dataset that lineage points at but that no source plugin ingested. It is missing, soft-deleted, or exists only because lineage created it, so it has no schema, owners or documentation. The lineage graph hides ghosts by default.

Most ghosts come from a consumer, such as a BI tool, Spark or Airflow, that built the dataset URN with a different platform instance than the source plugin that ingested the table. For each ghost, this source searches for an ingested dataset with the same name whose only difference is the platform instance, and reports it.

### Prerequisites

The source reads from the DataHub instance it runs against. The actor needs read access to datasets and data jobs. It writes nothing.
