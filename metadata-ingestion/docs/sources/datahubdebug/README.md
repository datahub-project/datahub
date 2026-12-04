## Overview

DataHub Debug is a DataHub utility or metadata-focused integration. Learn more in the [official DataHub Debug documentation](https://datahub.com/docs/).

The DataHub integration for DataHub Debug covers metadata entities and operational objects relevant to this connector. It is a diagnostic utility for inspecting DataHub state and does not import additional source metadata.

## Concept Mapping

| Source Concept    | DataHub Concept               | Notes                                                                         |
| ----------------- | ----------------------------- | ----------------------------------------------------------------------------- |
| `dns_probe_url`   | _(none; no metadata emitted)_ | DNS/HTTP network probe of the URL from the executor; results are logged only. |
| Diagnostic output | Operational debugging signal  | Used for troubleshooting and validation, not catalog enrichment.              |
