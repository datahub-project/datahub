## Overview

DataHub Debug is a DataHub utility or metadata-focused integration. Learn more in the [official DataHub Debug documentation](https://datahub.com/docs/).

The DataHub integration for DataHub Debug covers metadata entities and operational objects relevant to this connector. It is a diagnostic utility for inspecting DataHub state and does not import additional source metadata.

## Concept Mapping

| Source Concept  | DataHub Concept               | Notes                                                                                                                                                |
| --------------- | ----------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| `dns_probe_url` | _(none; no metadata emitted)_ | DNS and network probe of the URL from the executor, for troubleshooting; results are only logged. Runs when `dns_probe_url` is set (default `None`). |
