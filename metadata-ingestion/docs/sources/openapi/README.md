## Overview

OpenAPI is a documentation or collaboration platform. Learn more in the [official OpenAPI documentation](https://www.openapis.org/).

The DataHub integration for OpenAPI covers document/workspace entities and hierarchy context for knowledge assets. It also captures tags.

## Concept Mapping

| Source Concept                                 | DataHub Concept                                                          | Notes                                                                                                                               |
| ---------------------------------------------- | ------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------- |
| `"OpenApi"`                                    | [Data Platform](../../metamodel/entities/dataPlatform.md) (subtype: —)   | Dataset URNs use `urn:li:dataPlatform:OpenApi`.                                                                                     |
| API endpoint (path)                            | [Dataset](../../metamodel/entities/dataset.md) (subtype: `API Endpoint`) | One per path, named `<name>.<path>`; paths in `ignore_endpoints` are skipped.                                                       |
| Endpoint description                           | `datasetProperties`                                                      | Display name is the path with `/` replaced by `.`.                                                                                  |
| Request / response schema                      | `schemaMetadata`                                                         | From the spec, then examples, then a live GET call when `enable_api_calls_for_schema_extraction` (default `true`).                  |
| Operation `tags`                               | [Tag](../../metamodel/entities/tag.md) (subtype: —)                      | Attached to the endpoint dataset in `globalTags`.                                                                                   |
| API paths in source code (`openapi-consumers`) | `applicationLineage`                                                     | Links an [Application](../../metamodel/entities/application.md) to each [API](../../metamodel/entities/api.md) that its code calls. |
