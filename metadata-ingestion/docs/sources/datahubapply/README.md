## Overview

DataHub Apply is a DataHub utility or metadata-focused integration. Learn more in the [official DataHub Apply documentation](https://datahub.com/docs/).

The DataHub integration for DataHub Apply covers metadata entities and operational objects relevant to this connector. It applies metadata from YAML/JSON files to existing DataHub entities.

## Concept Mapping

| Source Concept                             | DataHub Concept                                           | Notes                                                                                                                                                       |
| ------------------------------------------ | --------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Apply operation input                      | Metadata Change Proposal (MCP) updates                    | Input drives metadata updates rather than discovery.                                                                                                        |
| Asset target list                          | Container, plus the Datasets / Containers nested under it | Targets are container URNs selected explicitly in recipe configuration; the change is applied to the container and to every Dataset and Container under it. |
| Ownership / domain / tag / term assignment | Ownership, Domain, GlobalTags, GlossaryTerms aspects      | Applied directly to existing DataHub entities.                                                                                                              |
