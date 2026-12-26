### Overview

The `openapi-consumers` source answers "which applications call this API?". It scans the source code of an application for the paths of the APIs in one or more OpenAPI specifications, and emits lineage from the application to the APIs it consumes. The code is read, never built or executed, and is not stored in DataHub.

### Prerequisites

- An OpenAPI v2 or v3 specification of each API, as a file or URL.
- The source code, as a local directory or a Git repository that can be cloned with read access.
- A DataHub server that supports the `api` entity. This source does not create API or application details: register the APIs under the same `name`, or the lineage points to entities without properties.
