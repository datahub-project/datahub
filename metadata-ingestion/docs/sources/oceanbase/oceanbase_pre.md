### Overview

Use the OceanBase source to ingest relational metadata from OceanBase MySQL-mode tenants, including tables, views, partition schemes, and optional lineage and profiling signals.

The source reuses DataHub's MySQL-compatible SQLAlchemy extraction path and emits assets under the OceanBase platform (`urn:li:dataPlatform:oceanbase`).

### Prerequisites

- A MySQL-mode tenant. Oracle-mode tenants speak a different protocol and are not supported.
- Network access to the OceanBase host and port. The observer's SQL port is `2881` by default; OBProxy listens on `2883` by default.
- A user in the tenant with metadata access to the target databases (typically `SELECT` and `SHOW VIEW`). Use a user of the tenant you want to ingest, not the `sys` tenant, which holds the cluster's own system databases.
- The tenant name in `username` when you connect through OBProxy, in the form `user@tenant` or `user@tenant#cluster`. Connecting directly to an observer needs only the user name. DataHub escapes the `@` and `#` for you.
- Authentication details configured in the recipe (`username` and `password`).
