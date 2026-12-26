If you were using `database_alias` in one of your other ingestions to rename your databases to something else based on business needs you can rename them in superset also

```yml
source:
  type: superset
  config:
    # Coordinates
    connect_uri: http://localhost:8088

    # Credentials
    username: user
    password: pass
    provider: ldap
    database_alias:
      example_name_1: business_name_1
      example_name_2: business_name_2

sink:
  # sink configs
```

### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

#### Platform instance

If you ingest from more than one Superset deployment, set `platform_instance` to keep them apart. Dashboards, charts and datasets then get the instance in their URNs and in a `dataPlatformInstance` aspect, so DataHub's Navigate panel lists each deployment under its own instance instead of "Default".

Setting `platform_instance` on an existing recipe changes dataset URNs, and datasets ingested under the old URNs remain in DataHub. Follow the migration steps in `breaking-changes.md` before you change the value.

```yml
source:
  type: superset
  config:
    platform_instance: analytics_prod
```

#### Lineage to a warehouse with a platform instance

The source links each Superset dataset to the warehouse tables it reads: the table of a physical dataset, and the tables in the SQL of a virtual dataset. It builds the table URN from the Superset database name, the schema and the table name. If the warehouse was ingested with a `platform_instance`, that URN does not match the ingested table, and the lineage points at an empty dataset.

List such databases in `database_to_platform_instance`, keyed by the Superset database name:

- `platform_instance` and `env` are the values from the ingestion recipe of the warehouse. `env` defaults to `PROD`, not to the `env` of this recipe.
- `include_database_name: false` leaves the Superset database name out of the table name. Use it for a warehouse whose table URNs are `schema.table`, such as ClickHouse or MySQL.

```yml
source:
  type: superset
  config:
    database_to_platform_instance:
      # ClickHouse ingested with platform_instance: my_instance.
      # Upstream tables become my_instance.<schema>.<table>.
      Warehouse:
        platform_instance: my_instance
        include_database_name: false
      # Postgres ingested with platform_instance: pg1 and env: DEV.
      # Upstream tables become pg1.analytics.<schema>.<table>.
      analytics:
        platform_instance: pg1
        env: DEV
```

A database that is not listed keeps the URNs it has today. `database_alias` still renames the database of a listed database.

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

### Troubleshooting

If ingestion fails, validate credentials, permissions, connectivity, and scope filters first. Then review ingestion logs for source-specific errors and adjust configuration accordingly.
