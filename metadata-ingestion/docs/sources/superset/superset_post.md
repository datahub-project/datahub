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

#### Owners

By default, the owners and the last editor of a dashboard, chart or dataset become DataHub users keyed by their Superset email, for example `urn:li:corpuser:john.doe@example.com`.

If your DataHub users are keyed by login, set `owner_username_instead_of_email` so that the URNs use the Superset username instead, for example `urn:li:corpuser:jdoe`. The source then reads the usernames from `/api/v1/security/users/`:

- Superset serves this endpoint when `FAB_ADD_SECURITY_API = True`. Superset 6.0 sets it by default. On earlier versions, add it to `superset_config.py`.
- The ingestion user needs permission to list users, which the `Admin` role has.

A user that the endpoint does not return keeps the email in the URN. If the endpoint answers with an error status, for example 403 when the ingestion user may not list users, the run reports a warning, and the users that were not read keep the email.

```yml
source:
  type: superset
  config:
    owner_username_instead_of_email: true
```

#### Platform instance

If you ingest from more than one Superset deployment, set `platform_instance` to keep them apart. Dashboards, charts and datasets then get the instance in their URNs and in a `dataPlatformInstance` aspect, so DataHub's Navigate panel lists each deployment under its own instance instead of "Default".

Setting `platform_instance` on an existing recipe changes dataset URNs, and datasets ingested under the old URNs remain in DataHub. Follow the migration steps in `breaking-changes.md` before you change the value.

```yml
source:
  type: superset
  config:
    platform_instance: analytics_prod
```

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

### Troubleshooting

If ingestion fails, validate credentials, permissions, connectivity, and scope filters first. Then review ingestion logs for source-specific errors and adjust configuration accordingly.
