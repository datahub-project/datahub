### Overview

The `hubspot` source plugin ingests the data model of one HubSpot account. It reads object and property definitions, not CRM records: record values never leave HubSpot, and the only record-derived figure is the record count per object when profiling is on.

Forms, workflows and reporting are read from HubSpot's `2027-03` API release, which HubSpot publishes as `2027-03-beta` until it becomes generally available. The release is set by `preview_api_version`; the CRM APIs use `api_version`, which defaults to `2026-09`.

### Prerequisites

#### Credential

The source plugin authenticates with either:

- **An access token** (`access_token`): a [service key](https://developers.hubspot.com/docs/apps/developer-platform/build-apps/authentication/account-service-keys) or a legacy private app token. Creating one needs a Super Admin, or a user with access to the account's developer tools.
- **OAuth** (`oauth`): the client id and client secret of a HubSpot app, and a refresh token from that app's install in the account. The source plugin refreshes the access token itself.

If you cannot create a credential in your production account, a free [developer test account](https://developers.hubspot.com/docs/getting-started/account-types) lets you try the source plugin first.

#### Scopes

Grant read scopes only. Each family of metadata needs its own scopes; turn off the matching `include_*` option for any family you do not grant.

| Metadata                                     | Scopes                                                                                                                                        | Option                                                           |
| -------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------- |
| Standard objects and properties              | `crm.schemas.contacts.read`, `crm.schemas.companies.read`, `crm.schemas.deals.read` and the other `crm.schemas.<object>.read` scopes you want | `object_pattern`                                                 |
| Custom objects                               | `crm.schemas.custom.read`                                                                                                                     | `include_custom_objects`                                         |
| Pipelines, association labels, record counts | `crm.objects.<object>.read` for each object                                                                                                   | `include_pipelines`, `include_associations`, `profiling.enabled` |
| Segments                                     | `crm.lists.read`                                                                                                                              | `include_lists`                                                  |
| Forms                                        | `forms`                                                                                                                                       | `include_forms`                                                  |
| Workflows                                    | `automation`                                                                                                                                  | `include_workflows`                                              |
| HubDB tables                                 | `hubdb`                                                                                                                                       | `include_hubdb`                                                  |
| Users and owners                             | `settings.users.read`                                                                                                                         | `include_users_and_teams`, `include_ownership`                   |
| Teams                                        | `settings.users.teams.read`                                                                                                                   | `include_users_and_teams`                                        |
| Dashboards and reports (beta)                | `reporting.full.read`, and the account must be enrolled in the reporting beta                                                                 | `include_reports`                                                |
| Data sync lineage (beta)                     | `data_sync.read`, and the account must be enrolled in the data sync beta                                                                      | `include_data_sync`                                              |

Custom objects and sensitive data are Enterprise features; on other tiers those parts are empty, the report carries a warning for sensitive properties, and the run continues. Set `include_sensitive_properties: false` to avoid the warning.
