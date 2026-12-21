## Overview

[HubSpot](https://www.hubspot.com/) is a customer platform for marketing, sales and service. Its CRM stores records in standard objects such as contacts, companies and deals, and in custom objects, each described by a set of properties. The [HubSpot developer documentation](https://developers.hubspot.com/docs/api-reference/overview) describes the APIs this source plugin reads.

The DataHub integration ingests the data model of a HubSpot account: CRM objects with their properties, association labels as foreign keys, pipelines and stages, segments (lists), forms, workflows, HubDB tables, users and teams, and, in beta, dashboards and reports. It emits lineage from forms to the properties they fill, from filtered properties to segments, from the properties each workflow action reads to those it writes, and from the properties a calculation formula reads. In beta, it also emits lineage between CRM objects and the apps they sync with through HubSpot data sync. Ownership, tags for property groups and data sensitivity, record-count profiling and stateful deletion are supported.

## Concept Mapping

| HubSpot concept            | DataHub entity | Subtype                             | Notes                                                                                  |
| -------------------------- | -------------- | ----------------------------------- | -------------------------------------------------------------------------------------- |
| Account (portal)           | Container      | Account                             | Root of every browse path; set `platform_instance` per account when you ingest several |
| Entity family              | Container      | Folder                              | CRM Objects, Segments, Forms, Workflows, HubDB, Reports                                |
| Standard CRM object        | Dataset        | CRM Object                          | Named by its API plural name, for example `contacts`                                   |
| Custom object              | Dataset        | Custom CRM Object                   | Named by its API name                                                                  |
| Property                   | Schema field   | —                                   | Options, pipeline stages and formulas in the description                               |
| Association label          | Foreign key    | —                                   | Between the `hs_object_id` fields of both objects                                      |
| Segment (list)             | Dataset        | Segment                             | `segments.<list id>`, filter stored as view logic                                      |
| Form                       | Dataset        | Form                                | `forms.<form id>`, one field per form field                                            |
| Workflow                   | DataFlow       | Workflow                            | One per workflow                                                                       |
| Enrollment trigger, action | DataJob        | Enrollment Trigger, Workflow Action | Inputs and outputs from the properties read and written                                |
| HubDB table                | Dataset        | HubDB Table                         | `hubdb.<table name>`, foreign id columns as foreign keys                               |
| User                       | CorpUser       | —                                   | Keyed by email; opt-in with `include_users_and_teams`                                  |
| Team                       | CorpGroup      | —                                   | Opt-in; users get group membership                                                     |
| Report (beta)              | Chart          | Report                              |                                                                                        |
| Dashboard (beta)           | Dashboard      | Dashboard                           | Contains its reports                                                                   |
