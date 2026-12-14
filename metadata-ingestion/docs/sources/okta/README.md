## Overview

Okta is an identity and access management platform. Learn more in the [official Okta documentation](https://www.okta.com/).

The DataHub integration for Okta covers identity entities such as users, groups, and memberships. It also captures stateful deletion detection.

## Concept Mapping

| Source Concept                                                                                       | DataHub Concept                                                  | Notes                                                                                                                                                                                                                |
| ---------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| User                                                                                                 | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —)   | URN from the profile `email` by default (`okta_profile_to_username_attr` / `_regex`). `DEPROVISIONED` and `SUSPENDED` users are skipped unless `include_deprovisioned_users` / `include_suspended_users` is enabled. |
| User profile (`displayName`, `firstName`, `lastName`, `email`, `title`, `countryCode`, `department`) | CorpUserInfo aspect                                              | All other non-empty profile attributes become custom properties.                                                                                                                                                     |
| User status                                                                                          | CorpUserStatus aspect                                            | `SUSPENDED`, `DEPROVISIONED` and `LOCKED_OUT` map to `SUSPENDED` (and `active: false`); other statuses map to `ACTIVE`.                                                                                              |
| Group                                                                                                | [Corp Group](../../metamodel/entities/corpGroup.md) (subtype: —) | URN from the group profile `name` by default (`okta_profile_to_group_name_attr` / `_regex`); description goes to CorpGroupInfo.                                                                                      |
| Group membership                                                                                     | GroupMembership aspect on the user                               | When `ingest_group_membership` is enabled. With `skip_users_without_a_group`, users in no ingested group are dropped.                                                                                                |
| Source system                                                                                        | Origin aspect                                                    | Set to `EXTERNAL` / `OKTA` on every user and group.                                                                                                                                                                  |

Users and groups can be narrowed on the Okta side with `okta_users_filter` / `okta_users_search` and `okta_groups_filter` / `okta_groups_search`.
