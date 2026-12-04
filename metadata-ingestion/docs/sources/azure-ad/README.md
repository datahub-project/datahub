## Overview

Microsoft Entra ID is an identity and access management platform. Learn more in the [official Microsoft Entra ID documentation](https://learn.microsoft.com/entra/identity/).

The DataHub integration for Microsoft Entra ID covers identity entities such as users, groups, and memberships. It also captures stateful deletion detection.

## Concept Mapping

| Microsoft Entra ID Concept                                                                              | DataHub Concept                                    | Notes                                                                                                                                                                         |
| ------------------------------------------------------------------------------------------------------- | -------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| User                                                                                                    | [CorpUser](../../metamodel/entities/corpuser.md)   | URN from `userPrincipalName` by default (`azure_ad_response_to_username_attr` / `_regex`); filtered by `users_pattern`.                                                       |
| User profile (`displayName`, `givenName`, `surname`, `mail`, `jobTitle`, `department`, `usageLocation`) | CorpUserInfo aspect                                | `usageLocation` maps to country code; `companyName` and any `user_select_attributes` become custom properties.                                                                |
| User `accountEnabled`                                                                                   | CorpUserStatus aspect                              | `false` maps to `SUSPENDED` (and `active: false`); otherwise `ACTIVE`.                                                                                                        |
| Group                                                                                                   | [CorpGroup](../../metamodel/entities/corpGroup.md) | URN from `displayName` by default (`azure_ad_response_to_groupname_attr` / `_regex`); filtered by `groups_pattern`. Display name, description and `mail` go to CorpGroupInfo. |
| Group membership                                                                                        | GroupMembership aspect on the user                 | When `ingest_group_membership` is enabled; members of nested groups are flattened into the top-level group.                                                                   |
| Source system                                                                                           | Origin aspect                                      | Set to `EXTERNAL` / `AZURE_AD` on every user and group.                                                                                                                       |
