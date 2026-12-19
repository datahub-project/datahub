


# LDAP

## Overview

Ldap is an identity and access management platform. Learn more in the [official Ldap documentation](https://ldap.com/).

The DataHub integration for Ldap covers identity entities such as users, groups, and memberships. It also captures stateful deletion detection.

## Concept Mapping

| Source Concept                                                                                               | DataHub Concept                                                  | Notes                                                                                                                                                                                                                                |
| ------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Entry with object class `inetOrgPerson`, `posixAccount` or `person`                                          | [Corp User](../../metamodel/entities/corpuser.md) (subtype: —)   | URN from `sAMAccountName` by default (`user_attrs_map.urn`), or the email when `use_email_as_username` is enabled. Users missing a first or last name (`givenName` or `sn`) are dropped by default (`drop_missing_first_last_name`). |
| User attributes (`cn`, `givenName`, `sn`, `displayName`, `mail`, `title`, `departmentNumber`, `countryCode`) | CorpUserInfo aspect                                              | Attribute names are configurable with `user_attrs_map`; attributes in `custom_props_list` become custom properties.                                                                                                                  |
| User `manager`                                                                                               | CorpUserInfo `managerUrn`                                        | The manager DN is looked up and linked as a CorpUser.                                                                                                                                                                                |
| User `userAccountControl`                                                                                    | CorpUserStatus aspect                                            | Account-disabled flag maps to `SUSPENDED` (and `active: false`); attribute is configurable with `user_attrs_map.accountStatus`, where `true`, `1`, `yes` or `disabled` map to `SUSPENDED`.                                           |
| User `memberOf`                                                                                              | GroupMembership aspect on the user                               | Each group DN maps to a CorpGroup URN using its first RDN value.                                                                                                                                                                     |
| Entry with object class `posixGroup`, `organizationalUnit`, `groupOfNames` or `group`                        | [Corp Group](../../metamodel/entities/corpGroup.md) (subtype: —) | URN from `cn` by default (`group_attrs_map.urn`), or the group's email when `use_email_as_username` is enabled; `mail`, `name` and `info` map to email, display name and description.                                                |
| Group `uniqueMember` / `owner`                                                                               | CorpGroupInfo members / admins                                   | Each DN maps to a CorpUser URN using its first RDN value. These are deprecated fields; DataHub shows group membership from the users' `memberOf`.                                                                                    |


## Module `ldap`
![GA](https://img.shields.io/badge/support%20status-GA-brightgreen)


### Important Capabilities
| Capability | Status | Notes |
| ---------- | ------ | ----- |
| [Detect Deleted Entities](../../../../metadata-ingestion/docs/dev_guides/stateful.md#stale-entity-removal) | ✅ | Enabled by default via stateful ingestion. |
| [Platform Instance](../../../platform-instances.md) | ❌ | Users and groups have no platform instance. |

### Overview

The `ldap` module ingests metadata from Ldap into DataHub. It is intended for production ingestion workflows and module-specific capabilities are documented below.

### Prerequisites

Before running ingestion, ensure network connectivity to the source, valid authentication credentials, and read permissions for metadata APIs required by this module.


### Install the Plugin
```shell
pip install 'acryl-datahub[ldap]'
```

### Starter Recipe
Check out the following recipe to get started with ingestion! See [below](#config-details) for full configuration options.


For general pointers on writing and running a recipe, see our [main recipe guide](../../../../metadata-ingestion/README.md#recipes).
```yaml
source:
  type: "ldap"
  config:
    # Coordinates
    ldap_server: ldap://localhost

    # Credentials
    ldap_user: "cn=admin,dc=example,dc=org"
    ldap_password: "admin"

    # Options
    base_dn: "dc=example,dc=org"

    # TLS Security - Certificate verification is enabled by default
    # Set to false only for testing with self-signed certificates
    # tls_verify: true

sink:
  # sink configs
```

### Config Details

                
#### Options


Note that a `.` is used to denote nested fields in the YAML recipe.


<div className='config-table'>

| Field | Description |
|:--- |:--- |
| <div className="path-line"><span className="path-main">base_dn</span>&nbsp;<abbr title="Required">✅</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | LDAP DN.  |
| <div className="path-line"><span className="path-main">ldap_password</span>&nbsp;<abbr title="Required">✅</abbr></div> <div className="type-name-line"><span className="type-name">string(password)</span></div> | LDAP password.  |
| <div className="path-line"><span className="path-main">ldap_server</span>&nbsp;<abbr title="Required">✅</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | LDAP server URL.  |
| <div className="path-line"><span className="path-main">ldap_user</span>&nbsp;<abbr title="Required">✅</abbr></div> <div className="type-name-line"><span className="type-name">string</span></div> | LDAP user.  |
| <div className="path-line"><span className="path-main">connect_timeout</span></div> <div className="type-name-line"><span className="type-name">number</span></div> | Seconds to wait for the initial network connection to the LDAP server. <div className="default-line default-line-with-docs">Default: <span className="default-value">30.0</span></div> |
| <div className="path-line"><span className="path-main">drop_missing_first_last_name</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | If set to true, any users without first and last names will be dropped. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">filter</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | LDAP extractor filter. <div className="default-line default-line-with-docs">Default: <span className="default-value">(objectClass=&#42;)</span></div> |
| <div className="path-line"><span className="path-main">group_attrs_map</span></div> <div className="type-name-line"><span className="type-name">object</span></div> |  <div className="default-line ">Default: <span className="default-value">&#123;&#125;</span></div> |
| <div className="path-line"><span className="path-main">manager_filter_enabled</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Use LDAP extractor filter to search managers. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">manager_pagination_enabled</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | [deprecated] Use pagination_enabled  <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">page_size</span></div> <div className="type-name-line"><span className="type-name">integer</span></div> | Size of each page to fetch when extracting metadata. <div className="default-line default-line-with-docs">Default: <span className="default-value">20</span></div> |
| <div className="path-line"><span className="path-main">pagination_enabled</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Use pagination while do search query (enabled by default). <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">platform_instance</span></div> <div className="type-name-line"><span className="type-name">One of string, null</span></div> | The instance of the platform that all assets produced by this recipe belong to. This should be unique within the platform. See https://docs.datahub.com/docs/platform-instances/ for more details. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-main">request_timeout</span></div> <div className="type-name-line"><span className="type-name">number</span></div> | Seconds to wait for a response to any single LDAP operation. With pagination enabled this applies per page, not to the whole extraction. <div className="default-line default-line-with-docs">Default: <span className="default-value">300.0</span></div> |
| <div className="path-line"><span className="path-main">tls_verify</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Verify server TLS certificates for LDAPS connections. Disabling in production exposes connections to Man-in-the-Middle attacks (CWE-295). <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |
| <div className="path-line"><span className="path-main">use_email_as_username</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Use email for users' usernames instead of username (disabled by default).             If enabled, the user and group urn would be having email as the id part of the urn. <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-main">user_attrs_map</span></div> <div className="type-name-line"><span className="type-name">object</span></div> |  <div className="default-line ">Default: <span className="default-value">&#123;&#125;</span></div> |
| <div className="path-line"><span className="path-main">env</span></div> <div className="type-name-line"><span className="type-name">string</span></div> | The environment that all assets produced by this connector belong to <div className="default-line default-line-with-docs">Default: <span className="default-value">PROD</span></div> |
| <div className="path-line"><span className="path-main">attrs_list</span></div> <div className="type-name-line"><span className="type-name">One of array, null</span></div> | Retrieved attributes list <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">attrs_list.</span><span className="path-main">string</span></div> <div className="type-name-line"><span className="type-name">string</span></div> |   |
| <div className="path-line"><span className="path-main">custom_props_list</span></div> <div className="type-name-line"><span className="type-name">One of array, null</span></div> | A list of custom attributes to extract from the LDAP provider. <div className="default-line default-line-with-docs">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">custom_props_list.</span><span className="path-main">string</span></div> <div className="type-name-line"><span className="type-name">string</span></div> |   |
| <div className="path-line"><span className="path-main">stateful_ingestion</span></div> <div className="type-name-line"><span className="type-name">One of StatefulStaleMetadataRemovalConfig, null</span></div> |  <div className="default-line ">Default: <span className="default-value">None</span></div> |
| <div className="path-line"><span className="path-prefix">stateful_ingestion.</span><span className="path-main">enabled</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Whether or not to enable stateful ingest. Default: True if a pipeline_name is set and either a datahub-rest sink or `datahub_api` is specified, otherwise False <div className="default-line default-line-with-docs">Default: <span className="default-value">False</span></div> |
| <div className="path-line"><span className="path-prefix">stateful_ingestion.</span><span className="path-main">fail_safe_threshold</span></div> <div className="type-name-line"><span className="type-name">number</span></div> | Prevents large amount of soft deletes & the state from committing from accidental changes to the source configuration if the relative change percent in entities compared to the previous state is above the 'fail_safe_threshold'. <div className="default-line default-line-with-docs">Default: <span className="default-value">75.0</span></div> |
| <div className="path-line"><span className="path-prefix">stateful_ingestion.</span><span className="path-main">remove_stale_metadata</span></div> <div className="type-name-line"><span className="type-name">boolean</span></div> | Soft-deletes the entities present in the last successful run but missing in the current run with stateful_ingestion enabled. <div className="default-line default-line-with-docs">Default: <span className="default-value">True</span></div> |

</div>




#### Schema


The [JSONSchema](https://json-schema.org/) for this configuration is inlined below.


```javascript
{
  "$defs": {
    "StatefulStaleMetadataRemovalConfig": {
      "additionalProperties": false,
      "description": "Base specialized config for Stateful Ingestion with stale metadata removal capability.",
      "properties": {
        "enabled": {
          "default": false,
          "description": "Whether or not to enable stateful ingest. Default: True if a pipeline_name is set and either a datahub-rest sink or `datahub_api` is specified, otherwise False",
          "title": "Enabled",
          "type": "boolean"
        },
        "remove_stale_metadata": {
          "default": true,
          "description": "Soft-deletes the entities present in the last successful run but missing in the current run with stateful_ingestion enabled.",
          "title": "Remove Stale Metadata",
          "type": "boolean"
        },
        "fail_safe_threshold": {
          "default": 75.0,
          "description": "Prevents large amount of soft deletes & the state from committing from accidental changes to the source configuration if the relative change percent in entities compared to the previous state is above the 'fail_safe_threshold'.",
          "maximum": 100.0,
          "minimum": 0.0,
          "title": "Fail Safe Threshold",
          "type": "number"
        }
      },
      "title": "StatefulStaleMetadataRemovalConfig",
      "type": "object"
    }
  },
  "additionalProperties": false,
  "description": "Config used by the LDAP Source.",
  "properties": {
    "env": {
      "default": "PROD",
      "description": "The environment that all assets produced by this connector belong to",
      "title": "Env",
      "type": "string"
    },
    "platform_instance": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "The instance of the platform that all assets produced by this recipe belong to. This should be unique within the platform. See https://docs.datahub.com/docs/platform-instances/ for more details.",
      "title": "Platform Instance"
    },
    "stateful_ingestion": {
      "anyOf": [
        {
          "$ref": "#/$defs/StatefulStaleMetadataRemovalConfig"
        },
        {
          "type": "null"
        }
      ],
      "default": null
    },
    "ldap_server": {
      "description": "LDAP server URL.",
      "title": "Ldap Server",
      "type": "string"
    },
    "ldap_user": {
      "description": "LDAP user.",
      "title": "Ldap User",
      "type": "string"
    },
    "ldap_password": {
      "description": "LDAP password.",
      "format": "password",
      "title": "Ldap Password",
      "type": "string",
      "writeOnly": true
    },
    "connect_timeout": {
      "default": 30.0,
      "description": "Seconds to wait for the initial network connection to the LDAP server.",
      "title": "Connect Timeout",
      "type": "number"
    },
    "request_timeout": {
      "default": 300.0,
      "description": "Seconds to wait for a response to any single LDAP operation. With pagination enabled this applies per page, not to the whole extraction.",
      "title": "Request Timeout",
      "type": "number"
    },
    "base_dn": {
      "description": "LDAP DN.",
      "title": "Base Dn",
      "type": "string"
    },
    "filter": {
      "default": "(objectClass=*)",
      "description": "LDAP extractor filter.",
      "title": "Filter",
      "type": "string"
    },
    "attrs_list": {
      "anyOf": [
        {
          "items": {
            "type": "string"
          },
          "type": "array"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "Retrieved attributes list",
      "title": "Attrs List"
    },
    "custom_props_list": {
      "anyOf": [
        {
          "items": {
            "type": "string"
          },
          "type": "array"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "description": "A list of custom attributes to extract from the LDAP provider.",
      "title": "Custom Props List"
    },
    "drop_missing_first_last_name": {
      "default": true,
      "description": "If set to true, any users without first and last names will be dropped.",
      "title": "Drop Missing First Last Name",
      "type": "boolean"
    },
    "page_size": {
      "default": 20,
      "description": "Size of each page to fetch when extracting metadata.",
      "title": "Page Size",
      "type": "integer"
    },
    "manager_filter_enabled": {
      "default": true,
      "description": "Use LDAP extractor filter to search managers.",
      "title": "Manager Filter Enabled",
      "type": "boolean"
    },
    "manager_pagination_enabled": {
      "default": true,
      "description": "[deprecated] Use pagination_enabled ",
      "title": "Manager Pagination Enabled",
      "type": "boolean"
    },
    "pagination_enabled": {
      "default": true,
      "description": "Use pagination while do search query (enabled by default).",
      "title": "Pagination Enabled",
      "type": "boolean"
    },
    "use_email_as_username": {
      "default": false,
      "description": "Use email for users' usernames instead of username (disabled by default).             If enabled, the user and group urn would be having email as the id part of the urn.",
      "title": "Use Email As Username",
      "type": "boolean"
    },
    "tls_verify": {
      "default": true,
      "description": "Verify server TLS certificates for LDAPS connections. Disabling in production exposes connections to Man-in-the-Middle attacks (CWE-295).",
      "title": "Tls Verify",
      "type": "boolean"
    },
    "user_attrs_map": {
      "additionalProperties": true,
      "default": {},
      "title": "User Attrs Map",
      "type": "object"
    },
    "group_attrs_map": {
      "additionalProperties": true,
      "default": {},
      "title": "Group Attrs Map",
      "type": "object"
    }
  },
  "required": [
    "ldap_server",
    "ldap_user",
    "ldap_password",
    "base_dn"
  ],
  "title": "LDAPSourceConfig",
  "type": "object"
}
```





### Capabilities

Use the **Important Capabilities** table above as the source of truth for supported features and whether additional configuration is required.

LDAP ingestion emits both `corpUserInfo.active` and the `corpUserStatus` aspect for each user (`ACTIVE` or `SUSPENDED`). For Active Directory deployments, disabled accounts are detected via the `userAccountControl` attribute (bit `0x2`). Override the LDAP attribute used for status mapping with `user_attrs_map.accountStatus` (default: `userAccountControl`).

### Limitations

Module behavior is constrained by source APIs, permissions, and metadata exposed by the platform. Refer to capability notes for unsupported or conditional features.

### Troubleshooting

If ingestion fails, validate credentials, permissions, connectivity, and scope filters first. Then review ingestion logs for source-specific errors and adjust configuration accordingly.


### Code Coordinates
- Class Name: `datahub.ingestion.source.ldap.LDAPSource`
- Browse on [GitHub](https://github.com/datahub-project/datahub/blob/master/metadata-ingestion/src/datahub/ingestion/source/ldap.py)


:::tip Questions?

If you've got any questions on configuring ingestion for LDAP, feel free to ping us on [our Slack](https://datahub.com/slack).
:::



:::note 💡 **Contributing to this documentation**
This page is auto-generated from the underlying source code. To make changes, please edit the relevant source files in the [metadata-ingestion](https://github.com/datahub-project/datahub/tree/master/metadata-ingestion) directory. 

**Tip:** For quick typo fixes or documentation updates, you can click the ✏️ **Edit** icon directly in the GitHub UI to open a Pull Request. For larger changes and PR naming conventions, please refer to our [Contributing Guide](/docs/contributing).
:::
