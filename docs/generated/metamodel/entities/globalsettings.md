# GlobalSettings
Global settings for an the platform


## Technical Reference Guide

The sections above provide an overview of how to use this entity. The following sections provide detailed technical information about how metadata is stored and represented in DataHub.

**Aspects** are the individual pieces of metadata that can be attached to an entity. Each aspect contains specific information (like ownership, tags, or properties) and is stored as a separate record, allowing for flexible and incremental metadata updates.

**Relationships** show how this entity connects to other entities in the metadata graph. These connections are derived from the fields within each aspect and form the foundation of DataHub's knowledge graph.

### Reading the Field Tables

Each aspect's field table includes an **Annotations** column that provides additional metadata about how fields are used:

- **⚠️ Deprecated**: This field is deprecated and may be removed in a future version. Check the description for the recommended alternative
- **Searchable**: This field is indexed and can be searched in DataHub's search interface
- **Searchable (fieldname)**: When the field name in parentheses is shown, it indicates the field is indexed under a different name in the search index. For example, `dashboardTool` is indexed as `tool`
- **→ RelationshipName**: This field creates a relationship to another entity. The arrow indicates this field contains a reference (URN) to another entity, and the name indicates the type of relationship (e.g., `→ Contains`, `→ OwnedBy`)

Fields with complex types (like `Edge`, `AuditStamp`) link to their definitions in the [Common Types](#common-types) section below.

### Aspects

#### globalSettingsInfo

Python class: `GlobalSettingsInfoClass`

DataHub Global platform settings. Careful - these should not be modified by the outside world!



#### Fields



| Field | Type | Required | Description | Annotations |
|-------|------|----------|-------------|-------------|
| sso | SsoSettings |  | SSO integrations between DataHub and identity providers |  |
| oauth | OAuthSettings |  | Settings related to the oauth authentication provider |  |
| views | GlobalViewsSettings |  | Settings related to the Views Feature |  |
| docPropagation | DocPropagationFeatureSettings |  | Settings related to the documentation propagation feature |  |
| homePage | GlobalHomePageSettings |  | Global settings related to the home page for an instance |  |
| applications | ApplicationsSettings |  | Settings related to applications. If not enabled, applications won't show up in navigation |  |
| mcpSettings | McpSettings |  | Settings related to MCP (Model Context Protocol) server behaviour. |  |



#### Raw Schema


```javascript
{
  "type": "record",
  "Aspect": {
    "name": "globalSettingsInfo",
    "schemaVersion": 2
  },
  "name": "GlobalSettingsInfo",
  "namespace": "com.linkedin.settings.global",
  "fields": [
    {
      "type": [
        "null",
        {
          "type": "record",
          "name": "SsoSettings",
          "namespace": "com.linkedin.settings.global",
          "fields": [
            {
              "type": "string",
              "name": "baseUrl",
              "doc": "Auth base URL."
            },
            {
              "type": [
                "null",
                {
                  "type": "record",
                  "name": "OidcSettings",
                  "namespace": "com.linkedin.settings.global",
                  "fields": [
                    {
                      "type": "boolean",
                      "name": "enabled",
                      "doc": "Whether OIDC SSO is enabled."
                    },
                    {
                      "type": "string",
                      "name": "clientId",
                      "doc": "Unique client id issued by the identity provider."
                    },
                    {
                      "type": "string",
                      "name": "clientSecret",
                      "doc": "Unique client secret issued by the identity provider."
                    },
                    {
                      "type": "string",
                      "name": "discoveryUri",
                      "doc": "The IdP OIDC discovery url."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "userNameClaim",
                      "default": null,
                      "doc": "ADVANCED. The attribute / claim used to derive the DataHub username. Defaults to \"preferred_username\"."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "userNameClaimRegex",
                      "default": null,
                      "doc": "ADVANCED. TThe regex used to parse the DataHub username from the user name claim. Defaults to (.*) (all)."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "scope",
                      "default": null,
                      "doc": "ADVANCED. String representing the requested scope from the IdP. Defaults to \"oidc email profile\"."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "clientAuthenticationMethod",
                      "default": null,
                      "doc": "ADVANCED. Which authentication method to use to pass credentials (clientId and clientSecret) to the token endpoint: Defaults to \"client_secret_basic\"."
                    },
                    {
                      "type": [
                        "null",
                        "boolean"
                      ],
                      "name": "jitProvisioningEnabled",
                      "default": null,
                      "doc": "ADVANCED. Whether DataHub users should be provisioned on login if they do not exist. Defaults to true."
                    },
                    {
                      "type": [
                        "null",
                        "boolean"
                      ],
                      "name": "preProvisioningRequired",
                      "default": null,
                      "doc": "ADVANCED. Whether the user should already exist in DataHub on login, failing login if they are not. Defaults to false."
                    },
                    {
                      "type": [
                        "null",
                        "boolean"
                      ],
                      "name": "extractGroupsEnabled",
                      "default": null,
                      "doc": "ADVANCED. Whether groups should be extracted from a claim in the OIDC profile. Only applies if JIT provisioning is enabled. Groups will be created if they do not exist. Defaults to true."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "groupsClaim",
                      "default": null,
                      "doc": "ADVANCED. The OIDC claim to extract groups information from. Defaults to 'groups'."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "responseType",
                      "default": null,
                      "doc": "ADVANCED. Response type."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "responseMode",
                      "default": null,
                      "doc": "ADVANCED. Response mode."
                    },
                    {
                      "type": [
                        "null",
                        "boolean"
                      ],
                      "name": "useNonce",
                      "default": null,
                      "doc": "ADVANCED. Use Nonce."
                    },
                    {
                      "type": [
                        "null",
                        "long"
                      ],
                      "name": "readTimeout",
                      "default": null,
                      "doc": "ADVANCED. Read timeout."
                    },
                    {
                      "type": [
                        "null",
                        "boolean"
                      ],
                      "name": "extractJwtAccessTokenClaims",
                      "default": null,
                      "doc": "ADVANCED. Whether to extract claims from JWT access token.  Defaults to false."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "preferredJwsAlgorithm",
                      "default": null,
                      "doc": " ADVANCED. Which jws algorithm to use. Unused."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "preferredJwsAlgorithm2",
                      "default": null,
                      "doc": " ADVANCED. Which jws algorithm to use."
                    },
                    {
                      "type": [
                        "null",
                        {
                          "type": "array",
                          "items": "string"
                        }
                      ],
                      "name": "requiredGroups",
                      "default": null,
                      "doc": "ADVANCED. Restrict login to users who belong to at least one of these groups (matched against the groups claim). Empty or unset disables group-based access enforcement."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "accessDeniedMessage",
                      "default": null,
                      "doc": "ADVANCED. Message shown to users who are denied login because they are not a member of any required group."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "accessDeniedRedirectUrl",
                      "default": null,
                      "doc": "ADVANCED. URL to redirect denied users to (e.g. an internal access-request page). When set, takes precedence over the access denied message."
                    }
                  ],
                  "doc": "Settings for OIDC SSO integration."
                }
              ],
              "name": "oidcSettings",
              "default": null,
              "doc": "Optional OIDC SSO settings."
            }
          ],
          "doc": "SSO Integrations, supported on the UI."
        }
      ],
      "name": "sso",
      "default": null,
      "doc": "SSO integrations between DataHub and identity providers"
    },
    {
      "type": [
        "null",
        {
          "type": "record",
          "name": "OAuthSettings",
          "namespace": "com.linkedin.settings.global",
          "fields": [
            {
              "type": {
                "type": "array",
                "items": {
                  "type": "record",
                  "name": "OAuthProvider",
                  "namespace": "com.linkedin.settings.global",
                  "fields": [
                    {
                      "type": "boolean",
                      "name": "enabled",
                      "doc": "Whether this OAuth provider is enabled."
                    },
                    {
                      "type": "string",
                      "name": "name",
                      "doc": "The name of this OAuth provider. This is used for display purposes only."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "jwksUri",
                      "default": null,
                      "doc": "The URI of the JSON Web Key Set (JWKS) endpoint for this OAuth provider."
                    },
                    {
                      "type": "string",
                      "name": "issuer",
                      "doc": "The expected issuer (iss) claim in the JWTs issued by this OAuth provider."
                    },
                    {
                      "type": "string",
                      "name": "audience",
                      "doc": "The expected audience (aud) claim in the JWTs issued by this OAuth provider."
                    },
                    {
                      "type": "string",
                      "name": "algorithm",
                      "default": "RS256",
                      "doc": "The JWT signing algorithm required for this provider.\nPrevents algorithm confusion attacks. Common values: RS256, RS384, RS512, PS256, ES256"
                    },
                    {
                      "type": "string",
                      "name": "userIdClaim",
                      "default": "sub",
                      "doc": "The JWT claim to use as the user identifier for this provider.\nDifferent providers use different claims (sub, email, preferred_username, etc.)"
                    }
                  ],
                  "doc": "An OAuth Provider. This provides information required to validate inbound\nrequests with OAuth 2.0 bearer tokens."
                }
              },
              "name": "providers",
              "doc": "Trusted OAuth Providers"
            }
          ],
          "doc": "Trust oauth providers to use for authentication."
        }
      ],
      "name": "oauth",
      "default": null,
      "doc": "Settings related to the oauth authentication provider"
    },
    {
      "type": [
        "null",
        {
          "type": "record",
          "name": "GlobalViewsSettings",
          "namespace": "com.linkedin.settings.global",
          "fields": [
            {
              "Relationship": {
                "entityTypes": [
                  "dataHubView"
                ],
                "name": "viewedWith"
              },
              "java": {
                "class": "com.linkedin.common.urn.Urn"
              },
              "type": [
                "null",
                "string"
              ],
              "name": "defaultView",
              "default": null,
              "doc": "The default View for the instance, or organization."
            }
          ],
          "doc": "Settings for DataHub Views feature."
        }
      ],
      "name": "views",
      "default": null,
      "doc": "Settings related to the Views Feature"
    },
    {
      "type": [
        {
          "type": "record",
          "name": "DocPropagationFeatureSettings",
          "namespace": "com.linkedin.settings.global",
          "fields": [
            {
              "type": "boolean",
              "name": "enabled"
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "config",
              "default": null,
              "doc": "The configuration for the feature, in JSON format."
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "configVersion",
              "default": null,
              "doc": "The version of the configuration schema that has been used to serialize\n       the config.\nIf not provided, the version is assumed to be the latest version."
            },
            {
              "type": "boolean",
              "name": "columnPropagationEnabled",
              "default": true
            }
          ]
        },
        "null"
      ],
      "name": "docPropagation",
      "default": {
        "configVersion": null,
        "config": null,
        "enabled": true,
        "columnPropagationEnabled": true
      },
      "doc": "Settings related to the documentation propagation feature"
    },
    {
      "type": [
        "null",
        {
          "type": "record",
          "name": "GlobalHomePageSettings",
          "namespace": "com.linkedin.settings.global",
          "fields": [
            {
              "java": {
                "class": "com.linkedin.common.urn.Urn"
              },
              "type": "string",
              "name": "defaultTemplate",
              "doc": "The urn that will be rendered in the UI by default for all users"
            }
          ],
          "doc": "Global settings related to the home page for an instance"
        }
      ],
      "name": "homePage",
      "default": null,
      "doc": "Global settings related to the home page for an instance"
    },
    {
      "type": [
        "null",
        {
          "type": "record",
          "name": "ApplicationsSettings",
          "namespace": "com.linkedin.settings.global",
          "fields": [
            {
              "type": "boolean",
              "name": "enabled"
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "config",
              "default": null,
              "doc": "The configuration for the feature, in JSON format."
            },
            {
              "type": [
                "null",
                "string"
              ],
              "name": "configVersion",
              "default": null,
              "doc": "The version of the configuration schema that has been used to serialize\n       the config.\nIf not provided, the version is assumed to be the latest version."
            }
          ]
        }
      ],
      "name": "applications",
      "default": null,
      "doc": "Settings related to applications. If not enabled, applications won't show up in navigation"
    },
    {
      "type": [
        "null",
        {
          "type": "record",
          "name": "McpSettings",
          "namespace": "com.linkedin.settings.global",
          "fields": [
            {
              "type": "boolean",
              "name": "enabled",
              "default": true,
              "doc": "Master on/off switch for all DataHub-hosted MCP servers. When false the\ndefault server and every scoped server are turned off (the dispatcher\nrejects requests), regardless of each server's individual enabled flag."
            },
            {
              "type": "boolean",
              "name": "observationTelemetryEnabled",
              "default": true,
              "doc": "Whether telemetry emitted by MCP tools (e.g. note_metadata_observation) is enabled.\nWhen false the integrations service skips all Mixpanel / tracking calls for MCP-originated events."
            },
            {
              "type": "boolean",
              "name": "observationToolEnabled",
              "default": true,
              "doc": "Whether the note_metadata_observation MCP tool is enabled. When false the tool is\nhidden from MCP tool listings, calls to it record nothing, and chat agents drop the\ngap-reporting prompt instructions. The NOTE_METADATA_OBSERVATION_TOOL env var on the\nintegrations service remains a deploy-level kill switch ANDed with this setting."
            },
            {
              "type": {
                "type": "array",
                "items": {
                  "type": "record",
                  "name": "McpServerConfig",
                  "namespace": "com.linkedin.settings.global",
                  "fields": [
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "slug",
                      "default": null,
                      "doc": "URL-safe unique identifier used as the path segment in /mcp/:slug.\nAbsent only for defaultMcpServerOverrides on the default server."
                    },
                    {
                      "type": "string",
                      "name": "name",
                      "doc": "Human-readable display name for this server."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "description",
                      "default": null,
                      "doc": "Short description of the MCP server."
                    },
                    {
                      "type": "boolean",
                      "name": "enabled",
                      "default": true,
                      "doc": "Whether this server is active and should be mounted by the dispatcher.\nDefaults to true."
                    },
                    {
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "customInstructions",
                      "default": null,
                      "doc": "Optional custom system prompt / instructions for this server's scope."
                    },
                    {
                      "deprecated": true,
                      "type": "boolean",
                      "name": "overrideDefaultInstructions",
                      "default": false,
                      "doc": "Deprecated: superseded by instructionSize=NONE (serve only customInstructions).\nRetained for schema back-compatibility; no longer read at serve time."
                    },
                    {
                      "type": {
                        "type": "enum",
                        "symbolDocs": {
                          "LARGE": "The SMALL instructions plus examples of which tool fits which job.",
                          "NONE": "No base prompt: the server serves only its customInstructions (or nothing if\nunset).",
                          "SMALL": "The routing instructions: what DataHub is and when to use it."
                        },
                        "name": "McpInstructionSize",
                        "namespace": "com.linkedin.settings.global",
                        "symbols": [
                          "NONE",
                          "SMALL",
                          "LARGE"
                        ],
                        "doc": "Selects the base instruction prompt a DataHub-hosted MCP server serves.\ncustomInstructions (if any) are appended to this base; NONE serves only the\ncustomInstructions (or nothing)."
                      },
                      "name": "instructionSize",
                      "default": "LARGE",
                      "doc": "Selects the base instruction prompt this server serves: NONE (customInstructions\nonly), SMALL (concise base), or LARGE (the SMALL base plus a one-line description\nof every tool the server exposes).\ncustomInstructions are appended on top of the SMALL/LARGE base. Defaults to LARGE."
                    },
                    {
                      "type": [
                        "null",
                        {
                          "type": "array",
                          "items": {
                            "type": "record",
                            "name": "AIAgentToolRef",
                            "namespace": "com.linkedin.agent",
                            "fields": [
                              {
                                "type": {
                                  "type": "enum",
                                  "symbolDocs": {
                                    "AGENT": "An AI agent exposed as a single callable MCP tool, referenced by its agent\nURN (urn:li:aiAgent:...). At serve time the agent is wrapped as a tool named\nask_agent__<slug> that runs the agent loop. Only meaningful for scoped MCP server\ntool selection, not for an agent's own tool palette.",
                                    "GROUP": "A capability group / bundle, referenced by group id. Resolved to its member\ntools server-side at serve time, so tools newly registered into the group are\nautomatically included for every ref that selects it.",
                                    "PLUGIN": "An AI plugin (an external MCP server registered in GlobalSettings.aiPlugins),\nreferenced by its plugin id. At serve time the plugin's tools are proxied\nthrough the scoped MCP server, named <plugin prefix>__<tool>, and called with\nthe plugin's configured credentials (shared, or the calling user's own). Only\nmeaningful for scoped MCP server tool selection, not for an agent's own palette.",
                                    "TOOL": "A single MCP tool, referenced by its registered tool name."
                                  },
                                  "name": "ToolRefType",
                                  "namespace": "com.linkedin.agent",
                                  "symbols": [
                                    "TOOL",
                                    "GROUP",
                                    "AGENT",
                                    "PLUGIN"
                                  ],
                                  "doc": "The kind of capability an AIAgentToolRef points to."
                                },
                                "name": "refType",
                                "default": "TOOL",
                                "doc": "Whether this ref points to a single tool (default) or a capability group.\nGROUP refs resolve to their member tools server-side at serve time, so newly\nregistered members are auto-included. Per-tool refs take precedence over\ngroup membership when both apply."
                              },
                              {
                                "type": "string",
                                "name": "toolId",
                                "doc": "Identifier of the referenced capability: a tool name in the MCP tool registry\nwhen refType is TOOL, a group id when refType is GROUP, an agent URN when\nrefType is AGENT, or an AI plugin id when refType is PLUGIN."
                              },
                              {
                                "type": "boolean",
                                "name": "enabled",
                                "default": true,
                                "doc": "Whether this ref is enabled. Defaults to true. A disabled GROUP ref excludes\nall of that group's member tools."
                              }
                            ],
                            "doc": "A reference to a specific tool in the MCP tool registry.\n\nWhen an agent's tools list is null/absent, all available tools are enabled.\nUse tool refs only to restrict an agent to a subset of tools.\n\nSHARED TYPE: this is reused by scoped MCP servers (McpServerConfig.tools) as\nwell as AI Agents (DataHubAgentSettings.tools). Both features deliberately share\none tool-selection model \u2014 changes here affect both."
                          }
                        }
                      ],
                      "name": "tools",
                      "default": null,
                      "doc": "Tools exposed by this scoped server, mirroring the AI Agents tool-selection\nmodel (see AIAgentToolRef). When null/absent, all available tools are enabled;\nuse tool refs only to restrict the server to a subset."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "viewUrn",
                      "default": null,
                      "doc": "Optional DataHub View that scopes this server's search/lookup results. When\nset, the server's tools operate as if this View's filters were applied.\nMirrors DataHubAgentSettings.view."
                    },
                    {
                      "java": {
                        "class": "com.linkedin.common.urn.Urn"
                      },
                      "type": [
                        "null",
                        "string"
                      ],
                      "name": "domainUrn",
                      "default": null,
                      "doc": "Optional domain this server is scoped to. When set, viewUrn points at a\nsystem-managed View filtered to this domain (and its sub-domains), which\nDataHub creates, retargets, and deletes along with this field.\nMirrors AIAgentInfo.domain."
                    },
                    {
                      "type": [
                        "null",
                        {
                          "type": "array",
                          "items": "string"
                        }
                      ],
                      "name": "skills",
                      "default": null,
                      "doc": "The agentSkill entities this server serves as skills, next to the bundled ones:\nnamed in its instructions and readable as skill:// resources. Absent or empty\nserves none. Each user only gets the skills they can view."
                    },
                    {
                      "type": {
                        "type": "record",
                        "name": "AuditStamp",
                        "namespace": "com.linkedin.common",
                        "fields": [
                          {
                            "type": "long",
                            "name": "time",
                            "doc": "When did the resource/association/sub-resource move into the specific lifecycle stage represented by this AuditEvent."
                          },
                          {
                            "java": {
                              "class": "com.linkedin.common.urn.Urn"
                            },
                            "type": "string",
                            "name": "actor",
                            "doc": "The entity (e.g. a member URN) which will be credited for moving the resource/association/sub-resource into the specific lifecycle stage. It is also the one used to authorize the change."
                          },
                          {
                            "java": {
                              "class": "com.linkedin.common.urn.Urn"
                            },
                            "type": [
                              "null",
                              "string"
                            ],
                            "name": "impersonator",
                            "default": null,
                            "doc": "The entity (e.g. a service URN) which performs the change on behalf of the Actor and must be authorized to act as the Actor."
                          },
                          {
                            "type": [
                              "null",
                              "string"
                            ],
                            "name": "message",
                            "default": null,
                            "doc": "Additional context around how DataHub was informed of the particular change. For example: was the change created by an automated process, or manually."
                          }
                        ],
                        "doc": "Data captured on a resource/association/sub-resource level giving insight into when that resource/association/sub-resource moved into a particular lifecycle stage, and who acted to move it into that specific lifecycle stage."
                      },
                      "name": "created",
                      "doc": "Audit stamp for when this server was created."
                    },
                    {
                      "type": "com.linkedin.common.AuditStamp",
                      "name": "lastModified",
                      "doc": "Audit stamp for when this server was last modified."
                    }
                  ],
                  "doc": "Configuration for a DataHub-hosted MCP server.\nEach scoped server is exposed at /mcp/:slug; the default server at /mcp uses this\ntype for overrides (slug absent)."
                }
              },
              "name": "servers",
              "default": [],
              "doc": "List of configured scoped MCP servers exposed at /mcp/:slug."
            },
            {
              "type": [
                "null",
                "com.linkedin.settings.global.McpServerConfig"
              ],
              "name": "defaultMcpServerOverrides",
              "default": null,
              "doc": "Optional overrides applied to the default MCP server (exposed at /mcp with no slug).\nWhen absent, the default server exposes all tools with no custom instructions."
            }
          ],
          "doc": "Settings related to MCP (Model Context Protocol) server behaviour."
        }
      ],
      "name": "mcpSettings",
      "default": null,
      "doc": "Settings related to MCP (Model Context Protocol) server behaviour."
    }
  ],
  "doc": "DataHub Global platform settings. Careful - these should not be modified by the outside world!"
}
```





### Relationships

#### Outgoing
These are the relationships stored in this entity's aspects
- viewedWith

   - DataHubView via `globalSettingsInfo.views.defaultView`
### [Global Metadata Model](https://github.com/datahub-project/static-assets/raw/main/imgs/datahub-metadata-model.png)
![Global Graph](https://github.com/datahub-project/static-assets/raw/main/imgs/datahub-metadata-model.png)


:::note 💡 **Contributing to this documentation**
This page is auto-generated from the underlying source code. To make changes, please edit the relevant source files in the [metadata-models](https://github.com/datahub-project/datahub/tree/master/metadata-models) directory. 

**Tip:** For quick typo fixes or documentation updates, you can click the ✏️ **Edit** icon directly in the GitHub UI to open a Pull Request. For larger changes and PR naming conventions, please refer to our [Contributing Guide](/docs/contributing).
:::
