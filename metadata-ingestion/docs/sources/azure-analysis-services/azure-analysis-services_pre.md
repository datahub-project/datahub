### Overview

This connector extracts tabular model metadata from Azure Analysis Services (and Power BI Premium
semantic models) through the XMLA endpoint. It emits each model as a cube dataset whose fields are
the visible columns and measures, with upstream lineage directly to the physical tables. Set
`emit_semantic_model.enabled` to also emit a semantic model and metrics. It can optionally resolve
upstream lineage from partition queries and intra-model column lineage from DAX dependencies.

### Prerequisites

The connector talks to the server's XMLA endpoint over HTTPS using an Azure AD bearer token, so no
.NET runtime or ADOMD client is required.

1. Identify the server endpoint:
   - Azure Analysis Services: `asazure://<region>.asazure.windows.net/<server>`. Sovereign clouds
     use their own host suffix: `asazure.chinacloudapi.cn` (Azure China) and
     `asazure.usgovcloudapi.net` (Azure US Government). The connector picks the matching token
     scope and sign-in authority from the suffix.
   - Power BI Premium: `powerbi://api.powerbi.com/v1.0/myorg/<workspace>`. Sovereign clouds use
     `api.powerbigov.us` (GCC), `api.high.powerbigov.us` (GCC High), `api.mil.powerbigov.us` (DoD)
     or `api.powerbi.cn` (China). A guest user replaces `myorg` with the home tenant, as a domain or
     tenant id: `powerbi://api.powerbi.com/v1.0/contoso.onmicrosoft.com/<workspace>`.
2. Provision an identity and make it an administrator of each model to ingest: add it to a model
   role with the Administrator permission, or make it a server administrator. The connector reads
   metadata through the `$SYSTEM.TMSCHEMA_*` Dynamic Management Views and `DISCOVER_CALC_DEPENDENCY`,
   which a Read role cannot query.
3. Choose an `auth_type`:
   - `service_principal` (default, recommended): `tenant_id`, `client_id` and `client_secret`.
   - `username_password`: `tenant_id`, `client_id`, `username` and `password`. It uses the resource
     owner password flow, which cannot complete MFA or conditional-access prompts, so the account
     must be exempt from both. `tenant_id` is required because this flow cannot discover the home
     tenant.
   - `device_code` and `interactive`: a person must finish the sign-in at a terminal or in a browser,
     so use them only for local runs of the `datahub` CLI. They are not offered in the managed
     ingestion form, because a managed executor has no one to complete the sign-in.
