### Overview

This connector extracts tabular model metadata from Azure Analysis Services (and Power BI Premium
semantic models) through the XMLA endpoint. It emits each model as a cube dataset whose fields are
the visible columns and measures, with upstream lineage directly to the physical tables. Set
`emit_semantic_model.enabled` to also emit a semantic model and metrics (not with `platform: powerbi`,
where the Power BI connector owns them). It can optionally resolve
upstream lineage from partition queries and intra-model column lineage from DAX dependencies.

### Prerequisites

The connector talks to the server's XMLA endpoint over HTTPS using an Azure AD bearer token, so no
.NET runtime or ADOMD client is required.

1. Identify the server endpoint:
   - Azure Analysis Services: `asazure://<region>.asazure.windows.net/<server>`. Only the public
     Azure cloud is supported.
   - Power BI Premium: `powerbi://api.powerbi.com/v1.0/myorg/<workspace>`, or
     `api.powerbigov.us` for Power BI GCC, the same clouds the Power BI connector supports. A guest
     user replaces `myorg` with the home tenant, as a domain or tenant id:
     `powerbi://api.powerbi.com/v1.0/contoso.onmicrosoft.com/<workspace>`.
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

   Or set `credential` instead of `auth_type`, with the same options as the Azure Data Factory
   connector: `managed_identity` (system- or user-assigned), `cli`, `default`
   (`DefaultAzureCredential`) or `service_principal`. A scheduled run inside Azure can then sign in
   with managed or workload identity and store no client secret:

   ```yaml
   credential:
     authentication_method: managed_identity
     # managed_identity_client_id: "<client id of a user-assigned identity>"
   ```

   `credential` cannot be combined with `auth_type` or the top-level `tenant_id`, `client_id`,
   `client_secret`, `username` and `password`, unless they are blank or `auth_type` is left at
   `service_principal`.
