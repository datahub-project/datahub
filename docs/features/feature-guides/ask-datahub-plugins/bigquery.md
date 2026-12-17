import FeatureAvailability from '@site/src/components/FeatureAvailability';

# BigQuery Plugin

<FeatureAvailability saasOnly />

> **Note**: Ask DataHub Plugins is currently in **Private Beta**. To enable this feature, please reach out to your DataHub customer support representative.

The **BigQuery Plugin** connects Ask DataHub to [Google BigQuery](https://cloud.google.com/bigquery) via the [BigQuery MCP server](https://docs.cloud.google.com/bigquery/docs/use-bigquery-mcp), enabling conversational analytics directly from the chat. Like the Snowflake and Databricks plugins, DataHub acts as the **semantic layer** — finding the right data — while BigQuery serves as the **data layer** — executing queries and returning results.

## Why Connect BigQuery?

With the BigQuery plugin enabled, Ask DataHub can:

- **Conversational analytics** — ask questions in plain language and get answers backed by real data. DataHub finds the right tables using metadata (descriptions, ownership, lineage), then BigQuery executes the query.
- **Data exploration** — understand dataset structure, preview sample data, and inspect column values to evaluate data quality or fitness for a use case.
- **Data debugging** — investigate data issues detected by DataHub assertions by inspecting the actual data: check for nulls, duplicates, unexpected values, or freshness problems at the source.

The plugin supports two ways to sign in to Google:

- **Google Service Account** — every request runs as one service account that an admin sets up. Use it when users don't have their own BigQuery access, or for automated runs such as evals. Everyone who uses the plugin sees what the service account can see, so grant it read-only roles on the datasets you want to share.
- **User OAuth** — each user signs in with their own Google account and sees only the data their IAM roles allow. No need to manage separate policies in DataHub.

**Example prompts:**

- _"Query the top 10 customers by revenue this quarter"_
- _"How many null values are in the email column of the customers table?"_
- _"Show me 5 sample rows from the orders table"_
- _"List all datasets in my project"_

## Prerequisites

- A Google Cloud project with the BigQuery API enabled
- The [BigQuery MCP server enabled](https://docs.cloud.google.com/bigquery/docs/use-bigquery-mcp) in the project (see Step 1 below)
- The service account, or each user for User OAuth, must have the [required IAM roles](https://docs.cloud.google.com/bigquery/docs/use-bigquery-mcp#required_roles) (`roles/bigquery.jobUser` and `roles/mcp.toolUser` on the project, and `roles/bigquery.dataViewer` on the datasets to query)
- DataHub Cloud with Ask DataHub Plugins enabled
- Platform admin access in DataHub to configure the plugin

## Admin Setup

Enable the BigQuery MCP server, then follow either [Option A: Google Service Account](#option-a-google-service-account) or [Option B: User OAuth](#option-b-user-oauth).

### Step 1: Enable the BigQuery MCP Server

Google turns on the BigQuery MCP server together with the BigQuery API. Enable the API in your Google Cloud project with the [`gcloud` CLI](https://docs.cloud.google.com/sdk/docs/install), if it isn't already:

```bash
gcloud services enable bigquery.googleapis.com \
    --project=YOUR_PROJECT_ID
```

For more details, see the [Google Cloud documentation](https://docs.cloud.google.com/mcp/enable-disable-mcp-servers).

### Option A: Google Service Account

DataHub stores the service account's JSON key encrypted and uses it to get a short-lived Google access token for each request. Only the token goes to BigQuery. Users with the **Manage Connections** privilege can read the stored key through the API, and a key doesn't expire, so give that privilege only to people you would trust with the key.

#### Step 2A: Create a Service Account and Key

Create a service account and a key. Grant it the project-level roles it needs to run queries and call the MCP server:

```bash
PROJECT=YOUR_PROJECT_ID
SA=datahub-bigquery-reader@$PROJECT.iam.gserviceaccount.com

gcloud iam service-accounts create datahub-bigquery-reader --project=$PROJECT
for ROLE in roles/bigquery.jobUser roles/mcp.toolUser; do
  gcloud projects add-iam-policy-binding $PROJECT --member=serviceAccount:$SA --role=$ROLE
done
gcloud iam service-accounts keys create datahub-bigquery-key.json --iam-account=$SA
```

Then give it read access to each dataset Ask DataHub should see. Every user of the plugin can read what the service account can read, so grant `roles/bigquery.dataViewer` on chosen datasets, not on the whole project:

```bash
DATASET=YOUR_DATASET
bq query --use_legacy_sql=false --project_id=$PROJECT \
  "GRANT \`roles/bigquery.dataViewer\` ON SCHEMA \`$PROJECT.$DATASET\` TO \"serviceAccount:$SA\""
```

Repeat for each dataset. Granting `roles/bigquery.dataViewer` at the project level instead gives access to every dataset in the project.

:::caution Key creation policy
Some organizations block service account keys with the `iam.disableServiceAccountKeyCreation` policy. Ask your Google Cloud admin for an exception for this project, or use [Option B: User OAuth](#option-b-user-oauth).
:::

Treat the key file like a password: paste it into DataHub in the next step, then delete your local copy. To rotate the key, create a new one, paste it into the plugin, and then delete the old key in Google Cloud.

#### Step 3A: Create Plugin in DataHub

1. Navigate to **Settings > AI > Plugins** in DataHub
2. Click **+ Create** and select **BigQuery MCP**
3. Keep **Google Service Account** as the authentication type, and paste the full contents of the key file into **Service account JSON key**
4. Choose who the plugin is on for. **On for everyone** turns it on for every user, who can still turn it off in their own settings
5. Optionally add **Instructions for the AI Assistant**, and click **Create**

DataHub checks that the key is a Google service account key. When you edit the plugin later, the form shows which service account the stored key belongs to; leave the key field empty to keep it.

### Option B: User OAuth

#### Step 2B: Create an OAuth Client and Collect Credentials

Create a **Web application** OAuth client in [Google Auth Platform > Clients](https://console.cloud.google.com/auth/clients). When configuring the client, add your DataHub OAuth callback URL as an **Authorized redirect URI**:

```
https://<your-datahub-url>/integrations/oauth/callback
```

<p align="center">
  <img width="70%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/saas/ai/plugins/bigquery_oauth_settings.png"/>
</p>

:::caution Redirect URI
The **Authorized redirect URI** must match the OAuth Callback URL shown in the DataHub plugin creation form exactly (e.g. `https://your-org.acryl.io/integrations/oauth/callback`). You can copy this URL from the DataHub form when creating the plugin in Step 3B.
:::

After creating the client, copy the **Client ID** and **Client Secret** immediately — the client secret won't be shown again.

<p align="center">
  <img width="70%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/saas/ai/plugins/bigquery_oauth_creds.png"/>
</p>

For detailed instructions, see [Obtain OAuth 2.0 credentials](https://developers.google.com/identity/protocols/oauth2#1.-obtain-oauth-2.0-credentials-from-the-dynamic_data.setvar.console_name.) in the Google documentation.

#### Step 3B: Create Plugin in DataHub

1. Navigate to **Settings > AI > Plugins** in DataHub
2. Click **+ Create** and select **BigQuery MCP**, then set the authentication type to **User OAuth**
3. Fill in the plugin details:

| Field                   | Value                                  |
| ----------------------- | -------------------------------------- |
| **Name**                | `BigQuery`                             |
| **Description**         | A description for the plugin           |
| **MCP Server URL**      | `https://bigquery.googleapis.com/mcp`  |
| **Authentication Type** | `User OAuth (Each user authenticates)` |

4. The form fills in Google's authorization URL and token URL, and the BigQuery scope. Provide the following:

| Field              | Value                                                  |
| ------------------ | ------------------------------------------------------ |
| **Client ID**      | From Step 2B                                           |
| **Client Secret**  | From Step 2B                                           |
| **Default Scopes** | `https://www.googleapis.com/auth/bigquery` (filled in) |

<p align="center">
  <img width="70%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/saas/ai/plugins/bigquery_plugin_config.png"/>
</p>

:::info OAuth Scopes
The `https://www.googleapis.com/auth/bigquery` scope grants read and write access to BigQuery. For a full list of available scopes, see [BigQuery OAuth scopes](https://developers.google.com/identity/protocols/oauth2/scopes#bigquery).
:::

5. Optionally add **Instructions for the AI Assistant**, ensure **Enable for Ask DataHub** is on, and click **Create**

## User Setup

With a Google Service Account, users don't connect anything: the plugin is ready once an admin turns it on for them, or they turn it on in **Settings > My AI Settings**.

With User OAuth, navigate to **Settings > My AI Settings**, find the **BigQuery** plugin, and click **Connect**. You'll be redirected to Google to authenticate, then back to DataHub. See the [overview](./overview.md#user-setup-enabling-plugins) for more details.

:::note OAuth Consent Screen
If your OAuth consent screen is set to **Internal**, only users within your Google Workspace organization can authenticate. If set to **External** and not yet verified, users may see a warning — they can proceed by clicking **Advanced > Go to \<app name\>**. For production use, consider [verifying the consent screen](https://support.google.com/cloud/answer/10311615).
:::

## Capabilities

Once connected, Ask DataHub can use the BigQuery MCP server to:

- **Run SQL queries** — execute SELECT queries against your BigQuery data (read-only; write operations are not supported)
- **Browse datasets and tables** — list datasets in a project and tables in a dataset
- **Inspect table metadata** — view schema, row counts, and other table details

For the full list of available tools, see the [BigQuery MCP reference](https://docs.cloud.google.com/bigquery/docs/reference/mcp).

## Troubleshooting

### Service Account Plugin Isn't Working

When Google refuses the stored key, for example after the key is deleted or the service account is disabled, Ask DataHub answers without the plugin. It shows a notice that an admin needs to fix the plugin. The plugin stays on, and DataHub logs an error for each failure. Create a new key and paste it into the plugin. Users don't need to change anything.

A missing IAM role, such as `roles/mcp.toolUser`, has the same effect. See [Permission Errors](#permission-errors).

### OAuth Fails

- Verify the **Authorized redirect URI** in Google Cloud matches the OAuth Callback URL shown in DataHub exactly
- Ensure the Client ID and Client Secret are entered correctly
- Check that the [OAuth consent screen](https://console.cloud.google.com/auth/audience) is configured for your Google Cloud project

### Permission Errors

- Ensure the service account, or the user for User OAuth, has the [required IAM roles](https://docs.cloud.google.com/bigquery/docs/use-bigquery-mcp#required_roles) on the project
- Verify the BigQuery MCP server is enabled in the project

### Query Failures

- Verify the service account, or the user, has access to the datasets and tables being queried
- Note that `execute_sql` queries are [limited to 3 minutes](https://docs.cloud.google.com/bigquery/docs/use-bigquery-mcp#limitations) by default — longer queries are canceled automatically
- BigQuery MCP does not support querying Google Drive external tables
