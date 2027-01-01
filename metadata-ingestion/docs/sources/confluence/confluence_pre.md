### Overview

:::caution Not Supported with Remote Executor
This source is available as a private beta feature on DataHub Cloud. Note that running the connector using the Remote Executor is not yet supported.
:::

The Confluence source ingests pages and spaces from Confluence workspaces (Cloud or Data Center) as DataHub Document entities with optional semantic embeddings for semantic search.

#### Key Features

##### 1. Content Extraction

- **Page Content**: Full text extraction from Confluence pages including all content types
- **Space Discovery**: Automatic discovery of all pages within specified spaces
- **Hierarchical Structure**: Maintains parent-child relationships between pages
- **Metadata Extraction**: Captures creation/modification timestamps, authors, labels, and custom properties

##### 2. Hierarchical Relationships

- **Parent-Child Links**: Preserves Confluence page hierarchy in DataHub
- **Recursive Discovery**: Recursively discovers nested pages starting from root pages or entire spaces
- **Space Organization**: Maintains space context as custom properties
- **Flexible Navigation**: Browse documentation structure in DataHub UI

##### 3. Embedding Generation

Optional semantic search support with sensible defaults:

- **Supported providers**: Cohere (API key), AWS Bedrock (IAM roles)
- **Automatic chunking**: Documents are automatically chunked for optimal embedding generation
- **Automatic deduplication**: Prevents duplicate chunk embeddings

See [Semantic Search Configuration](../../../how-to/semantic-search-configuration.md) for detailed setup and advanced options.

##### 4. Stateful Ingestion

Supports smart incremental updates via stateful ingestion:

- **Content Change Detection**: Only reprocesses documents when content or embeddings config changes
- **Deletion Detection**: Automatically removes stale entities from DataHub
- **Flexible Discovery**: Ingest entire spaces, specific pages, or page trees
- **State Persistence**: Maintains processing state between runs to skip unchanged documents

#### Related Documentation

- [Confluence Cloud REST API v2](https://developer.atlassian.com/cloud/confluence/rest/v2/intro/)
- [Confluence Data Center REST API](https://docs.atlassian.com/ConfluenceServer/rest/)
- [Semantic Search Configuration](../../../how-to/semantic-search-configuration.md)
- [DataHub Document Ingestion](https://datahubproject.io/docs/generated/ingestion/sources/)

### Prerequisites

#### 1. Confluence API Access

##### For Confluence Cloud

Create a classic (unscoped) API token for the site URL used in the starter recipe:

1. Go to https://id.atlassian.com/manage-profile/security/api-tokens
2. Click **"Create API token"**
3. Give it a name (e.g., "DataHub Integration")
4. Copy the token (you won't be able to see it again)

You'll need:

- **Base URL**: Your Confluence Cloud URL (e.g., `https://your-domain.atlassian.net/wiki`)
- **Username**: Your Atlassian account email
- **API Token**: The token you just created

The Cloud REST v2 calls require the following permissions when using scoped
credentials: `read:space:confluence`, `read:page:confluence`,
`read:hierarchical-content:confluence` for recursive traversal,
`read:folder:confluence` for folder ancestors,
`read:whiteboard:confluence`, `read:database:confluence`, and
`read:embed:confluence` for traversing whiteboards, databases, and embeds,
and `read:user:confluence` for user mentions. Atlassian requires a separate
[gateway URL for scoped API tokens](https://support.atlassian.com/atlassian-account/docs/manage-api-tokens-for-your-atlassian-account/).

##### For Confluence Data Center / Server

Create a Personal Access Token:

1. Go to your Confluence → Profile → Personal Access Tokens
2. Click **"Create token"**
3. Give it a name and set expiration
4. Copy the token

You'll need:

- **Base URL**: Your Confluence server URL (e.g., `https://confluence.company.com`)
- **Personal Access Token**: The token you created

**Note**: For Data Center, you can also use username/password, but Personal Access Tokens are recommended.

#### 2. Required Permissions

The API credentials must have:

- **Read access** to all spaces and pages you want to ingest
- For Cloud: User must be added to spaces or have site-wide read access
- For Data Center: User must have "View" permissions on spaces
- To show @mentions as names, the user needs permission to view user profiles ("Browse users and groups" on Cloud, "Can use" with user browsing on Data Center). Without it, mentions are ingested as `@user`.

#### Mentions and Jira links

- **@mentions** become DataHub user mentions when the mentioned person already exists in DataHub. The connector matches a DataHub user whose urn is the person's email, then a user whose profile has that email, then (on Data Center) a user whose urn is their username. Matching needs a DataHub connection (the `datahub-rest` sink or `datahub_api`), and Confluence Cloud only returns a person's email when their profile allows it. Anyone without a match stays as plain `@Name` text. Set `link_mentions_to_datahub_users: false` to turn matching off. A linked mention puts the DataHub user's urn into the page text, for example `urn:li:corpuser:alex@example.com` after `@Alex`, and that text is sent to your embedding provider and used by Ask DataHub. When urns are emails, turn matching off if emails must not leave DataHub.
- **Jira issue macros** become links to the issue. The connector lists the Jira servers linked to Confluence once per run (`/rest/jiraanywhere/1.0/servers`, the list Confluence's own Jira macro uses), and builds each link from the server's URL. If that list is unavailable or lacks a server, it falls back to the first page that Confluence renders with an issue from that server, and reads the server's URL from the rendered link, at one extra API call per server per run. If neither works, for example because the Jira server is unreachable from Confluence, the issue key is kept without a link.

#### 3. Embedding Provider (Optional)

If you want semantic search capabilities, configure an embedding provider in your DataHub instance.

Supported providers include Cohere (API key) and AWS Bedrock (IAM roles). The connector will use sensible defaults for chunking and embedding configuration.

See [Semantic Search Configuration](../../../how-to/semantic-search-configuration.md) for detailed provider setup and configuration options.
