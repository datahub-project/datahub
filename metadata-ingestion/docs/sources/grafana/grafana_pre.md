### Overview

The `grafana` module ingests metadata from Grafana into DataHub. It is intended for production ingestion workflows and module-specific capabilities are documented below.

#### Compatibility

Supports any Grafana instance accessible via API. Extracts column-level lineage from parseable SQL queries in data sources.

For optimal SQL lineage extraction:

- Configure database/schema information in data source connection settings
- Set `connection_to_platform_map` to match your data sources

#### Extracted Metadata Scope

The connector extracts metadata from Grafana APIs with support for:

- Folder and dashboard container hierarchy, including nested subfolders (Grafana 11+) ingested as nested `Folder` containers
- Panel and visualization entities (chart modeling)
- Data source references for dataset linking
- Dashboard ownership and tags
- Optional table/column lineage from parseable SQL-based panels

### Prerequisites

The Grafana source supports two extraction modes based on your permission level:

#### Enhanced Mode (Default)

For full metadata extraction including lineage, containers, and detailed panel information:

1. A running Grafana instance
2. A service account token with **Admin permissions** to:
   - Read dashboards and folders (including parent folders of nested subfolders; if the service account can see a subfolder such as under "Shared with me" but lacks at least View permission on its parent folder, the subfolder is emitted at the root level with a warning)
   - Access data source configurations
   - View user information
   - Access detailed dashboard metadata
   - Read panel configurations and transformations
3. When using stateful stale-metadata removal (`stateful_ingestion.remove_stale_metadata: true`), automatically clearing a stale parent link after a previously nested folder moves to the top level requires a DataHub graph connection matching the configured sink (`datahub-rest`, or default `datahub-kafka` with REST fallback) and a DataHub token permitted to delete aspects. Without those, the folder's `browsePathsV2` still updates to root, while the prior `container` aspect remains until cleared and the run reports an info or warning entry.

#### Basic Mode (Limited Permissions)

For users with limited permissions who only need basic dashboard metadata:

1. A running Grafana instance
2. A service account token with **Viewer permissions** to:
   - Read dashboards (via `/api/search` endpoint)
   - Basic dashboard metadata access

To enable basic mode, set `basic_mode: true` in your configuration. This provides backwards compatibility with the original simple connector behavior.

**Note:** Basic mode extracts only dashboard entities without folder hierarchy, panel details, lineage information, or schema metadata. It's recommended to use enhanced mode when possible for complete metadata extraction.

#### Configuration Examples

Enhanced Mode (Default):

```yaml
source:
  type: grafana
  config:
    url: "https://grafana.company.com"
    service_account_token: "your_admin_token"
    # basic_mode: false  # Default - full extraction
```

Basic Mode (Limited Permissions):

```yaml
source:
  type: grafana
  config:
    url: "https://grafana.company.com"
    service_account_token: "your_viewer_token"
    basic_mode: true # Enable basic mode for limited permissions
```
