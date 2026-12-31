---
description: "Use DataHub data lineage to map how data flows across your organization, from source systems through transformations to consumption."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';
import ProductTour from '@site/src/components/ProductTour';

# About DataHub Lineage

<FeatureAvailability />

Data lineage is a **map that shows how data flows through your organization.** It details where your data originates, how it travels, and where it ultimately ends up.
This can happen within a single system (like data moving between Snowflake tables) or across various platforms.

Prefer to explore hands-on? Take the interactive tour below, then read on for the details.

<ProductTour name="lineage" title="Lineage" />

With data lineage, you can

- Maintain data integrity
- Simplify and refine complex relationships
- Perform [lineage impact analysis](../../act-on-metadata/impact-analysis.md)
- Propagate metadata (e.g. [documentation](../../automations/docs-propagation.md)) across lineage

## Viewing Lineage

You can view lineage under the **Lineage** tab, in an _Explorer_ visualization or the _Impact Analysis_ tool.
You can also survey an asset's impact analysis in a snap on the entity sidebar.

<p align="center">
<img width="80%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/lineage/lineage-tab-v3.png" />
</p>

By default, the UI shows the latest version of the lineage. The time picker can be used to filter out edges within the latest version to exclude those that were last updated outside of the time window. Selecting time windows in the patch will not show you historical lineages. It will only filter the view of the latest version of the lineage.

<p align="center">
<img width="80%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/lineage/lineage-view-v3.png" />
</p>

In this example, data flows from between different Snowflake tables orchestrated by dbt into Looker views and explores.

### Column Level Lineage

Column-level lineage **tracks changes and movements for each specific data column.** This approach is often contrasted with table-level lineage, which specifies lineage at the table level. Column lineage can be visualized while viewing table-level
lineage by expanding the columns of tables and hovering or clicking on columns with lineage.

<p align="center">
<img width="80%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/lineage/column-level-lineage-v3.png" />
</p>

If there is column-level lineage to hidden assets or the table-level view is getting too busy,
you can visualize lineage focused on a single column by clicking on the breadcrumb on a column:

<p align="center">
<img width="80%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/lineage/schema-field-level-lineage-link.png" />
</p>

<p align="center">
<img width="80%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/lineage/schema-field-level-lineage.png" />
</p>

### Column-Level Lineage Across Snowflake, dbt, and Tableau

DataHub joins the lineage from each tool into one graph, so you can follow a column from a Snowflake table, through your dbt models, to the Tableau sheets that use it. Set up ingestion for all three sources, with `target_platform: snowflake` in the dbt recipe. Apply the settings below first, then ingest Snowflake, dbt, and Tableau in that order. Each source adds these links:

| Source                                                      | Column-level lineage it adds                                                                                                          | Setting (on by default)                                                                                       |
| ----------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| [Snowflake](/docs/generated/ingestion/sources/snowflake.md) | Between tables and views, from view definitions and query history. Query history lineage needs Snowflake Enterprise Edition or above. | `include_table_lineage`, for query history. View lineage has no setting of its own, but needs `include_views` |
| [dbt](/docs/generated/ingestion/sources/dbt.md)             | Between dbt sources and models, and between dbt and the Snowflake tables it reads and builds                                          | `include_column_lineage`                                                                                      |
| [Tableau](/docs/generated/ingestion/sources/tableau.md)     | From warehouse columns to data source fields, including calculated fields, and on to the sheets that use them                         | `extract_column_level_lineage`, for data source fields. Links to sheets are always on                         |

To make sure the three connect:

- **Give DataHub compiled dbt SQL.** For dbt Core, use a `manifest.json` from `dbt build`, `dbt compile`, or `dbt docs generate`. For dbt Cloud, use a job that builds all or most of your models and has **Generate docs on run** turned on. Without compiled SQL, there's no column-level lineage between your models. Keep `infer_dbt_schemas` on (the default), because column-level lineage requires it.
- **Keep dbt's lineage when Snowflake runs.** Set `incremental_lineage: true` in the Snowflake recipe. Otherwise, a Snowflake run can remove the links dbt added. With this setting, links that no longer exist in Snowflake aren't removed either.
- **Name Snowflake the same way everywhere.** If your Snowflake recipe sets a `platform_instance`, set the same value as `target_platform_instance` in the dbt recipe and as `platform_instance_map: { snowflake: <value> }` in the Tableau recipe. If Tableau reads from several Snowflake accounts, use `database_hostname_to_platform_instance_map` instead, which maps each account's hostname to its `platform_instance`. If the accounts share a hostname, such as a proxy, use `database_id_to_platform_instance_map`, which is keyed by Tableau database ID. Use the same `env` in all three. Otherwise, the same table can appear twice, with the lineage split between the copies.
- **Keep column names consistent.** The defaults match. If you set `preserve_column_case: true` for Snowflake, also set `convert_column_urns_to_lowercase: false` for dbt. Tableau matches names against the Snowflake tables already in DataHub, so ingest Snowflake first and give the Tableau recipe a connection to DataHub: either a `datahub-rest` sink or a top-level `datahub_api` section. If it can't find the table or column there, it lowercases the column name, which breaks the links if you kept Snowflake's casing. Leave `ingest_tables_external` at its default of `false`, because turning it on skips this matching.
- **Give Tableau enough access.** Turn on the Tableau Metadata API (it's always on in Tableau Cloud) and use an account with at least the Site Administrator Explorer role. If Tableau returns no columns for a table, DataHub shows table-level lineage for that table instead.

Tableau dashboards connect to their sheets, but not column by column. To check the result, open a Snowflake table and go to the **Lineage** tab. In the Explorer view, expand the table's columns and click one, then expand the downstream assets until you reach the Tableau sheets.

The same approach works for other tools. See which sources support [automatic lineage extraction](../../generated/lineage/automatic-lineage-extraction.md).

### Data Pipeline Lineage

DataHub also supports visualizing your data pipelines' task relationships, alongside data lineage. On a data pipeline's
entity page, go to the **Lineage** tab to open the visualization. At its center will be the data pipeline node,
represented as a box containing all of its composite tasks. You can click and drag to move each task within the box,
as well as click and drag the data pipeline box itself.

<p align="center">
<img width="80%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/lineage/dataflow-lineage-tab.png" />
</p>

Further, you can leverage DataHub's cross-platform lineage to view the upstreams and downstreams of each task.
The number on the expand lineage button represents how many data-dependence upstreams / downstreams the task has.
After expanding, you can keep expanding lineage further like the standard lineage explorer.

<p align="center">
<img width="80%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/lineage/dataflow-lineage-expand.png" />
</p>

Note that you can only expand one task's upstreams and one task's downstreams at a time, to keep the visualization simple.

<p align="center">
<img width="80%" src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/lineage/dataflow-lineage-expand-2.png" />
</p>

## Adding Lineage

### Ingestion Source

If you're using an ingestion source that supports extraction of Lineage (e.g. **Table Lineage Capability**), then lineage information can be extracted automatically. The list of which sources support automatic lineage extraction can be found
[here](../../generated/lineage/automatic-lineage-extraction.md).
For detailed instructions, refer to the [source documentation](https://docs.datahub.com/integrations) for the source you are using.

### UI

As of `v0.9.5`, DataHub supports the manual editing of lineage between entities. Data experts are free to add or remove upstream and downstream lineage edges in both the Lineage Visualization screen as well as the Lineage tab on entity pages. Use this feature to supplement automatic lineage extraction or establish important entity relationships in sources that do not support automatic extraction. Editing lineage by hand is supported for Datasets, Charts, Dashboards, Data Jobs, ML Models and ML Model Groups.
Please refer to our [UI Guides on Lineage](./ui-lineage.md) for more information.

:::caution Recommendation on UI-based lineage

Lineage added by hand and programmatically may conflict with one another to cause unwanted overwrites.
It is strongly recommend that lineage is edited manually in cases where lineage information is not also extracted in automated fashion, e.g. by running an ingestion source. If you are going to manually edit lineage for an entity in which lineage is
automatically ingested, see if the appropriate ingestion source supports `incremental_lineage` and if so, consider enabling
that configuration flag. Note that if you do set this flag, lineage edges that used to exist will not be removed, and so
you may need to use time-based filtering to accurately determine current lineage.

ML Models and ML Model Groups keep jobs added by hand in the same aspect that ingestion writes. A source that writes that aspect, such as MLflow, removes jobs added by hand on its next run.

:::

### API

If you are not using a Lineage-support ingestion source, you can programmatically emit lineage edges between entities via API.
Please refer to [API Guides on Lineage](../../api/tutorials/lineage.md) for more information.
