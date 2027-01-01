---
title: Grouping Lineage by Lens
description: "Group a lineage graph by platform, domain, glossary term, or a custom lens to see how data flows at a high level."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Grouping Lineage by Lens

<FeatureAvailability saasOnly />

:::note
[Lineage filters](filtering-grouped-lineage.md) are in Public Beta. Their features, UI, and configuration options are subject to change.
:::

Lineage graphs with many assets can be difficult to navigate. Often you want a high-level view of how data flows, e.g. which platforms it passes through, which domains consume it, or where Gold-tier data comes from.

**Group by** merges connected assets that share a value, such as a platform, domain, or glossary term, into a single **group** node that shows the number of assets it contains. For example, a lineage spanning dozens of tables, models, and dashboards can be viewed as **PostgreSQL (12) → Spark (12) → S3 (12) → Spark (11) → Snowflake (11)**. Each group can then be expanded to explore further.

<p align="center">
  <img width="90%" src="/imgs/lineage-group-by/lineage-grouped-platform.png" alt="A lineage graph grouped by platform"/>
</p>

Available in DataHub Cloud **v2.4.0** and later.

## Key Concepts

| Term             | Definition                                                                                                                                                                              |
| ---------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Lens**         | Determines how the graph is grouped. DataHub provides three built-in lenses: **Platform**, **Domain**, and **Glossary Term**. Admins can also create [custom lenses](custom-lenses.md). |
| **Group**        | A set of connected assets that share a lens value, displayed as a single node with a count. The asset whose lineage you are viewing is never grouped.                                   |
| **Pass-through** | An asset with no value for the lens (e.g. an asset with no domain). It is not displayed or counted, but lineage continues through it.                                                   |
| **Filter**       | A condition, e.g. _Platform is Snowflake_ or _Glossary Term is PII_, that limits which assets are grouped and counted. Assets that don't match are passed through.                      |

Groups are computed on the server one hop at a time, so Group by supports lineage graphs that are too large to display asset by asset.

## Next Steps

1. **[Using Group By](using-group-by.md)**: select a lens, expand groups, and view the assets in each group.
2. **[Filtering Grouped Lineage](filtering-grouped-lineage.md)**: limit a grouped graph to assets that match specific criteria.
3. **[Creating Custom Lenses](custom-lenses.md)**: define your own lens, e.g. one that groups by Medallion tier.

## Enabling This Feature

### Group By

Group by is on by default. For self-managed deployments, turn it off by setting `LINEAGE_GROUP_BY_ENABLED=false` on GMS and the integrations service and restarting them, or via Helm:

```yaml
global:
  datahub:
    lineageGroupByEnabled: false
```

`global.datahub.lineageGroupByEnabled` also controls the `get_lineage_groups`, `get_lineage_group_members`, and `list_lineage_lenses` tools on DataHub's MCP server, which allow AI agents, e.g. Ask DataHub, to summarize lineage using groups.

When Group by is off, the **Group by** section is hidden from the lineage graph, and shared links that specify a lens open the ungrouped graph.

### Lineage Filters

[Lineage filters](filtering-grouped-lineage.md) are in Public Beta. They are on by default for DataHub Cloud instances on v2.5.0 or later.

Self-managed deployments have them off by default. To turn them on, set the following environment variable on GMS and restart it:

```bash
LINEAGE_FILTERS_ENABLED=true
```

Or via Helm:

```yaml
datahub-gms:
  lineageFiltersEnabled: true
```

Filters only work while Group by is on. If you turned Group by off, turn it back on as well: remove `LINEAGE_GROUP_BY_ENABLED=false` from GMS and the integrations service, or set `global.datahub.lineageGroupByEnabled: true` in Helm.

## Related Reading

- [Lineage](../lineage.md): how DataHub captures lineage.
- [Managing Lineage via UI](../ui-lineage.md): viewing and editing lineage edges.
- [Lineage Impact Analysis](../../../act-on-metadata/impact-analysis.md): a searchable list of all assets upstream or downstream of an asset.
