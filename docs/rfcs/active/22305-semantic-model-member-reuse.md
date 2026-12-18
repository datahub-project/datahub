- Start Date: 2026-12-16
- RFC PR: [#22305](https://github.com/datahub-project/datahub/pull/22305)
- Discussion Issue: (none)
- Implementation PR(s): (leave this empty)

# Reusing Metrics and Datasets Across Semantic Models

## Summary

Every metric and logical dataset in DataHub belongs to exactly one semantic model, through a pointer on the member (`metricInfo.semanticModel`, `semanticModelProperties.semanticModel`). Another model cannot use it without copying it, and copies drift, so the same business concept ends up with several definitions. This RFC lets a semantic model **import** metrics and logical datasets that belong to other models. Imports are stored on the importing model, in one list in a new `semanticModelImports` aspect, so associating a member with a model never requires editing the member. A model's member lists (`SemanticModel.entities`, `SemanticModel.metrics`, and the UI built on them) return its own members and its imported members together. Because nothing is copied, each metric keeps one definition, which every model that imports it, and every person or agent reading those models, sees the same way.

This is the model that semantic layers are converging on. Snowflake added an `IMPORTS` clause to semantic views in December 2026 so that "common business definitions are authored once and reused by many semantic views", and Databricks, Power BI, Cube, Looker and Tableau support the same idea under other names (see [Prior art](#prior-art) and [References](#references)). DataHub should be able to represent it.

## Basic example

A central team publishes `sales_core`, which defines the metric `annualized_revenue` and the logical dataset `orders`. A BI team builds `regional_sales` and imports both.

Python SDK (proposed argument):

```python
from datahub.sdk import DataHubClient, SemanticModel

client = DataHubClient.from_env()

regional_sales = SemanticModel(
    platform="powerbi",
    path="finance",
    id="regional_sales",
    name="Regional Sales",
    imports=[
        "urn:li:metric:(urn:li:dataPlatform:databricks,finance.sales_core,annualized_revenue)",
        "urn:li:dataset:(urn:li:dataPlatform:databricks,finance.sales_core.orders,PROD)",
    ],
)
client.entities.upsert(regional_sales)
```

The stored aspect on `regional_sales`, with metrics and datasets in the same list:

```json
{
  "imports": [
    {
      "destinationUrn": "urn:li:metric:(urn:li:dataPlatform:databricks,finance.sales_core,annualized_revenue)",
      "created": { "time": 1797379200000, "actor": "urn:li:corpuser:jdoe" }
    },
    {
      "destinationUrn": "urn:li:dataset:(urn:li:dataPlatform:databricks,finance.sales_core.orders,PROD)"
    }
  ]
}
```

Nothing is written to `annualized_revenue` or `orders`.

Listing the model's metrics through GraphQL returns both its own and its imported metrics:

```graphql
query {
  semanticModel(
    urn: "urn:li:semanticModel:(urn:li:dataPlatform:powerbi,finance,regional_sales)"
  ) {
    metrics(input: { query: "*", start: 0, count: 20 }) {
      total
      searchResults {
        entity {
          urn
          ... on Metric {
            info {
              name
            }
            semanticModel {
              urn
            }
          }
        }
      }
    }
  }
}
```

`annualized_revenue` comes back with `semanticModel` set to `sales_core`, which is how clients tell an imported member from one the model defines itself.

## Motivation

Context is now at the centre of how organisations structure their metadata, and of DataHub's own direction as a context platform for both people and AI agents. Clean context needs **central definitions for anything that is reused**. A metric should have one definition, used consistently by every semantic model that needs it, with an explicit relationship from each of those models to that definition. An agent can then pick up the definition as it is, instead of finding and reconciling several copies. Making models easier to build is a useful side effect; consistent, explicit context is the goal.

Today, teams build semantic models from metrics and datasets that other teams already define and govern. A BI team builds a model from a warehouse model's metrics, datasets and joins. A use-case team builds a narrow model from a central one. A domain team reuses another domain's model.

Without reuse, each team copies the definition, and the copies drift. Take an `annualized_revenue` metric defined as total revenue from one revenue stream over the last twelve months. The defining team changes it to include a second stream. Every model that holds a copy keeps the old definition, and its consumers do not know the definition changed. Dashboards and AI agents then give different answers to the same question, and nothing in the catalog shows why.

DataHub cannot express reuse today:

- Membership is a single pointer on the member, so a member belongs to exactly one model.
- Using a metric in a second model means creating a second metric entity, with its own URN and its own expression. Owners, glossary terms, AI context and lineage are duplicated, and the definitions can diverge.
- `metricRelationships.derivedFrom` can link a copy to its original, but the copy keeps its own expression, so the drift remains. That field is for metrics calculated from other metrics, not for reuse.
- `SemanticModel.entities`, the metrics sidebar and the lineage explorer's model box all show a model's own members only.

### Prior art

Semantic layers now let one model reuse another's definitions without copying them, and in every one of them **the reusing model declares the link**:

- **Snowflake semantic views** added an `IMPORTS` clause (Preview, 11 December 2026). A composed semantic view is built "from the logical tables, relationships, facts, dimensions, and metrics of other semantic views", so that "common business definitions are authored once and reused by many semantic views". It can import everything or only selected metrics, and add its own tables, relationships and calculations. Imports are late-bound: a composed view "resolves imported objects at query time" and "doesn't freeze a snapshot of the source view's definitions". Imported definitions "are immutable in the composing view", and importing requires the `REFERENCES` privilege on each imported view. This is the behaviour this RFC asks DataHub to represent.
- **Databricks metric views:** "A metric view can be the source for another metric view", and `source.*` imports the parent's measures, with `EXCEPT` to leave some out. Wildcards are expanded when the view is created.
- **Power BI / Fabric:** a live connection reuses a shared semantic model as it is, and composite models ("chaining", up to three levels) reuse a model's measures and add local ones. Reused objects stay linked to their source through `SourceLineageTag`, even across renames.
- **Cube:** views expose measures and dimensions from cubes through `includes` (with `excludes`, `prefix` and `alias`), without redefining them.
- **Looker:** a project can import another project, and imported files are read-only; refinements layer changes on top.
- **Tableau:** published data sources are reused by many workbooks, and since 2026.2 can be extended or composed.
- **dbt Mesh** lets one project use another project's public models through cross-project `ref`. Cross-project metrics are not yet supported.

Across these products, the producer's control is over **access** (Snowflake `REFERENCES` and public versus private calculations, Power BI Build permission and its "Discourage DirectQuery connections" setting, dbt `access`), never over wiring. None of them writes a "used by" list onto the reused metric.

The Open Semantic Interchange specification (Apache Ossie) does not yet cover this. It states that "This specification does not define a bundle format or cross-model references", and lists reusable datasets and relationships shared across semantic models on its roadmap.

### Why the import is stored on the importing model

Deciding that model B uses a metric is model B's decision. It should not require writing to the metric:

- **The metric belongs to another team.** Its owners, and the connectors that ingest it, manage its aspects. Writing membership onto it needs edit rights on someone else's asset.
- **Connectors rewrite member aspects.** Connectors write `metricInfo` and `semanticModelProperties` as whole aspects on every run. Anything another team adds there is overwritten unless every connector learns to merge.
- **The metric's history should record changes to the metric.** If membership lived on the metric, every import and removal would create a new version of an aspect that holds the definition, and change events would look like definition changes.

DataHub already stores a one-to-many association on the side that decides it:

- **On the member, when the member's owner decides:** `domains`, `globalTags`, `glossaryTerms`, `ownership`, `container`, and group membership (`groupMembership`, which replaced the deprecated `corpGroupInfo.members`).
- **On the grouping, when the grouping's owner decides:** a data product's owner chooses its assets (`dataProductProperties.assets`, relationship `DataProductContains`), a dashboard's author chooses its charts (`dashboardInfo.chartEdges`), and a consumer declares the metrics it uses (`upstreamMetrics`, #19818).

Importing is decided by the importing model's owner, so it belongs with the second group. This also matches every product listed under Prior art.

## Requirements

- A semantic model can import metrics and logical datasets that belong to other semantic models, on the same platform or a different one.
- Importing never writes to the imported metric or dataset.
- The pointer from a member to the model that defines it (`metricInfo.semanticModel`, `semanticModelProperties.semanticModel`) does not change.
- A change to an imported member is visible in every importing model on the next read, with no copies to refresh.
- A model's member lists return its own and its imported members together, with paging, sorting and filters.
- Clients can tell an imported member from one the model defines, and see which model defines it.
- From a metric or logical dataset, DataHub can list every model that imports it.
- Writing imports needs edit rights on the importing model and view access to each imported member, but no edit rights on the imported member.
- View-based access control applies: a user who cannot view an imported member does not see it in the list.
- The change is additive: no existing aspect, field, URN or relationship changes, and current users need no migration.

### Extensibility

- Each import is a typed association record that includes `Edge`, so per-import fields can be added later without reshaping the aspect.
- The same aspect can later hold whole-model imports (see Future Work).
- **Importing is distinct from deriving.** Importing reuses an existing metric wholesale, unchanged. Deriving creates a new metric in this model that is calculated from an existing one. Derivation is a separate use case that `metricRelationships.derivedFrom` already covers, and this RFC does not change it.

## Non-Requirements

- Lineage between semantic models. A separate RFC, [Lineage Between Semantic Models](https://github.com/datahub-project/datahub/pull/22304), covers it.
- Derived metrics (a new metric calculated from existing ones), which `metricRelationships.derivedFrom` already supports.
- Importing a whole model, including members it gains later (see Future Work).
- Letting a member's owners approve or block imports (see Future Work).
- Translating a metric's expression into the importing platform's dialect. `MetricExpression` already holds several dialects; filling them in is out of scope.
- Deploying or syncing models to BI tools.

## Detailed design

### Data model

New aspect `metadata-models/src/main/pegasus/com/linkedin/semanticmodel/SemanticModelImports.pdl`, registered under `semanticModel` in `entity-registry.yml`. It follows the shape of data product membership: **one list** of association records covering several entity types, with one relationship named after the entity. Metrics and logical datasets share the list; there are no separate lists per type.

```pdl
namespace com.linkedin.semanticmodel

/**
 * Metrics and logical datasets defined in other semantic models that this model uses as they are.
 *
 * Declared by the importing model, as dataProductProperties.assets is declared by the data product
 * and upstreamMetrics by its consumer. Importing never writes to the imported member: the model that
 * defines a member is still metricInfo.semanticModel or semanticModelProperties.semanticModel on the
 * member. Kept separate from semanticModelInfo so that re-ingesting the importing model does not
 * clear its imports. Not lineage: model-to-model lineage is a separate concern.
 */
@Aspect = {
  "name": "semanticModelImports"
}
record SemanticModelImports {

  /**
   * Metrics and logical datasets (subtype Semantic Model Dataset) imported from other models.
   */
  @Relationship = {
    "/*/destinationUrn": {
      "name": "SemanticModelImports",
      "entityTypes": [ "metric", "dataset" ],
      "createdOn":    "imports/*/created/time",
      "createdActor": "imports/*/created/actor",
      "updatedOn":    "imports/*/lastModified/time",
      "updatedActor": "imports/*/lastModified/actor",
      "properties":   "imports/*/properties"
    }
  }
  @Searchable = {
    "/*/destinationUrn": {
      "fieldName": "importedMembers",
      "fieldType": "URN",
      "hasValuesFieldName": "hasImports",
      "queryByDefault": false
    }
  }
  imports: array[SemanticModelImportAssociation] = [ ]
}
```

```pdl
namespace com.linkedin.semanticmodel

import com.linkedin.common.Edge

/**
 * Represents an import of a metric or logical dataset into a semantic model.
 */
record SemanticModelImportAssociation includes Edge {

  /**
   * Name of an imported dataset inside this model, used in this model's joins.
   * Defaults to the dataset's own semanticModelProperties.alias. Set it when two
   * imported datasets, or an imported and an own dataset, share an alias.
   * Not used for metrics.
   */
  alias: optional string
}
```

The names follow existing conventions:

- **Record:** association records are named `<Name>Association` (`TagAssociation`, `GlossaryTermAssociation`, `DomainAssociation`, `DataProductAssociation`, and others). Like `DataProductAssociation`, the newest grouping-side association, this one includes `Edge`, as other newer edge lists such as `upstreamMetrics` and `dashboardInfo.chartEdges` do.
- **Relationship:** `SemanticModelImports` follows the `<Entity><Verb>` form used by `DataProductContains`, `DashboardContainsDashboard`, `RepositoryConsumes` and `DataProcessInstanceProduces`. The entity prefix keeps it distinct from generic verbs shared by many entities.
- **Term:** "import" is the term Snowflake uses for the same feature.

### Membership rules

For a model `M`:

- **Defined in `M`:** entities whose `semanticModel` pointer is `M` (what `SemanticModel.entities` returns today).
- **Imported by `M`:** the URNs in `M.semanticModelImports.imports`.
- **Members of `M`:** both together. An entity is listed once.
- **Imports name members, not models.** An import is the URN of a metric or logical dataset; the model it came from does not matter. Importing is choosing from the pool of metrics and logical datasets defined across all models. A model C can import any member it can view, including one that model B imports from model A: it is the same URN, and C imports it directly. There is no chain of imports to resolve.
- **Joins are not imported.** Joins are stored on the model that defines them (`semanticModelInfo.relationships`), and importing datasets does not bring those joins along. `M` declares the joins it needs in its own `semanticModelInfo.relationships`, using own aliases or import aliases.
- **Imports versus derived metrics:** imported definitions are read-only in `M`, as they are in Snowflake's composed views. If `M` needs a different calculation, that is a derived metric: a new metric defined in `M` with `metricRelationships.derivedFrom` pointing at the original. `M` can import the original and also define derived metrics on top of it.

### Reading members

DataHub has two existing ways to list a model's members: `SemanticModel.entities` (all members, through `ListSemanticModelEntitiesResolver`) and `SemanticModel.metrics` (root metrics only). Both read the same single `imports` list, with one aspect read before their existing search:

1. Read `M.semanticModelImports`.
2. Search across `metric` and `dataset`: `semanticModel = M` **or** the URN is one of the imported URNs.

It is still a single search, so paging, sorting, filters and the root-metric filter on `SemanticModel.metrics` keep working. Soft-deleted members drop out through the usual status filter, and members the caller cannot view drop out through view-based access control.

Both fields return own and imported members by default. A new optional input field, `excludeImported: Boolean = false`, restores today's behaviour for clients that need it. Semantic models are a Beta feature, so changing the default is acceptable; see Unresolved questions.

### GraphQL

- `SemanticModel.imports`: the aspect itself, with audit stamps and aliases. Exposing an aspect directly follows existing fields such as `Metric.metricUpstreams` and `Metric.aiContext`.
- `importedBy(input)`, added on both `Metric` and `Dataset`: the models that import the entity. It is a search over semantic models whose `importedMembers` field contains the entity.
- `updateSemanticModelImports(input: { urn, importsToAdd, importsToRemove })`: add and remove imports from the single list. It writes with a patch, so concurrent edits to different imports do not overwrite each other.

Clients tell an imported member from an own member by comparing the member's `semanticModel` with the model being viewed. No new membership field is needed.

### Validation

A new `SemanticModelImportsValidator` in `metadata-io/src/main/java/com/linkedin/metadata/aspect/validation/`, registered in `SpringStandardPluginConfiguration`:

- Each import is a `metric`, or a `dataset` that has a `semanticModelProperties` aspect.
- A model cannot import a member it defines.
- No URN appears twice.
- An import alias does not clash with another import alias or with the alias of a dataset defined in the model.

### Authorization

A new `SemanticModelImportsAuthorizationValidator`, following `DataProductMembershipAuthorizationValidator`, checks changes to `semanticModelImports` on every API:

- **Edit Entity on the importing model** for any change to its imports.
- **View access to each added member**: the **View Entity Page** privilege, enforced when view-based access control is enabled. A user cannot import a metric or dataset they are not allowed to see.
- **No privilege to edit the imported member.**

GraphQL uses the same checks through `AuthorizationUtils`, and REST through `AuthUtil.isAPIAuthorized*`. Reads apply view-based access control to each member.

### UI

- **Model page:** the Datasets and Metrics modules list own and imported members together, with a "Defined in" column. Own members keep their usual actions. Imported members have one model-level action, "Remove from this model". Editing an imported member happens on the member's own page, under its own permissions.
- **Metric and dataset pages:** next to "Defined in", an "Also in" list from `importedBy`.
- **Metrics sidebar:** an imported metric appears under each model that imports it. It is one entity shown in several places.
- **Editing:** an "Import" picker on the model page, searching metrics and logical datasets from other models.
- **Lineage explorer:** imported members are members of the importing model's box, so an entity can appear in more than one model box, as an asset in several data products already does.

### Edge cases

- **A member changes:** every importing model shows the change on the next read. "Also in" and impact analysis on the member show who is affected.
- **A member is deleted:** a hard delete removes the import through the standard reference cleanup. A soft-deleted member drops out of every member list.
- **A member moves to another model:** imports point at the URN, so they keep working. If it moves into the importing model itself, the validator rejects the now-redundant import on the next write, and the read path lists it once.
- **The importing model is deleted:** its imports are deleted with it. The imported members are not affected.
- **Cross-platform:** imports are URNs, so a model on one platform can import a metric defined in a model on another.
- **Size:** a model imports tens to hundreds of members in practice. The read path passes the imported URNs to search as one terms filter.

## How we teach this

- **Terms:** a member is _defined in_ one model and can be _imported_ by others. The short version: "a metric is defined once and can appear in many models". "Import" matches Snowflake's term for the same feature. Importing and deriving are taught as different things: importing reuses a metric as it is, deriving builds a new metric from one.
- **Docs to update:** the Metrics & Semantic Models feature guide and best-practices guide (replace "define the metric again in each model" with importing), the `semanticModel` and `metric` entity docs, the semantic model SDK tutorial, and the Ossie compatibility guide.
- **Ossie:** the Open Semantic Interchange specification describes one model per document and has no cross-model references yet. Exporting a model flattens its imported members into it, and the compatibility guide should say that DataHub records imports that Ossie cannot express today.
- **Audience:** data modellers, BI and analytics engineering teams, connector authors, and builders of agents that answer metric questions.

## Drawbacks

- **Membership comes from two places:** the pointer on the member and the imports on the model. Reads do one aspect read before their search.
- **Changing the default of `entities` and `metrics`** changes what existing clients get back. The `excludeImported` flag gives them a way back.
- **Plain search cannot filter by "imported by model B" directly** from the member's side. `importedBy` and the model's member list answer it instead.
- **A member's owners are not asked before their member is imported.** A breaking change to a metric reaches every importing model without that model's review. "Also in" and impact analysis make this visible but do not block it.

## Alternatives

The design follows one principle: **associating a member with a model must not require editing the member.** Each alternative below breaks that principle or leaves part of the problem unsolved.

1. **Copy members into each model, optionally linked with `derivedFrom`** (today). Each copy has its own URN and expression, so definitions drift. Owners, terms, AI context and lineage are duplicated.
2. **Make the member's pointer multi-valued** (`semanticModel: array[Urn]`). Changing the type breaks stored data and every typed client. Associating writes to the member, so it needs edit rights on another team's asset. Connectors rewrite `metricInfo` and `semanticModelProperties` as whole aspects, so they reset the list on every run.
3. **Add a list next to the pointer on the member, kept in sync by a mutation hook** (the pattern `DomainsSyncMutationHook` uses for `domains`). This avoids the breaking change, and the hook keeps the list across re-ingestion. But associating still writes to the member's definition aspect: every import and removal creates a new version of `metricInfo`, and it needs a privilege on the member (Edit Entity, or a new fine-grained privilege like Edit Domain).
4. **A separate membership aspect on the member**, like `domains` and `applications`. Connectors never write it, so there is no clobbering and no definition churn. But associating still writes to the member, so it needs either a privilege on the member or an authorization rule keyed on the model being added, and a model's imports are spread across the members it uses.
5. **Imports on the model plus a search copy on each member**, as data products do (`dataProductProperties.assets` plus the `dataProducts` aspect, kept in sync by `DataProductAssetsSideEffect`). This is the proposed design plus a side effect. The copy would let plain search filter members by "imported by", but it writes to every imported member and adds a moving part. It can be added later if that filter is needed.
6. **A new metric entity per use that inherits its definition** (an `inheritedFrom` edge to the original, with no expression of its own). Associating does not write to the original, and membership needs no change. But every use creates another entity, so one metric appears under several URNs in search, counts and agent answers. Readers outside GraphQL see an empty definition unless they follow the edge. Governance splits for anything not inherited (tags, glossary terms, PII). It also only covers metrics: datasets would still be copied, and drift. A model that needs its own calculation can already use a derived metric (`derivedFrom`).
7. **List every member on the model** (reviving the model-side `semanticModelInfo.datasets` for own and imported members). Own members would be recorded on both the model and the member, two sources of truth. Every connector would have to write the list as well as the pointer. It reverses #18956, which made the member's pointer the only record of which model defines it.
8. **Structured properties holding member URNs** (a workaround in use today). Nothing validates them, the UI cannot show imported members, and the rules live outside DataHub.
9. **Data products or domains as the grouping.** They carry different meaning, and they do not distinguish a member a model defines from one it uses.

## Rollout / Adoption Strategy

- The aspect is additive. Existing models, connectors and clients are unaffected, except that `entities` and `metrics` also return imported members once a model has imports. Until then, results are identical.
- It ships under the existing Metrics feature flag (`METRICS_ENABLED`).
- Users of a structured-property workaround can move with a one-off script that writes `semanticModelImports` from the property values and removes the property. The docs can include an example.
- The SDK change is a new optional argument, so existing code keeps working.
- Teams that already copied metrics can import the original and soft-delete the copy.

## Future Work

- **Whole-model imports:** importing every member of another model, including members it gains later, with excludes and an alias prefix. Snowflake imports everything from a view by default, Databricks has `source.*` with `EXCEPT`, and Cube has `includes: "*"` with `excludes`.
- **Owner control:** letting a member's owners mark it as available for import, or not. Comparable controls are Snowflake's public versus private calculations, dbt's `access`, and Power BI's "Discourage DirectQuery connections".
- **A search copy on members** (alternative 5), if filtering members by "imported by" in plain search is needed.
- **Connectors that emit imports.** Snowflake semantic views already expose imports through `DESCRIBE SEMANTIC VIEW`, `SHOW SEMANTIC VIEWS` and a `SEMANTIC_VIEW_IMPORTS` view, so the Snowflake connector is the natural first producer. Databricks metric views sourced from other metric views and Power BI composite models are the next candidates.
- **Metrics on business attributes:** define a metric on business attributes (the existing `businessAttribute` entity) instead of physical columns, so any dataset whose columns carry those attributes can compute it.
- **Imported members in agent-facing tools** (MCP server, Ask DataHub), so agents answer from the defining metric.

## Unresolved questions

- Should `SemanticModel.entities` and `SemanticModel.metrics` include imported members by default (proposed, with an `excludeImported` flag), or should a new field return them?
- If every dataset a join needs is imported from the same model, should that join be imported too? This RFC proposes that joins are not imported, because carrying them over means working out which of the owning model's joins are fully covered by the imports.
- Should the first version include the per-import `alias`, or wait until alias clashes are reported?
- Is a limit on the number of imports per model needed?

## References

The industry is moving towards defining semantics once and importing them into many models. Snowflake's December 2026 release is the closest match to this proposal.

**Snowflake (closest match)**

- [Release note: Semantic views composability (Preview), 11 December 2026](https://docs.snowflake.com/en/release-notes/2026/other/2026-12-11-semantic-views-composability-preview)
- [Composable semantic views (user guide)](https://docs.snowflake.com/en/user-guide/views-semantic/composable-semantic-views)
- [CREATE SEMANTIC VIEW, including the `IMPORTS` clause](https://docs.snowflake.com/en/sql-reference/sql/create-semantic-view)

**Other semantic layers**

- [Databricks: metric view YAML reference (a metric view as the source of another, `source.*`, `EXCEPT`)](https://docs.databricks.com/aws/en/uc-semantics/metric-views/yaml-reference)
- [Power BI: composite models and DirectQuery for Power BI semantic models](https://learn.microsoft.com/en-us/power-bi/transform-model/desktop-composite-models)
- [Power BI: lineage tags for semantic models (`SourceLineageTag`)](https://learn.microsoft.com/en-us/analysis-services/tom/lineage-tags-for-power-bi-semantic-models)
- [Power BI: discourage DirectQuery connections to a semantic model](https://learn.microsoft.com/en-us/power-bi/connect-data/desktop-discourage-directquery-connections-to-dataset)
- [Cube: view reference (`includes`, `excludes`, `prefix`, `alias`)](https://docs.cube.dev/reference/data-modeling/view)
- [Looker: importing files from other projects](https://docs.cloud.google.com/looker/docs/importing-projects)
- [Tableau: extending and composing published data sources](https://help.tableau.com/current/pro/desktop/en-us/datasource_extend_compose.htm)
- [dbt: project dependencies (cross-project `ref`)](https://docs.getdbt.com/docs/mesh/govern/project-dependencies)

**Open Semantic Interchange (Apache Ossie)**

- [Specification: one model per document, no cross-model references](https://github.com/apache/ossie/blob/main/core-spec/spec.md)
- [Roadmap: reusable datasets and relationships shared across semantic models](https://github.com/apache/ossie/blob/main/ROADMAP.md)
