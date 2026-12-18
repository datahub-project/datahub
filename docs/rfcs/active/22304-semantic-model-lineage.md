- Start Date: 2026-12-10
- RFC PR: [#22304](https://github.com/datahub-project/datahub/pull/22304)
- Discussion Issue: (none)
- Implementation PR(s): (leave this empty)

# Lineage Between Semantic Models

## Summary

A semantic model in DataHub is a container. Lineage reaches its members (logical datasets and metrics), but not the model itself, so DataHub cannot record that one semantic model is built from another. This RFC adds a `semanticModelUpstreams` aspect to `semanticModel`. It holds `DerivedFrom` lineage edges to upstream semantic models on any platform. A semantic model then becomes a lineage node as well as a container, and impact analysis, provenance and lineage-based propagation work between models.

## Basic example

A BI team builds a `regional_sales` model on top of a central `sales_core` model that lives on a warehouse platform.

Python SDK (proposed `upstreams` argument):

```python
from datahub.sdk import DataHubClient, SemanticModel

client = DataHubClient.from_env()

regional_sales = SemanticModel(
    platform="powerbi",
    path="finance",
    id="regional_sales",
    name="Regional Sales",
    upstreams=[
        "urn:li:semanticModel:(urn:li:dataPlatform:databricks,finance,sales_core)",
    ],
)
client.entities.upsert(regional_sales)
```

GraphQL, through the existing `updateLineage` mutation:

```graphql
mutation {
  updateLineage(
    input: {
      edgesToAdd: [
        {
          upstreamUrn: "urn:li:semanticModel:(urn:li:dataPlatform:databricks,finance,sales_core)"
          downstreamUrn: "urn:li:semanticModel:(urn:li:dataPlatform:powerbi,finance,regional_sales)"
        }
      ]
      edgesToRemove: []
    }
  )
}
```

The stored aspect on `regional_sales`:

```json
{
  "upstreams": [
    {
      "destinationUrn": "urn:li:semanticModel:(urn:li:dataPlatform:databricks,finance,sales_core)",
      "created": { "time": 1796860800000, "actor": "urn:li:corpuser:jdoe" }
    }
  ]
}
```

## Motivation

Semantic models are often built on other semantic models:

- A BI tool's model is built on a warehouse semantic layer, for example a BI model that reuses the metrics, datasets and joins of a warehouse semantic view or metric view.
- A domain team publishes a model, for example an identity or authorization model, that other domain models consume.
- A central team publishes a governed model, and regional or use-case teams build narrower models from it.

Several modeling tools support this directly: LookML and Cube let a model `extends` another, dbt Mesh lets one project `ref` another project's public models, and BI tools let a model be built on a published model.

DataHub cannot represent this today:

- Since the container-model change (#18956), membership edges (`semanticModelProperties.semanticModel`, `metricInfo.semanticModel`) are not lineage. A semantic model is a container, not a hop in the lineage chain.
- `upstreamLineage` is registered on `semanticModel`, but `Upstream.dataset` is a `DatasetUrn`, so it can only point at datasets.
- The lineage explorer draws a semantic model as a box around its members (`SemanticModelGraphInitializer`), never as a node with its own edges.

As a result there is no answer to "which models are affected if I change this one?" or "which model was this one built from?". Propagation of tags, glossary terms or classifications cannot follow the derivation either. Teams that need the link today store it as a structured property with URN values. That is searchable, but it is not a graph edge, so it is missing from the lineage explorer, impact analysis and propagation, and nothing validates it.

Member-level lineage does not close the gap. A connector often knows that a model is built on another model without knowing the mapping for every member. Even when member edges exist, "model B is built on model A" is a governed fact in its own right, owned by the owner of model B.

### Why neighbouring model boxes are not enough

DataHub already draws relationships between groupings for data products (#18463). On a data product's lineage tab, the product is a box around its members. When a member's lineage reaches an asset in another data product, that product is drawn as its own box. The same view is planned for semantic models: the lineage explorer code reserves a slot for a semantic-model membership lookup (`useBulkBoundingBoxMemberships` and `BOUNDING_BOX_MEMBERSHIP_RESOLVED_ROOT_TYPES` in `lineageV3`). This approach is cheap, needs no model change, and should be built. It does not meet the requirements of this RFC, for four reasons:

- **The relationship between boxes is never stored.** The browser works out box-to-box lineage from the members' edges and uses it only to position the boxes. The edges it draws are member-to-member edges, and the GraphQL API returns no edge between groupings. Nothing outside that one tab can ask "which models are built on this one?": not impact analysis, not the lineage APIs, not search, not the MCP server, not external jobs.
- **Propagation needs a stored edge.** Propagation runs on the server and follows stored relationships. Tags, glossary terms or classifications can only flow from model A to model B if a relationship from B to A exists in the graph. A picture assembled in the browser cannot carry propagation.
- **It only appears when members are linked.** If no member of B has lineage into a member of A, no box for A appears. That is the common case when a connector knows a model is built on another model but not how each member maps, or when B reuses A's members without lineage edges of its own.
- **It cannot be owned or governed.** "Model B is built on model A" is a decision the owner of B makes and others rely on. A relationship inferred from member edges has no author, no audit stamp and no validation, and it changes whenever any member edge changes.

The neighbouring boxes and the edge proposed here work together: the boxes show what members connect, and the edge records what the owner declares.

The expected outcome is model-level lineage that is first-class, works across platforms, and is written and read through the same APIs as other lineage.

## Requirements

- A semantic model can declare one or more upstream semantic models, on the same platform or a different one.
- The edges are lineage edges. They appear in the lineage explorer, in impact analysis (`searchAcrossLineage`, `scrollAcrossLineage`), and in the lineage APIs that propagation uses.
- The relationship is stored in the graph, so server-side and external consumers (impact analysis, propagation, the MCP server, other jobs) can read it, not only the lineage explorer.
- A model can declare an upstream model even when no member-level lineage connects the two.
- The edges can be written through every API: aspect writes (OpenAPI, Rest.li, ingestion), GraphQL `updateLineage`, and the Python SDK.
- Validation and authorization behave the same on every API.
- Self-edges and direct two-model cycles are rejected.
- Existing container behaviour does not change: membership, bounding boxes in the lineage explorer, and `SemanticModel.entities` / `SemanticModel.metrics`.
- The change is additive: no existing aspect, URN or relationship changes, and current users need no migration.

### Extensibility

- Each edge is a standard `Edge`, so `Edge.properties` can carry a classification of the derivation (for example subset, extension or copy) without a schema change. A typed field can follow once the categories are agreed.
- A related RFC, [Reusing Metrics and Datasets Across Semantic Models](https://github.com/datahub-project/datahub/pull/22305), lets a semantic model reuse metrics and datasets from other models. It is independent of this one: reuse is membership, not lineage.
- Propagation and future work on transformation types can traverse the edge like any other lineage edge.

## Non-Requirements

- Sharing members between models. That is covered by a separate RFC, [Reusing Metrics and Datasets Across Semantic Models](https://github.com/datahub-project/datahub/pull/22305).
- Member-level lineage. It already exists (`upstreamLineage` on logical datasets, `metricUpstreams` on metrics).
- Connectors emitting the new aspect. Each connector can add it in a follow-up.
- Transformation types and propagation rules.
- Lineage between a semantic model and other entity types. Datasets can already be upstreams of a model through `upstreamLineage`, and consumers such as charts and dashboards already point at members.

## Detailed design

### Data model

New aspect `metadata-models/src/main/pegasus/com/linkedin/semanticmodel/SemanticModelUpstreams.pdl`, modelled on `UpstreamMetrics.pdl`:

```pdl
namespace com.linkedin.semanticmodel

import com.linkedin.common.Edge

/**
 * Semantic models this semantic model is built from.
 *
 * Declared by the downstream model, as upstreamLineage is on datasets.
 * Model-level only: lineage between members stays on each member
 * (upstreamLineage on logical datasets, metricUpstreams on metrics).
 */
@Aspect = {
  "name": "semanticModelUpstreams"
}
record SemanticModelUpstreams {

  /**
   * Write the full set on every update; an empty array clears stale edges.
   */
  @Relationship = {
    "/*/destinationUrn": {
      "name": "DerivedFrom",
      "entityTypes": [ "semanticModel" ],
      "isLineage": true,
      "createdOn":    "upstreams/*/created/time",
      "createdActor": "upstreams/*/created/actor",
      "updatedOn":    "upstreams/*/lastModified/time",
      "updatedActor": "upstreams/*/lastModified/actor",
      "properties":   "upstreams/*/properties"
    }
  }
  @Searchable = {
    "/*/destinationUrn": {
      "fieldName": "upstreamSemanticModels",
      "fieldType": "URN",
      "hasValuesFieldName": "hasUpstreamSemanticModels",
      "queryByDefault": false
    }
  }
  upstreams: array[Edge]
}
```

Register `semanticModelUpstreams` under `semanticModel` in `entity-registry.yml`.

**Why a new aspect rather than `upstreamLineage`:** `Upstream.dataset` is a `DatasetUrn`. Widening it to `Urn` would break typed clients and every consumer that assumes dataset upstreams. The same reasoning led to `metricUpstreams` and `upstreamMetrics` rather than reusing `upstreamLineage`.

**Relationship name:** `DerivedFrom` already means "built from" for metric-to-metric derivation (`metricRelationships.derivedFrom`). Reusing it keeps one name for one meaning. See Unresolved questions.

**Precedent:** DataHub already models lineage between two groupings of the same type. A `dashboard` groups charts and can be built from other dashboards: `dashboardInfo.dashboards` is a `DashboardContainsDashboard` lineage edge (since v0.15.0), and lineage search follows it, so impact analysis reaches a dashboard's charts and datasets through the dashboard it contains. Unlike dashboards, a semantic model's membership stays non-lineage (#18956), so this RFC adds the model-to-model edge as a separate aspect rather than reusing membership. Groupings are also gaining lineage of their own elsewhere: `application` declares edges in `applicationLineage`, and `dataFlow` recently gained an edge to its source repository (#20080, unreleased).

### Lineage registry and graph

`LineageRegistry` builds lineage specs from relationships marked `isLineage`, so `semanticModel` gains an upstream spec (`DerivedFrom`, outgoing) and a downstream spec (`DerivedFrom`, incoming) with no special-casing. The graph index writes the edges from the change log as usual. Tests extend `LineageRegistryTest` in the same way #19818 did for `upstreamMetrics`.

### Write paths

- **Aspect writes** (OpenAPI, Rest.li, ingestion): standard; no special handling.
- **GraphQL `updateLineage`:** `UpdateLineageResolver` switches on the downstream entity type (dataset, chart, dashboard, dataJob, dataFlow). Add a `semanticModel` case that accepts `semanticModel` upstreams and writes them through a new `LineageService` method. Any other pair involving a semantic model keeps failing closed, as unsupported pairs do today.
- **Python SDK:** an optional `upstreams` argument on `SemanticModel`, plus `add_upstream` / `remove_upstream` helpers, emitting `semanticModelUpstreams`.

### Validation

A new `SemanticModelUpstreamsValidator` in `metadata-io/src/main/java/com/linkedin/metadata/aspect/validation/`, registered in `SpringStandardPluginConfiguration`:

- Every destination is a `semanticModel` URN.
- No self-edge.
- No direct two-model cycle (A derived from B while B is derived from A), matching the rule `UpstreamMetricsValidator` applies to datasets and metrics. Longer cycles are tolerated, as they are in dataset lineage, because lineage traversal already handles cycles.

### Authorization

A new `SemanticModelUpstreamsAuthorizationValidator`, following `UpstreamMetricsAuthorizationValidator`: writing `semanticModelUpstreams` requires **Edit Lineage** or **Edit Entity** on the downstream model. GraphQL uses the same privilege check through `AuthorizationUtils`. Whether a privilege on each upstream model is also required is open; see Unresolved questions.

### GraphQL reads

`SemanticModel` already exposes `lineage(input: LineageInput!)`. Once the registry includes the new edges, that field returns upstream and downstream models without schema changes. Add a `semanticModelUpstreams` field for clients that want the raw aspect, with its audit stamps and properties.

### UI

- **Lineage explorer:** when the home entity is a semantic model, show its upstream and downstream models as nodes joined by `DerivedFrom` edges. Expanding a model node shows its members inside the existing box. If neighbouring model boxes are built (see Motivation), the declared edge is drawn between those boxes. This rendering mode is the largest piece of implementation work.
- **Impact analysis:** the lineage tab of a semantic model lists downstream semantic models.
- **Manual lineage:** extend `getValidEntityTypes` so a semantic model can pick semantic models as upstreams and downstreams, as #19875 did for metrics.
- **Summary page:** a property module listing "Built from" (upstreams) and "Used by" (downstreams).

### Edge cases

- **Upstream deleted:** a hard delete removes the edge through the standard reference cleanup. A soft-deleted upstream keeps the edge and shows as removed, as for other lineage.
- **Cross-platform and environments:** semantic model URNs already include the platform, and platform instances come from `dataPlatformInstance`, so edges between platforms need nothing extra.
- **Size:** a model has a handful of upstreams in practice, so an array of edges is well within aspect size limits.

## How we teach this

- **Terms:** "upstream semantic model" and "derived semantic model". Docs should separate model-level lineage (model to model) from member-level lineage (metric to logical dataset to physical table), which is unchanged.
- **Docs to update:** the Metrics & Semantic Models feature guide and best-practices guide (lineage sections), the `semanticModel` entity doc, the semantic model SDK tutorial, and the Ossie compatibility guide. Ossie describes a single model and has no cross-model construct.
- **Audience:** data modellers, BI and analytics engineering teams, and connector authors.

## Drawbacks

- A semantic model becomes both a container and a lineage node. That is two mental models for one entity, and the lineage explorer has to present both clearly.
- Model-level and member-level edges can disagree, for example when a model declares an upstream that none of its members read from.
- The new lineage explorer rendering is real front-end work.
- Impact analysis results grow for models with many downstreams.

## Alternatives

1. **Structured property with URN values** (today's workaround). Searchable, but it is not a graph edge: it does not appear in the lineage explorer, impact analysis or propagation, and it is not validated.
2. **Widen `upstreamLineage`** by changing `Upstream.dataset` to a generic `Urn`. This breaks typed clients and every consumer that assumes dataset upstreams.
3. **Neighbouring model boxes worked out from member lineage**, as the lineage explorer does for data products and plans for semantic models. It needs no model change, but the relationship lives only in the browser: it is not stored, so impact analysis, propagation and the APIs cannot use it; it appears only when members are linked; and it cannot be owned or validated. See "Why neighbouring model boxes are not enough". It is worth building alongside this proposal, not instead of it.
4. **Compute model lineage from member lineage on the server** at read time. This would make the inferred relationship queryable, but it fans out over every member, still cannot express a derivation when member mappings are unknown, and still cannot be owned or governed. It could later complement this proposal as a "suggested upstream".
5. **Generic container-to-container lineage.** Broader than needed: containers such as databases and schemas have no derivation meaning.
6. **Do nothing.** Users keep relying on property links and get no impact analysis between models.

## Rollout / Adoption Strategy

- The aspect is additive, so existing models are unaffected and no migration is needed.
- It ships under the existing Metrics feature flag (`METRICS_ENABLED`), like the rest of the semantic model surface.
- Users of a structured-property workaround can move with a one-off script that reads the property values, writes `semanticModelUpstreams`, and removes the property. The docs can include an example.
- The SDK change is a new optional argument, so existing code keeps working.

## Future Work

- Member reuse across models, proposed separately in [Reusing Metrics and Datasets Across Semantic Models](https://github.com/datahub-project/datahub/pull/22305).
- Connector support, for example BI connectors whose models are built on warehouse semantic models.
- A typed derivation kind on the edge.
- Propagation that follows model-to-model edges. The tag and term propagation actions in `datahub-actions` follow dataset lineage (`DownstreamOf`) and write to datasets only. They would need to follow `DerivedFrom` and write to semantic models.
- Neighbouring model boxes in the lineage explorer, as described in Motivation.
- Model lineage in agent-facing tools (MCP server, Ask DataHub).

## Unresolved questions

- Should the relationship reuse `DerivedFrom` or get its own name, such as `BuiltOn`?
- Should writing an edge also require a privilege on each upstream model, as `upstreamMetrics` requires on each destination metric?
- In the lineage explorer, when should a semantic model render as a node and when as a box?
- Should impact analysis on a model continue through its members to their downstream consumers?
- Should a typed derivation kind be part of the first version?
- Is `semanticModel` included in the entity types that lineage search queries by default, or does that list need extending?
