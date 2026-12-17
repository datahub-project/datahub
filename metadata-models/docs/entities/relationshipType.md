# Relationship Type

A relationship type defines a custom relationship between entities, such as "Governed By" or
"Subclass Of".

DataHub has two kinds of relationships:

- **Built-in relationships**, such as `DownstreamOf` or `OwnedBy`, are defined in the metadata
  model's PDL schemas. They change only when the model changes.
- **Custom relationships** are dynamic: each is defined at runtime by a relationship type entity,
  with no change to the metadata model.

Edges of a custom relationship are stored in the graph like built-in ones and can be queried
through the same graph APIs. Their relationship type is the relationship type's URN, for example
`urn:li:relationshipType:governedBy`, where a built-in relationship uses a fixed name such as
`DownstreamOf`.

## Identity

A relationship type is identified by a single `id`, which forms the URN
`urn:li:relationshipType:<id>`.

## Important Capabilities

### Relationship Type Info

The `relationshipTypeInfo` aspect describes the relationship:

- **displayName**: Human-friendly name, for example "Governed By"
- **description**: What the relationship means
- **directionMode**: `DIRECTED` (the default) or `UNDIRECTED` (symmetric)
- **transitive**: Whether chaining the relationship is meaningful (default `false`)
- **reverseDisplayName**: Display label for the reverse direction of a directed relationship, for
  example "Governs"
- **predicateIri**: The RDF predicate for the relationship, as a CURIE or full IRI, for example
  `skos:broader`
- **equivalentProperties**: Other predicates equivalent to this one, as CURIEs or full IRIs

These fields are informational. Graph queries treat every custom relationship edge as directed
and don't follow transitivity.

Relationship types are searchable by their `id` and `displayName`.

### Common Aspects

- **status**: Soft-deletion state
- **institutionalMemory**: Links to related documentation

## Deleting a Relationship Type

A relationship type is deleted in two steps:

- Soft-deleting it stops new relationships of that type from being added. Existing edges stay in
  the graph, and restoring the type (`status.removed=false`) re-enables it.
- Hard-deleting it removes the relationship type and all of its edges. A relationship type that's
  in use must be soft-deleted before it can be hard-deleted.

## Configuration

Custom relationships need the Elasticsearch or OpenSearch graph service and
`STRUCTURED_PROPERTY_GRAPH_EDGES_ENABLED=true` (the default). When the flag is off, or on Neo4j,
creating a relationship type is rejected. See
[Environment Variables](../../../deploy/environment-vars.md#custom-relationships).
