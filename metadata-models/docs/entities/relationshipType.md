# Relationship Type

A relationship type names a relationship between entities, such as "Governed By" or "Subclass Of",
and describes its meaning. It backs a structured property flagged as a relationship: when that
property is assigned to an entity, DataHub writes a graph edge from the entity to each URN value,
typed by the relationship type's URN.

See [Use a Structured Property as a Relationship](../../../api/tutorials/structured-properties.md#use-a-structured-property-as-a-relationship)
for a walkthrough.

## Identity

A relationship type is identified by a single `id`, which forms the URN
`urn:li:relationshipType:<id>`, for example `urn:li:relationshipType:governedBy`.

## Important Capabilities

### Relationship Type Info

The `relationshipTypeInfo` aspect describes the relationship:

- **displayName**: Human-friendly name, for example "Governed By"
- **description**: What the relationship means
- **directionMode**: `DIRECTED` (from the assigned entity to the value, the default) or
  `UNDIRECTED` (symmetric)
- **transitive**: Whether chaining the relationship is meaningful (default `false`)
- **reverseDisplayName**: Display label for the reverse direction of a directed relationship, for
  example "Governs"
- **predicateIri**: The RDF predicate for the relationship, as a CURIE or full IRI, for example
  `skos:broader`
- **equivalentProperties**: Other predicates equivalent to this one, as CURIEs or full IRIs

These fields are informational. Graph queries treat every edge as directed, from the assigned
entity to the value, and don't follow transitivity.

Relationship types are searchable by their `id` and `displayName`.

### Common Aspects

- **status**: Soft-deletion state
- **institutionalMemory**: Links to related documentation

## Integration Points

### Structured Properties

A structured property becomes a relationship when its `structuredPropertySettings` set
`isRelationship: true` and point `relationshipType` at a relationship type. Each relationship type
backs at most one relationship property, and the property must point at a relationship type that
exists and isn't soft-deleted.

Deleting a relationship type deletes its property the same way. Soft-deleting the type
soft-deletes the property, and restoring the type restores it. Hard-deleting the type hard-deletes
the property, which removes its values and edges. A type whose property is still active can't be
hard-deleted: soft-delete it first.

### Configuration

Relationship types can only be created while `STRUCTURED_PROPERTY_GRAPH_EDGES_ENABLED` is `true`
(the default) and the graph backend is Elasticsearch or OpenSearch. On Neo4j they are rejected.
