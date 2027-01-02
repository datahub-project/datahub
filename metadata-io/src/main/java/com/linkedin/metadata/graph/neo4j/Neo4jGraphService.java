package com.linkedin.metadata.graph.neo4j;

import static com.linkedin.metadata.Constants.READ_ONLY_LOG;

import com.datahub.util.Statement;
import com.datahub.util.exception.RetryLimitReached;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;
import com.linkedin.common.UrnArray;
import com.linkedin.common.UrnArrayArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.aspect.models.graph.RelatedEntities;
import com.linkedin.metadata.aspect.models.graph.RelatedEntitiesScrollResult;
import com.linkedin.metadata.aspect.models.graph.RelatedEntity;
import com.linkedin.metadata.config.ConfigUtils;
import com.linkedin.metadata.config.graph.GraphServiceConfiguration;
import com.linkedin.metadata.graph.EntityLineageResult;
import com.linkedin.metadata.graph.GraphFilters;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.graph.LineageDirection;
import com.linkedin.metadata.graph.LineageGraphFilters;
import com.linkedin.metadata.graph.LineageRelationship;
import com.linkedin.metadata.graph.LineageRelationshipArray;
import com.linkedin.metadata.graph.RelatedEntitiesResult;
import com.linkedin.metadata.models.registry.LineageRegistry;
import com.linkedin.metadata.query.LineageFlags;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.query.filter.RelationshipFilter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.search.elasticsearch.query.request.SearchAfterWrapper;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.opentelemetry.instrumentation.annotations.WithSpan;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.ClassUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.time.StopWatch;
import org.neo4j.driver.Driver;
import org.neo4j.driver.Record;
import org.neo4j.driver.Result;
import org.neo4j.driver.Session;
import org.neo4j.driver.SessionConfig;
import org.neo4j.driver.Value;
import org.neo4j.driver.exceptions.Neo4jException;
import org.neo4j.driver.types.Relationship;

@Slf4j
public class Neo4jGraphService implements GraphService {

  private static final int MAX_TRANSACTION_RETRY = 3;

  /** A label that's safe between backticks in a query. */
  private static final Pattern PLAIN_LABEL = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");

  private static final String REVERSE_RELATIONSHIP_PREFIX = "r_";
  private static final String NOT_REVERSE =
      " AND NOT type(r) STARTS WITH '" + REVERSE_RELATIONSHIP_PREFIX + "'";

  private final LineageRegistry lineageRegistry;
  private final Driver driver;
  private final SessionConfig sessionConfig;
  @Getter private final GraphServiceConfiguration graphServiceConfig;
  private boolean canWrite = true;

  public Neo4jGraphService(
      @Nonnull LineageRegistry lineageRegistry,
      @Nonnull Driver driver,
      @Nonnull SessionConfig sessionConfig,
      @Nonnull GraphServiceConfiguration graphServiceConfig) {
    this.lineageRegistry = lineageRegistry;
    this.driver = driver;
    this.sessionConfig = sessionConfig;
    this.graphServiceConfig = graphServiceConfig;
  }

  public void setWritable(boolean writable) {
    canWrite = writable;
  }

  @Override
  public LineageRegistry getLineageRegistry() {
    return lineageRegistry;
  }

  @Override
  public void addEdge(@Nonnull final OperationContext opContext, @Nonnull final Edge edge) {
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return;
    }
    log.debug(
        "Adding Edge source: {}, destination: {}, type: {}",
        edge.getSource(),
        edge.getDestination(),
        edge.getRelationshipType());

    final String sourceType = edge.getSource().getEntityType();
    final String destinationType = edge.getDestination().getEntityType();
    final String sourceUrn = edge.getSource().toString();
    final String destinationUrn = edge.getDestination().toString();

    // Introduce startUrn, endUrn for real source node and destination node without consider direct
    // or indirect pattern match
    String endUrn = destinationUrn;
    String startUrn = sourceUrn;
    // Extra relationship typename start with r_ for
    // direct-outgoing-downstream/indirect-incoming-upstream relationships
    String reverseRelationshipType = REVERSE_RELATIONSHIP_PREFIX + edge.getRelationshipType();

    // Build parameterized query instead of string concatenation
    StringBuilder queryBuilder = new StringBuilder();
    queryBuilder.append("MERGE (source:").append(sourceType).append(" {urn: $sourceUrn}) ");
    queryBuilder.append("MERGE (destination:").append(destinationType).append(" {urn: $destUrn}) ");
    queryBuilder
        .append("MERGE (source)-[:")
        .append(edge.getRelationshipType())
        .append("]->(destination) ");

    if (isSourceDestReversed(sourceType, edge.getRelationshipType())) {
      endUrn = sourceUrn;
      startUrn = destinationUrn;
      queryBuilder
          .append("MERGE (destination)-[r:")
          .append(reverseRelationshipType)
          .append("]->(source) ");
    } else {
      queryBuilder
          .append("MERGE (source)-[r:")
          .append(reverseRelationshipType)
          .append("]->(destination) ");
    }

    // Add SET clause for properties
    List<String> propertySetters = new ArrayList<>();

    if (edge.getCreatedOn() != null) {
      propertySetters.add("r.createdOn = $createdOn");
    }
    if (edge.getCreatedActor() != null) {
      propertySetters.add("r.createdActor = $createdActor");
    }
    if (edge.getUpdatedOn() != null) {
      propertySetters.add("r.updatedOn = $updatedOn");
    }
    if (edge.getUpdatedActor() != null) {
      propertySetters.add("r.updatedActor = $updatedActor");
    }

    // Add custom properties
    if (edge.getProperties() != null) {
      for (Map.Entry<String, Object> entry : edge.getProperties().entrySet()) {
        final Set<String> preservedKeySet =
            Set.of("createdOn", "createdActor", "updatedOn", "updatedActor", "startUrn", "endUrn");
        if (preservedKeySet.contains(entry.getKey())) {
          throw new UnsupportedOperationException(
              String.format(
                  "Tried setting properties on graph edge but property key is preserved. Key: %s",
                  entry.getKey()));
        }
        if (entry.getValue() instanceof String) {
          propertySetters.add("r." + entry.getKey() + " = $prop_" + entry.getKey());
        } else {
          throw new UnsupportedOperationException(
              String.format(
                  "Tried setting properties on graph edge but property value type is not supported. Key: %s, Value: %s ",
                  entry.getKey(), entry.getValue()));
        }
      }
    }

    // Add startUrn and endUrn properties
    propertySetters.add("r.startUrn = $startUrn");
    propertySetters.add("r.endUrn = $endUrn");

    // Add SET clause if there are properties to set
    if (!propertySetters.isEmpty()) {
      queryBuilder.append("SET ").append(String.join(", ", propertySetters));
    }

    // Build parameters map
    Map<String, Object> params = new HashMap<>();
    params.put("sourceUrn", sourceUrn);
    params.put("destUrn", destinationUrn);
    params.put("startUrn", startUrn);
    params.put("endUrn", endUrn);

    if (edge.getCreatedOn() != null) {
      params.put("createdOn", edge.getCreatedOn());
    }
    if (edge.getCreatedActor() != null) {
      params.put("createdActor", edge.getCreatedActor());
    }
    if (edge.getUpdatedOn() != null) {
      params.put("updatedOn", edge.getUpdatedOn());
    }
    if (edge.getUpdatedActor() != null) {
      params.put("updatedActor", edge.getUpdatedActor());
    }

    // Add custom properties to parameters
    if (edge.getProperties() != null) {
      for (Map.Entry<String, Object> entry : edge.getProperties().entrySet()) {
        if (entry.getValue() instanceof String) {
          params.put("prop_" + entry.getKey(), entry.getValue());
        }
      }
    }

    // Execute the query
    final Statement statement = buildStatement(queryBuilder.toString(), params);
    executeStatements(Collections.singletonList(statement));
  }

  @Override
  public void upsertEdge(@Nonnull final OperationContext opContext, @Nonnull final Edge edge) {
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return;
    }
    addEdge(opContext, edge);
  }

  @Override
  public void removeEdge(@Nonnull final OperationContext opContext, @Nonnull final Edge edge) {
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return;
    }
    log.debug(
        "Deleting Edge source: {}, destination: {}, type: {}",
        edge.getSource(),
        edge.getDestination(),
        edge.getRelationshipType());

    final String sourceType = edge.getSource().getEntityType();
    final String destinationType = edge.getDestination().getEntityType();
    final String sourceUrn = edge.getSource().toString();
    final String destinationUrn = edge.getDestination().toString();

    String startUrn = sourceUrn;
    String startType = sourceType;
    String endUrn = destinationUrn;
    String endType = destinationType;
    String reverseRelationshipType = REVERSE_RELATIONSHIP_PREFIX + edge.getRelationshipType();

    if (isSourceDestReversed(sourceType, edge.getRelationshipType())) {
      endUrn = sourceUrn;
      endType = sourceType;
      startUrn = destinationUrn;
      startType = destinationType;
    }

    final List<Statement> statements = new ArrayList<>();

    // DELETE relationship - using parameterized query for property values
    final String mergeRelationshipTemplate =
        "MATCH (source:%s {urn: $sourceUrn})-[r:%s]->(destination:%s {urn: $destUrn}) DELETE r";

    // Format the query template with node labels and relationship type
    final String statement =
        String.format(
            mergeRelationshipTemplate, sourceType, edge.getRelationshipType(), destinationType);

    // Parameters for the first statement - only for property values
    Map<String, Object> params = new HashMap<>();
    params.put("sourceUrn", sourceUrn);
    params.put("destUrn", destinationUrn);

    statements.add(buildStatement(statement, params));

    // Format the query template for reverse relationship
    final String statementR =
        String.format(mergeRelationshipTemplate, startType, reverseRelationshipType, endType);

    // Parameters for the reverse relationship statement - only for property values
    Map<String, Object> paramsR = new HashMap<>();
    paramsR.put("sourceUrn", startUrn);
    paramsR.put("destUrn", endUrn);

    statements.add(buildStatement(statementR, paramsR));

    executeStatements(statements);
  }

  @Nonnull
  @Override
  public EntityLineageResult getLineage(
      @Nonnull final OperationContext opContext,
      @Nonnull Urn entityUrn,
      @Nonnull LineageGraphFilters lineageGraphFilters,
      int offset,
      @Nullable Integer count,
      int maxHops) {
    log.debug("Neo4j getLineage maxHops = {}", maxHops);
    count = ConfigUtils.applyLimit(graphServiceConfig, count);
    final var statementAndParams =
        generateLineageStatementAndParameters(
            entityUrn,
            lineageGraphFilters,
            maxHops,
            opContext.getSearchContext().getLineageFlags());

    final var statement = statementAndParams.getFirst();
    final var parameters = statementAndParams.getSecond();

    List<Record> neo4jResult =
        statement != null
            ? runQuery(buildStatement(statement, parameters)).list()
            : new ArrayList<>();

    LineageRelationshipArray relations = new LineageRelationshipArray();
    neo4jResult.stream()
        .skip(offset)
        .limit(count)
        .forEach(
            item -> {
              String urn = item.values().get(2).asNode().get("urn").asString();
              try {
                final var path = item.get(1).asPath();
                final List<Urn> nodeListAsPath =
                    StreamSupport.stream(path.nodes().spliterator(), false)
                        .map(node -> createFromString(node.get("urn").asString()))
                        .collect(Collectors.toList());

                final var firstRelationship =
                    Optional.ofNullable(Iterables.getFirst(path.relationships(), null));

                relations.add(
                    new LineageRelationship()
                        .setEntity(Urn.createFromString(urn))
                        // although firstRelationship should never be absent, provide "" as fallback
                        // value
                        .setType(firstRelationship.map(Relationship::type).orElse(""))
                        .setDegree(path.length())
                        .setPaths(new UrnArrayArray(new UrnArray(nodeListAsPath))));
              } catch (URISyntaxException ignored) {
                log.warn("Can't convert urn = {}, Error = {}", urn, ignored.getMessage());
              }
            });
    EntityLineageResult result =
        new EntityLineageResult()
            .setStart(offset)
            .setCount(relations.size())
            .setRelationships(relations)
            .setTotal(neo4jResult.size());

    log.debug("Neo4j getLineage results = {}", result);
    return result;
  }

  @Nonnull
  @Override
  public EntityLineageResult getImpactLineage(
      @Nonnull final OperationContext opContext,
      @Nonnull Urn entityUrn,
      @Nonnull LineageGraphFilters lineageGraphFilters,
      int maxHops) {
    // For Neo4j, we can reuse the existing getLineage method with appropriate parameters
    // since Neo4j doesn't have the same slice-based search capabilities as Elasticsearch
    log.debug("Neo4j getImpactLineage maxHops = {}", maxHops);
    return getLineage(opContext, entityUrn, lineageGraphFilters, 0, null, maxHops);
  }

  private String getPathFindingLabelFilter(Set<String> entityNames) {
    return entityNames.stream().map(x -> String.format("+%s", x)).collect(Collectors.joining("|"));
  }

  private String getPathFindingRelationshipFilter(
      @Nonnull Set<String> entityNames, @Nullable LineageDirection direction) {
    // relationshipFilter supports mixing different directions for various relation types,
    // so simply transform entries lineage registry into format of filter
    final var filterComponents = new HashSet<String>();
    for (final var entityName : entityNames) {
      if (direction != null) {
        for (final var edgeInfo : lineageRegistry.getLineageRelationships(entityName, direction)) {
          final var type = edgeInfo.getType();
          if (edgeInfo.getDirection() == RelationshipDirection.INCOMING) {
            filterComponents.add("<" + type);
          } else {
            filterComponents.add(type + ">");
          }
        }
      } else {
        // return disjunctive combination of edge types regardless of direction
        for (final var direction1 :
            List.of(LineageDirection.UPSTREAM, LineageDirection.DOWNSTREAM)) {
          for (final var edgeInfo :
              lineageRegistry.getLineageRelationships(entityName, direction1)) {
            filterComponents.add(edgeInfo.getType());
          }
        }
      }
    }
    return String.join("|", filterComponents);
  }

  private Pair<String, Map<String, Object>> generateLineageStatementAndParameters(
      @Nonnull Urn entityUrn,
      LineageGraphFilters lineageGraphFilters,
      int maxHops,
      @Nullable LineageFlags lineageFlags) {

    final var parameterMap =
        new HashMap<String, Object>(
            Map.of(
                "urn", entityUrn.toString(),
                "labelFilter",
                    getPathFindingLabelFilter(lineageGraphFilters.getAllowedEntityTypes()),
                "relationshipFilter",
                    getPathFindingRelationshipFilter(
                        lineageGraphFilters.getAllowedEntityTypes(),
                        lineageGraphFilters.getLineageDirection()),
                "maxHops", maxHops));

    final String entityType = entityUrn.getEntityType();

    if (lineageFlags == null
        || (lineageFlags.getStartTimeMillis() == null && lineageFlags.getEndTimeMillis() == null)) {
      // if no time filtering required, simply find all expansion paths to other nodes
      final var statement =
          String.format(
              "MATCH (a:%s {urn: $urn}) "
                  + "CALL apoc.path.spanningTree(a, { "
                  + "  relationshipFilter: $relationshipFilter, "
                  + "  labelFilter: $labelFilter, "
                  + "  minLevel: 1, "
                  + "  maxLevel: $maxHops "
                  + "}) "
                  + "YIELD path "
                  + "WITH a, path AS path "
                  + "RETURN a, path, last(nodes(path));",
              entityType);
      return Pair.of(statement, parameterMap);
    } else {
      // when needing time filtering, possibility on multiple paths between two
      // nodes must be considered, and we need to construct more complex query

      // use r_ edges until they are no longer useful
      final var relationFilter =
          getPathFindingRelationshipFilter(lineageGraphFilters.getAllowedEntityTypes(), null)
              .replaceAll("(\\w+)", "r_$1");
      final var relationshipPattern =
          String.format(
              (lineageGraphFilters.getLineageDirection() == LineageDirection.UPSTREAM
                  ? "<-[:%s*1..%d]-"
                  : "-[:%s*1..%d]->"),
              relationFilter,
              maxHops);

      // two steps:
      // 1. find list of nodes reachable within maxHops
      // 2. find the shortest paths from start node to every other node in these nodes
      //    (note: according to the docs of shortestPath, WHERE conditions are applied during path
      // exploration, not
      //     after path exploration is done)
      final var statement =
          String.format(
              "MATCH (a:%s {urn: $urn}) "
                  + "CALL apoc.path.subgraphNodes(a, { "
                  + "  relationshipFilter: $relationshipFilter, "
                  + "  labelFilter: $labelFilter, "
                  + "  minLevel: 1, "
                  + "  maxLevel: $maxHops "
                  + "}) "
                  + "YIELD node AS b "
                  + "WITH a, b "
                  + "MATCH path = shortestPath((a)"
                  + relationshipPattern
                  + "(b)) "
                  + "WHERE a <> b "
                  + "  AND ALL(rt IN relationships(path) WHERE "
                  + "    (rt.source IS NOT NULL AND rt.source = 'UI') OR "
                  + "    (rt.createdOn IS NULL AND rt.updatedOn IS NULL) OR "
                  + "    ($startTimeMillis <= rt.createdOn <= $endTimeMillis OR "
                  + "     $startTimeMillis <= rt.updatedOn <= $endTimeMillis) "
                  + "  ) "
                  + "RETURN a, path, b;",
              entityType);

      // provide dummy start/end time when not provided, so no need to
      // format clause differently if either of them is missing
      parameterMap.put(
          "startTimeMillis",
          lineageFlags.getStartTimeMillis() == null ? 0 : lineageFlags.getStartTimeMillis());
      parameterMap.put(
          "endTimeMillis",
          lineageFlags.getEndTimeMillis() == null
              ? System.currentTimeMillis()
              : lineageFlags.getEndTimeMillis());

      return Pair.of(statement, parameterMap);
    }
  }

  @Override
  @Nonnull
  public RelatedEntitiesResult findRelatedEntities(
      @Nonnull final OperationContext opContext,
      @Nonnull final GraphFilters graphFilters,
      final int offset,
      @Nullable Integer count) {

    count = ConfigUtils.applyLimit(graphServiceConfig, count);

    log.debug(
        "Finding related Neo4j nodes sourceType: {}, sourceEntityFilter: {}, destinationType: {}, destinationEntityFilter: {}, relationshipTypes: {}, relationshipFilter: {}, offset: {}, count: {}",
        graphFilters.getSourceTypes(),
        graphFilters.getSourceEntityFilter(),
        graphFilters.getDestinationTypes(),
        graphFilters.getDestinationEntityFilter(),
        graphFilters.getRelationshipTypes(),
        graphFilters.getRelationshipFilter(),
        offset,
        count);

    if (graphFilters.noResultsByType()) {
      return new RelatedEntitiesResult(offset, 0, 0, Collections.emptyList());
    }

    final Neo4jFilterFragments srcFilter =
        filterToFragments(graphFilters.getSourceEntityFilter(), "src");
    final Neo4jFilterFragments destFilter =
        filterToFragments(graphFilters.getDestinationEntityFilter(), "dest");
    final Neo4jFilterFragments edgeFilter =
        filterToFragments(graphFilters.getRelationshipFilter(), "r");

    final RelationshipDirection relationshipDirection = graphFilters.getRelationshipDirection();

    String matchTemplate = "MATCH (src %s)-[r%s %s]-(dest %s)%s";
    if (relationshipDirection == RelationshipDirection.INCOMING) {
      matchTemplate = "MATCH (src %s)<-[r%s %s]-(dest %s)%s";
    } else if (relationshipDirection == RelationshipDirection.OUTGOING) {
      matchTemplate = "MATCH (src %s)-[r%s %s]->(dest %s)%s";
    }

    String srcNodeLabel = StringUtils.EMPTY;
    // Label optimization only when every parseable source URN shares one entity type.
    if (srcFilter.hasConstraints()) {
      final String commonType = commonSourceNodeLabel(graphFilters.getSourceEntityFilter());
      if (commonType != null) {
        srcNodeLabel = commonType;
        matchTemplate = matchTemplate.replace("(src ", "(src:%s ");
      }
    }

    String relationshipTypeFilter = "";
    if (!graphFilters.getRelationshipTypes().isEmpty()) {
      relationshipTypeFilter = ":" + StringUtils.join(graphFilters.getRelationshipTypes(), "|");
    }

    String whereClause =
        computeEntityTypeWhereClause(
            graphFilters.getSourceTypes(), graphFilters.getDestinationTypes());
    whereClause =
        appendWherePredicates(
            whereClause,
            srcFilter.wherePredicates,
            destFilter.wherePredicates,
            edgeFilter.wherePredicates);

    // Build Statement strings
    String baseStatementString;

    if (StringUtils.isNotEmpty(srcNodeLabel)) {
      baseStatementString =
          String.format(
              matchTemplate,
              srcNodeLabel,
              srcFilter.propertyMap,
              relationshipTypeFilter,
              edgeFilter.propertyMap,
              destFilter.propertyMap,
              whereClause);
    } else {
      baseStatementString =
          String.format(
              matchTemplate,
              srcFilter.propertyMap,
              relationshipTypeFilter,
              edgeFilter.propertyMap,
              destFilter.propertyMap,
              whereClause);
    }
    log.debug(baseStatementString);

    final String returnNodes =
        "RETURN dest, type(r)"; // Return both related entity and the relationship type.
    final String returnCount = "RETURN count(*)"; // For getting the total results.

    final String resultStatementString =
        String.format("%s %s SKIP $offset LIMIT $count", baseStatementString, returnNodes);
    final String countStatementString = String.format("%s %s", baseStatementString, returnCount);

    // Build Statements
    final Statement resultStatement =
        new Statement(resultStatementString, ImmutableMap.of("offset", offset, "count", count));
    final Statement countStatement = new Statement(countStatementString, Collections.emptyMap());

    // Execute Queries
    final List<RelatedEntity> relatedEntities =
        runQuery(resultStatement)
            .list(
                record ->
                    new RelatedEntity(
                        record.values().get(1).asString(), // Relationship Type
                        record
                            .values()
                            .get(0)
                            .asNode()
                            .get("urn")
                            .asString(), // Urn TODO: Validate this works against Neo4j.
                        null));
    final int totalCount = runQuery(countStatement).single().get(0).asInt();
    return new RelatedEntitiesResult(offset, relatedEntities.size(), totalCount, relatedEntities);
  }

  private String computeEntityTypeWhereClause(
      @Nonnull final Set<String> sourceTypes, @Nonnull final Set<String> destinationTypes) {
    String whereClause = " WHERE left(type(r), 2)<>'r_' ";

    Boolean hasSourceTypes = sourceTypes != null && !sourceTypes.isEmpty();
    Boolean hasDestTypes = destinationTypes != null && !destinationTypes.isEmpty();
    // Parenthesize type OR-groups so AND with later predicates cannot bind into one branch.
    if (hasSourceTypes && hasDestTypes) {
      whereClause =
          String.format(
              " WHERE left(type(r), 2)<>'r_' AND %s AND %s",
              sourceTypes.stream()
                  .map(type -> "src:" + type)
                  .collect(Collectors.joining(" OR ", "(", ")")),
              destinationTypes.stream()
                  .map(type -> "dest:" + type)
                  .collect(Collectors.joining(" OR ", "(", ")")));
    } else if (hasSourceTypes) {
      whereClause =
          String.format(
              " WHERE left(type(r), 2)<>'r_' AND %s",
              sourceTypes.stream()
                  .map(type -> "src:" + type)
                  .collect(Collectors.joining(" OR ", "(", ")")));
    } else if (hasDestTypes) {
      whereClause =
          String.format(
              " WHERE left(type(r), 2)<>'r_' AND %s",
              destinationTypes.stream()
                  .map(type -> "dest:" + type)
                  .collect(Collectors.joining(" OR ", "(", ")")));
    }
    return whereClause;
  }

  public void removeNode(@Nonnull final OperationContext opContext, @Nonnull final Urn urn) {
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return;
    }

    log.debug("Removing Neo4j node with urn: {}", urn);
    final String srcNodeLabel = urn.getEntityType();

    // also delete any relationship going to or from it
    final String matchTemplate = "MATCH (node:%s {urn: $urn}) DETACH DELETE node";
    final String statement = String.format(matchTemplate, srcNodeLabel);

    final Map<String, Object> params = new HashMap<>();
    params.put("urn", urn.toString());

    runQuery(buildStatement(statement, params)).consume();
  }

  /**
   * Remove relationships and reverse relationships by check incoming/outgoing relationships. for
   * example: a-[consumes]->b, a<-[r_consumes]-b a-[produces]->b, a-[r_produces]->b should not
   * remove a<-[r_downstreamOf]-b when relationshipDirection equal incoming. should remove
   * a-[consumes]->b, a<-[r_consumes]-b, a-[produces]->b, a-[r_produces]->b when
   * relationshipDirection equal outgoing.
   *
   * @param urn Entity relationship type
   * @param relationshipTypes Entity relationship type
   * @param relationshipFilter Query relationship filter
   */
  public void removeEdgesFromNode(
      @Nonnull final OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final Set<String> relationshipTypes,
      @Nonnull final RelationshipFilter relationshipFilter) {
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return;
    }

    log.debug(
        "Removing Neo4j edge types from node with urn: {}, types: {}, filter: {}",
        urn,
        relationshipTypes,
        relationshipFilter);

    // also delete any relationship going to or from it
    final RelationshipDirection relationshipDirection = relationshipFilter.getDirection();
    final String srcNodeLabel = urn.getEntityType();

    String matchTemplate = "MATCH (src:%s {urn: $urn})-[r%s]-(dest) RETURN type(r), dest, 2";
    if (relationshipDirection == RelationshipDirection.INCOMING) {
      matchTemplate = "MATCH (src:%s {urn: $urn})<-[r%s]-(dest) RETURN type(r), dest, 0";
    } else if (relationshipDirection == RelationshipDirection.OUTGOING) {
      matchTemplate = "MATCH (src:%s {urn: $urn})-[r%s]->(dest) RETURN type(r), dest, 1";
    }

    String relationshipTypeFilter = "";
    if (!relationshipTypes.isEmpty()) {
      relationshipTypeFilter = ":" + StringUtils.join(relationshipTypes, "|");
    }
    final String statement = String.format(matchTemplate, srcNodeLabel, relationshipTypeFilter);

    final Map<String, Object> params = new HashMap<>();
    params.put("urn", urn.toString());
    List<Record> neo4jResult =
        statement != null ? runQuery(buildStatement(statement, params)).list() : new ArrayList<>();
    if (!neo4jResult.isEmpty()) {
      String removeMode = neo4jResult.get(0).values().get(2).toString();
      if (removeMode.equals("2")) {
        final String matchDeleteTemplate = "MATCH (src:%s {urn: $urn})-[r%s]-(dest) DELETE r";
        relationshipTypeFilter = "";
        if (!relationshipTypes.isEmpty()) {
          relationshipTypeFilter =
              ":"
                  + StringUtils.join(relationshipTypes, "|")
                  + "|r_"
                  + StringUtils.join(relationshipTypes, "|r_");
        }
        final String statementNoDirection =
            String.format(matchDeleteTemplate, srcNodeLabel, relationshipTypeFilter);
        runQuery(buildStatement(statementNoDirection, params)).consume();
      } else {
        for (Record typeDest : neo4jResult) {
          String relationshipType = typeDest.values().get(0).asString();
          String destUrnString = typeDest.values().get(1).asNode().get("urn").asString();
          Urn destUrn = createFromString(destUrnString);
          if (removeMode.equals("0")) {
            removeEdge(
                opContext, new Edge(destUrn, urn, relationshipType, null, null, null, null, null));
          } else {
            removeEdge(
                opContext, new Edge(urn, destUrn, relationshipType, null, null, null, null, null));
          }
        }
      }
    }
  }

  public void removeNodesMatchingLabel(@Nonnull String labelPattern) {
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return;
    }
    log.debug("Removing Neo4j nodes matching label {}", labelPattern);
    final String matchTemplate =
        "MATCH (n) WHERE any(l IN labels(n) WHERE l=~'%s') DETACH DELETE n";
    final String statement = String.format(matchTemplate, labelPattern);

    final Map<String, Object> params = new HashMap<>();

    runQuery(buildStatement(statement, params)).consume();
  }

  /**
   * The node labels equal to {@code name}, ignoring case. Labels are case-sensitive in Neo4j, while
   * entity type names are unique ignoring case, so an entity type's nodes can carry its name in
   * another case. Only plain identifiers, the kind {@link #addEdge} writes, are returned: a label
   * can't be a query parameter, so the label methods below put it in the query between backticks.
   */
  @Nonnull
  public List<String> findLabelsIgnoringCase(@Nonnull final String name) {
    if (!PLAIN_LABEL.matcher(name).matches()) {
      return List.of();
    }
    final List<String> labels;
    try (final Session session = driver.session(sessionConfig)) {
      labels =
          session.executeRead(
              tx ->
                  tx.run("CALL db.labels() YIELD label RETURN label")
                      .list(record -> record.get(0).asString()));
    }
    // Both sides are plain ASCII identifiers, so comparing them lower-cased is exact.
    final String lowerName = name.toLowerCase(Locale.ROOT);
    return labels.stream()
        .filter(label -> PLAIN_LABEL.matcher(label).matches())
        .filter(label -> label.toLowerCase(Locale.ROOT).equals(lowerName))
        .sorted()
        .toList();
  }

  /**
   * Counts the nodes that have one of {@code labels}, and their relationships. A relationship
   * between two such nodes is counted once.
   *
   * @throws IllegalArgumentException if a label isn't a plain identifier
   */
  @Nonnull
  public LabelCounts countNodesWithLabels(@Nonnull final List<String> labels) {
    if (labels.isEmpty()) {
      return new LabelCounts(0, 0);
    }
    final String anyLabel = anyLabel("m", labels);
    try (final Session session = driver.session(sessionConfig)) {
      return session.executeRead(
          tx -> {
            long nodes = 0;
            long relationships = 0;
            for (final String label : labels) {
              final String node = "(n:" + quoteLabel(label) + ")";
              nodes += tx.run("MATCH " + node + " RETURN count(n)").single().get(0).asLong();
              // Each relationship once, without collecting them: those that start at such a node,
              // plus those that end at one and start at a node with none of the labels.
              relationships +=
                  tx.run("MATCH " + node + "-[r]->() RETURN count(r)").single().get(0).asLong();
              relationships +=
                  tx.run("MATCH (m)-[r]->" + node + " WHERE NOT " + anyLabel + " RETURN count(r)")
                      .single()
                      .get(0)
                      .asLong();
            }
            return new LabelCounts(nodes, relationships);
          });
    }
  }

  /**
   * Deletes the nodes that have {@code label}, with all their relationships, in transactions of at
   * most {@code batchSize} nodes, until none is left. Nothing is deleted when the service is
   * read-only.
   *
   * @param betweenBatches called after each batch that deleted nodes, outside its transaction; an
   *     exception it throws stops the delete and propagates
   * @return the nodes and relationships deleted
   * @throws IllegalArgumentException if the label isn't a plain identifier
   */
  @Nonnull
  public LabelCounts deleteNodesWithLabel(
      @Nonnull final String label, final int batchSize, @Nonnull final Runnable betweenBatches) {
    final String statement =
        "MATCH (n:"
            + quoteLabel(label)
            + ") WITH n LIMIT $batchSize DETACH DELETE n RETURN count(*)";
    if (batchSize <= 0) {
      throw new IllegalArgumentException("The batch size must be positive, got " + batchSize);
    }
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return new LabelCounts(0, 0);
    }
    long nodes = 0;
    long relationships = 0;
    try (final Session session = driver.session(sessionConfig)) {
      while (true) {
        final LabelCounts batch =
            session.executeWrite(
                tx -> {
                  final Result result = tx.run(statement, Map.of("batchSize", batchSize));
                  final long deleted = result.single().get(0).asLong();
                  return new LabelCounts(
                      deleted, result.consume().counters().relationshipsDeleted());
                });
        if (batch.nodes() == 0) {
          break;
        }
        nodes += batch.nodes();
        relationships += batch.relationships();
        log.debug("Deleted {} Neo4j node(s) labelled {}, {} so far", batch.nodes(), label, nodes);
        betweenBatches.run();
      }
    }
    return new LabelCounts(nodes, relationships);
  }

  /**
   * Counts the relationships into nodes that have one of {@code labels} from nodes that have none
   * of them, by the start node's first label and the relationship type. Only the relationships an
   * edge is written as count: the reverse copy {@link #addEdge} writes for each edge, whose type
   * starts with {@value #REVERSE_RELATIONSHIP_PREFIX}, is left out. So is a relationship whose
   * start node has a label that {@code excluded} names and whose type is one of that label's.
   *
   * @throws IllegalArgumentException if a label isn't a plain identifier
   */
  @Nonnull
  public List<PairCount> countIncomingByLabelAndType(
      @Nonnull final List<String> labels, @Nonnull final Map<String, Set<String>> excluded) {
    if (labels.isEmpty()) {
      return List.of();
    }
    final Map<String, Object> params = new HashMap<>();
    final String match = incomingMatch(labels, excluded, params);
    try (final Session session = driver.session(sessionConfig)) {
      return session.executeRead(
          tx ->
              tx.run(
                      match
                          + " RETURN head(labels(m)) AS label, type(r) AS type, count(r) AS edges"
                          + " ORDER BY label, type",
                      params)
                  .list(
                      record ->
                          new PairCount(
                              nullableString(record.get("label")),
                              record.get("type").asString(),
                              record.get("edges").asLong())));
    }
  }

  /**
   * The relationships {@link #countIncomingByLabelAndType} counts, in order of start node urn,
   * relationship type, end node urn and relationship id: those of {@code pairs} when {@code
   * inPairs}, and every other one when not. The id breaks ties between relationships into nodes
   * whose labels differ only in case, which can share a urn.
   *
   * @param pairs start node label to relationship types
   * @param after the last relationship of the previous page, or null for the first page
   * @throws IllegalArgumentException if a label isn't a plain identifier
   */
  @Nonnull
  public List<LabelRelationship> findIncoming(
      @Nonnull final List<String> labels,
      @Nonnull final Map<String, Set<String>> excluded,
      @Nonnull final Map<String, Set<String>> pairs,
      final boolean inPairs,
      @Nullable final LabelRelationship after,
      final int limit) {
    if (labels.isEmpty() || (inPairs && pairs.isEmpty())) {
      return List.of();
    }
    final Map<String, Object> params = new HashMap<>();
    final StringBuilder query = new StringBuilder(incomingMatch(labels, excluded, params));
    if (!pairs.isEmpty()) {
      query.append(inPairs ? " AND " : " AND NOT ").append(pairsCondition(pairs, "pair", params));
    }
    if (after != null) {
      // Keyset paging on the sort order, so deletes between pages don't move later pages.
      query.append(
          " AND (coalesce(m.urn, '') > $afterSource"
              + " OR (coalesce(m.urn, '') = $afterSource AND type(r) > $afterType)"
              + " OR (coalesce(m.urn, '') = $afterSource AND type(r) = $afterType"
              + " AND coalesce(n.urn, '') > $afterDestination)"
              + " OR (coalesce(m.urn, '') = $afterSource AND type(r) = $afterType"
              + " AND coalesce(n.urn, '') = $afterDestination AND id(r) > $afterId))");
      params.put("afterSource", Objects.requireNonNullElse(after.sourceUrn(), ""));
      params.put("afterType", after.type());
      params.put("afterDestination", Objects.requireNonNullElse(after.destinationUrn(), ""));
      params.put("afterId", after.id());
    }
    params.put("limit", limit);
    query.append(
        RETURN_RELATIONSHIP
            + " ORDER BY coalesce(source, ''), type, coalesce(destination, ''), id LIMIT $limit");
    return readRelationships(query.toString(), params);
  }

  /**
   * Counts the relationships into nodes whose urn starts with one of {@code match}'s prefixes,
   * ignoring case, such as a schema field of an entity of a type, from nodes that are neither such
   * a node nor have one of its labels. Reverse copies are left out, as {@link
   * #countIncomingByLabelAndType} leaves them.
   *
   * @throws IllegalArgumentException if a label isn't a plain identifier
   */
  public long countIncomingByUrnPrefix(@Nonnull final UrnPrefixMatch match) {
    if (match.prefixes().isEmpty()) {
      return 0;
    }
    final Map<String, Object> params = new HashMap<>();
    final String query = urnPrefixMatch(match, params) + " RETURN count(r)";
    try (final Session session = driver.session(sessionConfig)) {
      return session.executeRead(tx -> tx.run(query, params).single().get(0).asLong());
    }
  }

  /**
   * The first {@code limit} relationships {@link #countIncomingByUrnPrefix} counts, in order of
   * start node urn, relationship type, end node urn and relationship id.
   *
   * @throws IllegalArgumentException if a label isn't a plain identifier
   */
  @Nonnull
  public List<LabelRelationship> findIncomingByUrnPrefix(
      @Nonnull final UrnPrefixMatch match, final int limit) {
    if (match.prefixes().isEmpty()) {
      return List.of();
    }
    final Map<String, Object> params = new HashMap<>();
    params.put("limit", limit);
    return readRelationships(
        urnPrefixMatch(match, params)
            + RETURN_RELATIONSHIP
            + " ORDER BY coalesce(source, ''), type, coalesce(destination, ''), id LIMIT $limit",
        params);
  }

  private static final String RETURN_RELATIONSHIP =
      " RETURN m.urn AS source, head(labels(m)) AS label, type(r) AS type, n.urn AS destination,"
          + " id(r) AS id";

  @Nonnull
  private List<LabelRelationship> readRelationships(
      @Nonnull final String query, @Nonnull final Map<String, Object> params) {
    try (final Session session = driver.session(sessionConfig)) {
      return session.executeRead(
          tx ->
              tx.run(query, params)
                  .list(
                      record ->
                          new LabelRelationship(
                              nullableString(record.get("source")),
                              nullableString(record.get("label")),
                              record.get("type").asString(),
                              nullableString(record.get("destination")),
                              record.get("id").asLong())));
    }
  }

  /** The MATCH and WHERE of {@link #countIncomingByUrnPrefix}; adds its parameters. */
  @Nonnull
  private static String urnPrefixMatch(
      @Nonnull final UrnPrefixMatch match, @Nonnull final Map<String, Object> params) {
    params.put("prefixes", match.prefixes().stream().map(p -> p.toLowerCase(Locale.ROOT)).toList());
    final StringBuilder query =
        new StringBuilder("MATCH (m)-[r]->(n) WHERE ")
            .append("any(p IN $prefixes WHERE toLower(coalesce(n.urn, '')) STARTS WITH p)")
            .append(" AND NOT any(p IN $prefixes WHERE toLower(coalesce(m.urn, '')) STARTS WITH p)")
            .append(NOT_REVERSE);
    if (!match.excludedLabels().isEmpty()) {
      query.append(" AND NOT ").append(anyLabel("m", match.excludedLabels()));
    }
    if (match.decidedPrefix() != null && !match.decided().isEmpty()) {
      params.put("decidedPrefix", match.decidedPrefix().toLowerCase(Locale.ROOT));
      query
          .append(" AND NOT (toLower(coalesce(n.urn, '')) STARTS WITH $decidedPrefix AND ")
          .append(pairsCondition(match.decided(), "decided", params))
          .append(")");
    }
    return query.toString();
  }

  /**
   * What {@link #countIncomingByUrnPrefix} matches.
   *
   * @param prefixes the start of the end nodes' urns; a start node whose urn starts with one is
   *     left out too
   * @param excludedLabels start nodes with one of these labels are left out
   * @param decidedPrefix with {@code decided}, the relationships into nodes whose urn starts with
   *     it, from a start node label to a type {@code decided} names, are left out; null for none
   * @param decided start node label to relationship types
   */
  public record UrnPrefixMatch(
      @Nonnull List<String> prefixes,
      @Nonnull List<String> excludedLabels,
      @Nullable String decidedPrefix,
      @Nonnull Map<String, Set<String>> decided) {
    public UrnPrefixMatch {
      prefixes = List.copyOf(prefixes);
      excludedLabels = List.copyOf(excludedLabels);
      decided = Map.copyOf(decided);
    }
  }

  /**
   * Counts the relationships out of nodes that have one of {@code labels}, without the reverse
   * copies {@link #addEdge} writes.
   *
   * @throws IllegalArgumentException if a label isn't a plain identifier
   */
  public long countOutgoing(@Nonnull final List<String> labels) {
    if (labels.isEmpty()) {
      return 0;
    }
    try (final Session session = driver.session(sessionConfig)) {
      return session.executeRead(
          tx ->
              tx.run(
                      "MATCH (n)-[r]->() WHERE "
                          + anyLabel("n", labels)
                          + NOT_REVERSE
                          + " RETURN count(r)")
                  .single()
                  .get(0)
                  .asLong());
    }
  }

  /** Relationships of one start node label and type, and how many there are. */
  public record PairCount(@Nullable String sourceLabel, @Nonnull String type, long count) {}

  /**
   * One relationship: its start node's urn and first label, its type, its end node's urn and its
   * id.
   */
  public record LabelRelationship(
      @Nullable String sourceUrn,
      @Nullable String sourceLabel,
      @Nonnull String type,
      @Nullable String destinationUrn,
      long id) {}

  /** The MATCH and WHERE of the relationships into {@code labels}; adds its parameters. */
  @Nonnull
  private static String incomingMatch(
      @Nonnull final List<String> labels,
      @Nonnull final Map<String, Set<String>> excluded,
      @Nonnull final Map<String, Object> params) {
    final StringBuilder match =
        new StringBuilder("MATCH (m)-[r]->(n) WHERE ")
            .append(anyLabel("n", labels))
            .append(" AND NOT ")
            .append(anyLabel("m", labels))
            .append(NOT_REVERSE);
    if (!excluded.isEmpty()) {
      match.append(" AND NOT ").append(pairsCondition(excluded, "excluded", params));
    }
    return match.toString();
  }

  /** {@code (m:A AND type(r) IN $p0) OR ...}, with each label's types as a parameter. */
  @Nonnull
  private static String pairsCondition(
      @Nonnull final Map<String, Set<String>> pairs,
      @Nonnull final String paramPrefix,
      @Nonnull final Map<String, Object> params) {
    final List<String> conditions = new ArrayList<>();
    for (final Map.Entry<String, Set<String>> entry : new TreeMap<>(pairs).entrySet()) {
      final String param = paramPrefix + conditions.size();
      conditions.add("(m:" + quoteLabel(entry.getKey()) + " AND type(r) IN $" + param + ")");
      params.put(param, List.copyOf(new TreeSet<>(entry.getValue())));
    }
    return conditions.stream().collect(Collectors.joining(" OR ", "(", ")"));
  }

  @Nullable
  private static String nullableString(@Nonnull final Value value) {
    return value.isNull() ? null : value.asString();
  }

  @Nonnull
  private static String anyLabel(@Nonnull final String node, @Nonnull final List<String> labels) {
    return labels.stream()
        .map(label -> node + ":" + quoteLabel(label))
        .collect(Collectors.joining(" OR ", "(", ")"));
  }

  /** Nodes with a label, and their relationships. */
  public record LabelCounts(long nodes, long relationships) {}

  @Nonnull
  private static String quoteLabel(@Nonnull final String label) {
    if (!PLAIN_LABEL.matcher(label).matches()) {
      throw new IllegalArgumentException("Not a plain Neo4j label: '" + label + "'");
    }
    return "`" + label + "`";
  }

  @Override
  public void clear(@Nonnull OperationContext opContext) {
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return;
    }
    removeNodesMatchingLabel(".*");
  }

  @VisibleForTesting
  public void wipe() {
    if (!canWrite) {
      log.warn(READ_ONLY_LOG);
      return;
    }
    runQuery(new Statement("MATCH (n) DETACH DELETE n", Map.of())).consume();
  }

  // visible for testing
  @Nonnull
  Statement buildStatement(@Nonnull String queryTemplate, @Nonnull Map<String, Object> params) {
    for (Map.Entry<String, Object> entry : params.entrySet()) {
      String k = entry.getKey();
      Object v = entry.getValue();
      params.put(k, toPropertyValue(v));
    }
    return new Statement(queryTemplate, params);
  }

  @Nonnull
  private Object toPropertyValue(@Nonnull Object obj) {
    if (obj instanceof Urn) {
      return obj.toString();
    }
    return obj;
  }

  @AllArgsConstructor
  @Data
  private static final class ExecutionResult {
    private long tookMs;
    private int retries;
  }

  /**
   * Executes a list of statements with parameters in one transaction.
   *
   * @param statements List of statements with parameters to be executed in order
   */
  private ExecutionResult executeStatements(@Nonnull List<Statement> statements) {
    final StopWatch stopWatch = new StopWatch();
    stopWatch.start();
    int retry = 0;
    try (final Session session = driver.session(sessionConfig)) {
      for (retry = 0; retry <= MAX_TRANSACTION_RETRY; retry++) {
        try {
          session.executeWrite(
              tx -> {
                for (Statement statement : statements) {
                  tx.run(statement.getCommandText(), statement.getParams());
                }
                return null;
              });
          break;
        } catch (Neo4jException e) {
          log.warn("Failed to execute Neo4j write transaction. Retry count: {}", retry, e);
          if (retry == MAX_TRANSACTION_RETRY) {
            throw new RetryLimitReached(
                "Failed to execute Neo4j write transaction after "
                    + MAX_TRANSACTION_RETRY
                    + " retries",
                e);
          }
        }
      }
    }

    stopWatch.stop();
    return new ExecutionResult(stopWatch.getTime(), retry);
  }

  /**
   * Runs a query statement with parameters and return StatementResult.
   *
   * @param statement a statement with parameters to be executed
   * @return list of elements in the query result
   */
  @Nonnull
  @WithSpan
  private Result runQuery(@Nonnull Statement statement) {
    log.debug("Running Neo4j query {}", statement);
    return driver.session(sessionConfig).run(statement.getCommandText(), statement.getParams());
  }

  // Returns "key:value" String, if value is not primitive, then use toString() and double quote it
  @Nonnull
  private static String toCriterionString(@Nonnull String key, @Nonnull Object value) {
    if (ClassUtils.isPrimitiveOrWrapper(value.getClass())) {
      return key + ":" + value;
    }

    return key + ":\"" + escapeCypherString(value.toString()) + "\"";
  }

  /**
   * Converts a {@link Filter} into Neo4j MATCH property-map criteria plus WHERE predicates.
   *
   * <p>Single-value EQUAL criteria stay in the node/relationship property map. Multi-value EQUAL
   * criteria become {@code alias.field IN [...]} WHERE predicates — Neo4j property maps cannot
   * express OR across values, and taking only {@code values.get(0)} silently under-filters.
   */
  @Nonnull
  @VisibleForTesting
  static Neo4jFilterFragments filterToFragments(@Nullable Filter filter, @Nonnull String alias) {
    if (filter == null || filter.getOr() == null) {
      return Neo4jFilterFragments.EMPTY;
    }
    return disjunctionToFragments(filter.getOr(), alias);
  }

  /**
   * Same as {@link #filterToFragments(Filter, String)} for relationship filters. {@link
   * RelationshipFilter} includes Filter fields in PDL but is not a Java subtype of {@link Filter}.
   */
  @Nonnull
  private static Neo4jFilterFragments filterToFragments(
      @Nullable RelationshipFilter filter, @Nonnull String alias) {
    if (filter == null || filter.getOr() == null) {
      return Neo4jFilterFragments.EMPTY;
    }
    return disjunctionToFragments(filter.getOr(), alias);
  }

  @Nonnull
  private static Neo4jFilterFragments disjunctionToFragments(
      @Nullable final ConjunctiveCriterionArray disjunction, @Nonnull String alias) {
    if (disjunction == null || disjunction.isEmpty()) {
      return Neo4jFilterFragments.EMPTY;
    }
    if (disjunction.size() > 1) {
      // TODO: Support disjunctions (ORs).
      throw new UnsupportedOperationException(
          "Neo4j query filter only supports 1 set of conjunction criteria");
    }
    final CriterionArray criterionArray =
        disjunction.get(0).getAnd() != null ? disjunction.get(0).getAnd() : new CriterionArray();
    return criterionToFragments(criterionArray, alias);
  }

  @Nonnull
  private static Neo4jFilterFragments criterionToFragments(
      @Nonnull CriterionArray criterionArray, @Nonnull String alias) {
    if (!criterionArray.stream()
        .allMatch(criterion -> Condition.EQUAL.equals(criterion.getCondition()))) {
      throw new RuntimeException(
          "Neo4j query filter only support EQUAL condition " + criterionArray);
    }

    final StringJoiner mapJoiner = new StringJoiner(",", "{", "}");
    final List<String> wherePredicates = new ArrayList<>();

    for (var criterion : criterionArray) {
      if (criterion.getValues() == null || criterion.getValues().isEmpty()) {
        // Fail closed — dropping an EQUAL constraint would over-match.
        throw new IllegalArgumentException(
            "Neo4j EQUAL criterion requires at least one value for field: " + criterion.getField());
      }
      if (criterion.getValues().size() == 1) {
        mapJoiner.add(toCriterionString(criterion.getField(), criterion.getValues().get(0)));
      } else {
        String inList =
            criterion.getValues().stream()
                .map(value -> "\"" + escapeCypherString(value) + "\"")
                .collect(Collectors.joining(", ", "[", "]"));
        wherePredicates.add(alias + "." + criterion.getField() + " IN " + inList);
      }
    }

    String propertyMap = mapJoiner.length() <= 2 ? "" : mapJoiner.toString();
    return new Neo4jFilterFragments(propertyMap, wherePredicates);
  }

  @Nonnull
  private static String escapeCypherString(@Nonnull String value) {
    return value.replace("\\", "\\\\").replace("\"", "\\\"");
  }

  /**
   * Returns the shared Neo4j node label for source filter URNs, or {@code null} when the filter has
   * no parseable URNs or mixes entity types (so a single label would under-match).
   */
  @Nullable
  @VisibleForTesting
  static String commonSourceNodeLabel(@Nullable Filter filter) {
    if (filter == null || filter.getOr() == null || filter.getOr().isEmpty()) {
      return null;
    }
    if (filter.getOr().get(0).getAnd() == null) {
      return null;
    }
    String commonType = null;
    boolean sawUrn = false;
    for (var criterion : filter.getOr().get(0).getAnd()) {
      if (criterion.getValues() == null) {
        continue;
      }
      for (String value : criterion.getValues()) {
        try {
          final String type = Urn.createFromString(value).getEntityType();
          sawUrn = true;
          if (commonType == null) {
            commonType = type;
          } else if (!commonType.equals(type)) {
            return null;
          }
        } catch (URISyntaxException ignored) {
          // Non-URN filter values (e.g. platform) do not participate in label selection.
        }
      }
    }
    return sawUrn ? commonType : null;
  }

  /**
   * Appends AND-joined predicates to an existing WHERE clause. Parenthesizes the existing body so
   * Cypher AND/OR precedence cannot let a new predicate apply to only one branch of a type OR.
   */
  @SafeVarargs
  @Nonnull
  @VisibleForTesting
  static String appendWherePredicates(
      @Nonnull String whereClause, @Nonnull List<String>... predicateGroups) {
    List<String> extras =
        java.util.Arrays.stream(predicateGroups)
            .flatMap(List::stream)
            .filter(StringUtils::isNotBlank)
            .collect(Collectors.toList());
    if (extras.isEmpty()) {
      return whereClause;
    }
    String joined = String.join(" AND ", extras);
    if (StringUtils.containsIgnoreCase(whereClause, "WHERE")) {
      String body = whereClause.replaceFirst("(?i)\\s*WHERE\\s+", "").trim();
      return " WHERE (" + body + ") AND " + joined;
    }
    return " WHERE " + joined;
  }

  @VisibleForTesting
  static final class Neo4jFilterFragments {
    static final Neo4jFilterFragments EMPTY = new Neo4jFilterFragments("", List.of());

    final String propertyMap;
    final List<String> wherePredicates;

    Neo4jFilterFragments(@Nonnull String propertyMap, @Nonnull List<String> wherePredicates) {
      this.propertyMap = propertyMap;
      this.wherePredicates = List.copyOf(wherePredicates);
    }

    boolean hasConstraints() {
      return StringUtils.isNotEmpty(propertyMap) || !wherePredicates.isEmpty();
    }
  }

  @Override
  public boolean supportsMultiHop() {
    return true;
  }

  /**
   * Reverse incoming/outgoing direction check by compare sourceType and relationshipType to
   * LineageSpec. for example: sourceType: dataset, relationshipType: downstreamOf. downstreamOf
   * relationship type and outgoing relationship direction for dataset from LineageSpec, is inside
   * upstreamEdges. source(dataset) -[downstreamOf]-> dest means upstreamEdge for source(dataset)
   * dest -[r_downstreamOf]-> source(dataset), need reverse source and dest * sourceType: datajob,
   * relationshipType: produces. produces relationship type and outgoing relationship direction for
   * datajob from LineageSpec, is inside downstreamEdges. source(datajob) -[produces]-> dest means
   * downstreamEdge for source(datajob) source(dataset) -[r_produces]-> dest, do not need to reverse
   * source and dest
   *
   * @param sourceType Entity type
   * @param relationshipType Entity relationship type
   */
  private boolean isSourceDestReversed(
      @Nonnull String sourceType, @Nonnull String relationshipType) {
    // Get real direction by check INCOMING/OUTGOING direction and RelationshipType
    LineageRegistry.LineageSpec sourceLineageSpec = getLineageRegistry().getLineageSpec(sourceType);
    if (sourceLineageSpec != null) {
      List<LineageRegistry.EdgeInfo> upstreamCheck =
          sourceLineageSpec.getUpstreamEdges().stream()
              .filter(
                  t ->
                      t.getDirection() == RelationshipDirection.OUTGOING
                          && t.getType().equals(relationshipType))
              .collect(Collectors.toList());
      if (!upstreamCheck.isEmpty() || sourceType.equals("schemaField")) {
        return true;
      }
    }
    return false;
  }

  protected static @Nullable Urn createFromString(@Nonnull String rawUrn) {
    try {
      return Urn.createFromString(rawUrn);
    } catch (URISyntaxException e) {
      return null;
    }
  }

  @Nonnull
  @Override
  public RelatedEntitiesScrollResult scrollRelatedEntities(
      @Nonnull OperationContext opContext,
      @Nonnull GraphFilters graphFilters,
      @Nonnull List<SortCriterion> sortCriteria,
      @Nullable String scrollId,
      @Nullable String keepAlive,
      @Nullable Integer count,
      @Nullable Long startTimeMillis,
      @Nullable Long endTimeMillis) {

    count = ConfigUtils.applyLimit(graphServiceConfig, count);

    if (graphFilters.noResultsByType()) {
      return new RelatedEntitiesScrollResult(0, 0, null, Collections.emptyList());
    }

    final Neo4jFilterFragments srcFilter =
        filterToFragments(graphFilters.getSourceEntityFilter(), "src");
    final Neo4jFilterFragments destFilter =
        filterToFragments(graphFilters.getDestinationEntityFilter(), "dest");
    final Neo4jFilterFragments edgeFilter =
        filterToFragments(graphFilters.getRelationshipFilter(), "r");

    final RelationshipDirection relationshipDirection = graphFilters.getRelationshipDirection();

    String matchTemplate = "MATCH (src %s)-[r%s %s]-(dest %s)%s";
    if (relationshipDirection == RelationshipDirection.INCOMING) {
      matchTemplate = "MATCH (src %s)<-[r%s %s]-(dest %s)%s";
    } else if (relationshipDirection == RelationshipDirection.OUTGOING) {
      matchTemplate = "MATCH (src %s)-[r%s %s]->(dest %s)%s";
    }

    String srcNodeLabel = StringUtils.EMPTY;
    // Label optimization only when every parseable source URN shares one entity type.
    if (srcFilter.hasConstraints()) {
      final String commonType = commonSourceNodeLabel(graphFilters.getSourceEntityFilter());
      if (commonType != null) {
        srcNodeLabel = commonType;
        matchTemplate = matchTemplate.replace("(src ", "(src:%s ");
      }
    }

    String relationshipTypeFilter = "";
    if (!graphFilters.getRelationshipTypes().isEmpty()) {
      relationshipTypeFilter = ":" + StringUtils.join(graphFilters.getRelationshipTypes(), "|");
    }

    String whereClause =
        computeEntityTypeWhereClause(
            graphFilters.getSourceTypes(), graphFilters.getDestinationTypes());
    whereClause =
        appendWherePredicates(
            whereClause,
            srcFilter.wherePredicates,
            destFilter.wherePredicates,
            edgeFilter.wherePredicates);

    // Build Statement strings
    String baseStatementString;

    if (StringUtils.isNotEmpty(srcNodeLabel)) {
      baseStatementString =
          String.format(
              matchTemplate,
              srcNodeLabel,
              srcFilter.propertyMap,
              relationshipTypeFilter,
              edgeFilter.propertyMap,
              destFilter.propertyMap,
              whereClause);
    } else {
      baseStatementString =
          String.format(
              matchTemplate,
              srcFilter.propertyMap,
              relationshipTypeFilter,
              edgeFilter.propertyMap,
              destFilter.propertyMap,
              whereClause);
    }
    log.debug(baseStatementString);

    final String returnNodes =
        "RETURN dest, src, type(r)"; // Return both related entity and the relationship type.
    final String returnCount = "RETURN count(*)"; // For getting the total results.

    final String resultStatementString =
        String.format("%s %s SKIP $offset LIMIT $count", baseStatementString, returnNodes);
    final String countStatementString = String.format("%s %s", baseStatementString, returnCount);

    int offset = 0;
    if (Objects.nonNull(scrollId)) {
      offset = Integer.valueOf(SearchAfterWrapper.fromScrollId(scrollId).getPitId().toString());
    }

    // Build Statements
    final Statement resultStatement =
        new Statement(resultStatementString, ImmutableMap.of("offset", offset, "count", count));
    final Statement countStatement = new Statement(countStatementString, Collections.emptyMap());

    // Execute Queries
    final List<RelatedEntities> relatedEntities =
        runQuery(resultStatement)
            .list(
                record ->
                    new RelatedEntities(
                        record.values().get(2).asString(), // Relationship Type
                        record.values().get(0).asNode().get("urn").asString(),
                        record.values().get(1).asNode().get("urn").asString(),
                        relationshipDirection,
                        null));
    final int totalCount = runQuery(countStatement).single().get(0).asInt();
    log.debug("Total Related Entities: {}", totalCount);
    String nextScrollId = null;
    if (relatedEntities.size() == count) {
      String pitId = Integer.toString(offset + count);
      nextScrollId = new SearchAfterWrapper(null, pitId, 0L).toScrollId();
    }
    return RelatedEntitiesScrollResult.builder()
        .entities(relatedEntities)
        .pageSize(relatedEntities.size())
        .numResults(totalCount)
        .scrollId(nextScrollId)
        .build();
  }

  @Override
  public List<Map<String, Object>> raw(OperationContext opContext, List<EdgeTuple> edgeTuples) {
    return List.of();
  }
}
