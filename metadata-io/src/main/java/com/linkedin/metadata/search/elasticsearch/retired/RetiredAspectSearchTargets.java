package com.linkedin.metadata.search.elasticsearch.retired;

import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.graph.elastic.utils.GraphQueryConstants;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.AspectMappingBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MappingConstants;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchFields;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.systemmetadata.ElasticSearchSystemMetadataService;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import javax.annotation.Nonnull;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.script.Script;
import org.opensearch.script.ScriptType;

/**
 * The data a retired aspect leaves in search stores whose documents and indices stay, as by-query
 * targets: its fields in the type's search documents, its graph edges and its system metadata.
 *
 * <p>Every index name comes from the operation's index convention, so a target never reaches
 * another tenant's indices. Entity types match ignoring case, as in {@link
 * RetiredEntityTypeSearchTargets}. Aspect, field and relationship names match exactly: they're the
 * names the stores hold, which the tombstone repeats as the registry spelled them. A target lists
 * only indices that exist. Search documents are found through mapped fields, so a field that holds
 * a value only in {@code _source} is removed with the rest of a document that matches, never on its
 * own.
 */
public final class RetiredAspectSearchTargets {

  static final String FIELDS_PARAM = "fields";
  static final String ASPECT_PARAM = "aspect";

  /**
   * Removes the fields in {@code params.fields} from the document. A document that holds none of
   * them is left as it is.
   */
  private static final String REMOVE_FIELDS =
      "boolean changed = false;"
          + " for (def field : params."
          + FIELDS_PARAM
          + ") { if (ctx._source.containsKey(field)) { ctx._source.remove(field); changed = true; } }"
          + " if (!changed) { ctx.op = 'noop'; }";

  /**
   * Removes {@code _aspects.<params.aspect>} and the root fields in {@code params.fields} from a
   * Search V3 document. A document that holds none of them is left as it is.
   */
  private static final String REMOVE_V3_ASPECT =
      "boolean changed = false;"
          + " def aspects = ctx._source['"
          + MappingConstants.ASPECTS_FIELD_NAME
          + "'];"
          + " if (aspects instanceof Map && aspects.containsKey(params."
          + ASPECT_PARAM
          + ")) { aspects.remove(params."
          + ASPECT_PARAM
          + "); changed = true; }"
          + " for (def field : params."
          + FIELDS_PARAM
          + ") { if (ctx._source.containsKey(field)) { ctx._source.remove(field); changed = true; } }"
          + " if (!changed) { ctx.op = 'noop'; }";

  /**
   * The relationship of the column-level lineage edges code writes for an aspect beside its
   * annotated relationships, by aspect name, as the graph index writer does for {@code
   * inputFields}: from a column of the entity, owned by no one. The other aspects that write
   * column-level lineage ({@code upstreamLineage}, {@code dataJobInputOutput}) set the entity as
   * the edge's lifecycle owner and declare the relationship themselves, so they need no entry.
   */
  private static final Map<String, String> UNOWNED_COLUMN_EDGES =
      Map.of(Constants.INPUT_FIELDS_ASPECT_NAME, "DownstreamOf");

  private RetiredAspectSearchTargets() {}

  /**
   * Clears a retired aspect's fields from the type's search documents, in place, in every index
   * that holds them and every reindex backing or rollback copy of those indices. Documents are
   * partial updates, so a copy kept for a swap-back still holds what the aspect wrote.
   *
   * <ul>
   *   <li>Search V2: {@code fields} in the type's entity index and its semantic sidecar, which
   *       takes the same document. No job when {@code fields} is empty.
   *   <li>Search V3: {@code _aspects.<aspect>} and the root copies in {@code fields}, in the index
   *       of the type's search group and the index keyed by the type itself, on the type's
   *       documents that hold {@code _aspects.<aspect>} or a root in {@code fields} that no other
   *       aspect of the type fills. A root other aspects fill through {@code copy_to} would keep
   *       matching after the aspect is gone. Many aspects index nothing under {@code _aspects}, so
   *       their documents are found only through their unshared roots.
   * </ul>
   *
   * @param fields the aspect's search fields to remove; leave out names another aspect of the type
   *     still writes
   */
  @Nonnull
  public static List<ByQueryJob> searchFields(
      OperationContext opContext,
      @Nonnull final String entityType,
      @Nonnull final String aspectName,
      @Nonnull final List<String> fields) {
    final IndexConvention convention = opContext.getSearchContext().getIndexConvention();
    final List<ByQueryJob> jobs = new ArrayList<>();
    if (!fields.isEmpty()) {
      final ByQueryChange removeFields = update(REMOVE_FIELDS, Map.of(FIELDS_PARAM, fields));
      jobs.add(
          new ByQueryJob(
              new DeleteByQueryTarget(
                  SearchComponent.SEARCH_V2,
                  copies(
                      opContext,
                      SearchComponent.SEARCH_V2,
                      Set.of(convention.getEntityIndexName(opContext, entityType))),
                  anyExists(fields)),
              removeFields));
      jobs.add(
          new ByQueryJob(
              new DeleteByQueryTarget(
                  SearchComponent.SEMANTIC,
                  copies(
                      opContext,
                      SearchComponent.SEMANTIC,
                      Set.of(convention.getEntityIndexNameSemantic(opContext, entityType))),
                  anyExists(fields)),
              removeFields));
    }
    final List<String> v3Fields =
        new ArrayList<>(
            unsharedV3Roots(opContext.getEntityRegistry(), entityType, aspectName, fields));
    v3Fields.add(MappingConstants.ASPECTS_FIELD_NAME + "." + aspectName);
    jobs.add(
        new ByQueryJob(
            new DeleteByQueryTarget(
                SearchComponent.SEARCH_V3,
                copies(opContext, SearchComponent.SEARCH_V3, v3Indices(opContext, entityType)),
                QueryBuilders.boolQuery()
                    .filter(
                        RetiredEntityTypeSearchTargets.typeQuery(
                            MappingConstants.ENTITY_TYPE_FIELD, entityType))
                    .filter(anyExists(v3Fields))),
            update(REMOVE_V3_ASPECT, Map.of(ASPECT_PARAM, aspectName, FIELDS_PARAM, fields))));
    return jobs;
  }

  /**
   * Graph edges a retired aspect of the type wrote, with one of the aspect's relationships:
   *
   * <ul>
   *   <li>from an entity of the type, owned by no one;
   *   <li>owned by an entity of the type, from any source: the column-level lineage its {@code
   *       upstreamLineage} or {@code dataJobInputOutput} writes between columns, of the entity or
   *       of other entities;
   *   <li>for {@code inputFields}, its {@code DownstreamOf} edges from a column of an entity of the
   *       type, owned by no one, which the graph index writer adds beside the aspect's annotated
   *       relationships.
   * </ul>
   *
   * An edge an entity of another type owns stays, even from an entity of the type: that entity's
   * aspect wrote it. The {@code inputFields} column edges are its alone, so another aspect's
   * relationship of the same name doesn't keep them. An empty target when {@code relationships} is
   * empty and the aspect writes no such column edges.
   *
   * @param relationships the aspect's relationships; leave out names another aspect of the type
   *     still writes
   */
  @Nonnull
  public static DeleteByQueryTarget graphEdges(
      OperationContext opContext,
      @Nonnull final String entityType,
      @Nonnull final String aspectName,
      @Nonnull final List<String> relationships) {
    final BoolQueryBuilder written =
        QueryBuilders.boolQuery()
            .should(
                QueryBuilders.boolQuery()
                    .filter(
                        RetiredEntityTypeSearchTargets.typeQuery(
                            GraphQueryConstants.SOURCE_TYPE, entityType))
                    .mustNot(QueryBuilders.existsQuery(Edge.EDGE_FIELD_LIFECYCLE_OWNER)))
            .should(
                RetiredEntityTypeSearchTargets.urnQuery(
                    Edge.EDGE_FIELD_LIFECYCLE_OWNER, entityType))
            .minimumShouldMatch(1);
    final BoolQueryBuilder query =
        QueryBuilders.boolQuery()
            .should(
                QueryBuilders.boolQuery()
                    .filter(
                        QueryBuilders.termsQuery(
                            GraphQueryConstants.RELATIONSHIP_TYPE, relationships))
                    .filter(written))
            .minimumShouldMatch(1);
    final String columnRelationship = UNOWNED_COLUMN_EDGES.get(aspectName);
    if (columnRelationship != null) {
      query.should(
          QueryBuilders.boolQuery()
              .filter(
                  QueryBuilders.termQuery(
                      GraphQueryConstants.RELATIONSHIP_TYPE, columnRelationship))
              .filter(
                  QueryBuilders.prefixQuery(
                          GraphQueryConstants.SOURCE_URN,
                          "urn:li:"
                              + Constants.SCHEMA_FIELD_ENTITY_NAME
                              + ":(urn:li:"
                              + entityType
                              + ":")
                      .caseInsensitive(true))
              .mustNot(QueryBuilders.existsQuery(Edge.EDGE_FIELD_LIFECYCLE_OWNER)));
    }
    return new DeleteByQueryTarget(
        SearchComponent.GRAPH,
        relationships.isEmpty() && columnRelationship == null
            ? List.of()
            : RetiredEntityTypeSearchTargets.graphIndices(opContext),
        query);
  }

  /** System metadata rows of the aspect on the type's urns. */
  @Nonnull
  public static DeleteByQueryTarget systemMetadata(
      OperationContext opContext,
      @Nonnull final String entityType,
      @Nonnull final String aspectName) {
    return new DeleteByQueryTarget(
        SearchComponent.SYSTEM_METADATA,
        RetiredEntityTypeSearchTargets.systemMetadataIndices(opContext),
        QueryBuilders.boolQuery()
            .filter(
                RetiredEntityTypeSearchTargets.urnQuery(
                    ElasticSearchSystemMetadataService.FIELD_URN, entityType))
            .filter(
                QueryBuilders.termQuery(
                    ElasticSearchSystemMetadataService.FIELD_ASPECT, aspectName)));
  }

  /**
   * The Search V3 indices that hold the type's documents: its search group's, when the registry
   * still has the type, and the one keyed by the type itself, where a build that gives each type
   * without a group its own index kept them.
   */
  @Nonnull
  private static Set<String> v3Indices(
      OperationContext opContext, @Nonnull final String entityType) {
    final IndexConvention convention = opContext.getSearchContext().getIndexConvention();
    final Set<String> indices = new LinkedHashSet<>();
    opContext
        .getEntityRegistry()
        .findEntitySpec(entityType)
        .ifPresent(
            spec ->
                indices.add(convention.getEntityIndexNameV3(opContext, V3IndexKeys.resolve(spec))));
    indices.add(convention.getEntityIndexNameV3(opContext, entityType));
    return indices;
  }

  /**
   * The names in {@code fields} that no other aspect of the type fills in a Search V3 document as a
   * root label its {@code _aspects} fields {@code copy_to}. The copy targets come from the same
   * aspect mappings the V3 index is built with. {@code fields} already leaves out the names another
   * aspect declares (see {@link #searchFields}), so only the copy targets are checked here. Every
   * name is unshared when the type isn't registered.
   */
  @Nonnull
  static List<String> unsharedV3Roots(
      @Nonnull final EntityRegistry registry,
      @Nonnull final String entityType,
      @Nonnull final String aspectName,
      @Nonnull final List<String> fields) {
    final Optional<EntitySpec> entitySpec = registry.findEntitySpec(entityType);
    if (entitySpec.isEmpty()) {
      return fields;
    }
    final Map<String, Object> aspectMappings =
        AspectMappingBuilder.createAspectMappings(
            entitySpec.get(),
            Map.of(),
            Map.of(),
            V3SearchFields.indexGroupSpecs(registry, List.of(entitySpec.get())));
    final Set<String> copyTargets = new HashSet<>();
    for (AspectSpec aspect : entitySpec.get().getAspectSpecs()) {
      if (!aspect.getName().equalsIgnoreCase(aspectName)) {
        addCopyTargets(aspectMappings.get(aspect.getName()), copyTargets);
      }
    }
    return fields.stream().filter(field -> !copyTargets.contains(field)).toList();
  }

  private static void addCopyTargets(final Object mapping, @Nonnull final Set<String> targets) {
    if (mapping instanceof Map<?, ?> map) {
      for (Map.Entry<?, ?> entry : map.entrySet()) {
        if (ESUtils.COPY_TO.equals(entry.getKey())) {
          if (entry.getValue() instanceof Collection<?> values) {
            values.forEach(value -> targets.add(String.valueOf(value)));
          } else if (entry.getValue() != null) {
            targets.add(String.valueOf(entry.getValue()));
          }
        } else {
          addCopyTargets(entry.getValue(), targets);
        }
      }
    }
  }

  /** Each index that exists, and its copies, in name order. */
  @Nonnull
  private static List<String> copies(
      OperationContext opContext,
      @Nonnull final SearchComponent component,
      @Nonnull final Set<String> indices) {
    final Set<String> found = new TreeSet<>();
    for (String index : indices) {
      // Names the wildcard matches that aren't copies belong to other indices, so they're dropped.
      found.addAll(
          RetiredEntityTypeIndices.indexAndCopies(opContext, component, index, new ArrayList<>()));
    }
    return new ArrayList<>(found);
  }

  @Nonnull
  private static QueryBuilder anyExists(@Nonnull final List<String> fields) {
    final BoolQueryBuilder query = QueryBuilders.boolQuery().minimumShouldMatch(1);
    fields.forEach(field -> query.should(QueryBuilders.existsQuery(field)));
    return query;
  }

  @Nonnull
  private static ByQueryChange update(
      @Nonnull final String source, @Nonnull final Map<String, Object> params) {
    return ByQueryChange.update(
        new Script(ScriptType.INLINE, Script.DEFAULT_SCRIPT_LANG, source, params));
  }
}
