package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.search.utils.QueryUtils.newFilter;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;

import com.datahub.util.RecordUtils;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataList;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.GraphIndexSearch;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.aspect.models.graph.Edge;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityAspectIdentifier;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchService;
import io.datahubproject.metadata.context.OperationContext;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.SortOrder;

/**
 * Finds the records of one kind that exist only for entities of a retired type, such as incidents
 * or assertions on them: a {@link Level#DELETE} place. {@link DeleteRetiredRecordsHandler} deletes
 * them with the type's data, through the product's normal hard delete for the kind, so their delete
 * hooks run. A kind whose urn holds the urn of an entity of the type, which the entity service
 * refuses, is deleted by urn from each store instead, with no hooks ({@link
 * RetiredRecordStoreDeleter}).
 *
 * <p>The records are found by a search on the field that holds the urn they are about, including
 * soft-deleted ones. On a version whose registry no longer knows the type, a record's search
 * document can lose the urn while its stored row and graph edges keep it: a write there indexes an
 * incident's entities without it. So a lookup with {@link #decidedRelationships()} also reads the
 * graph index for its records' edges of those relationships into the type or a schema field of it,
 * soft-deleted records included. A record found more than one way is decided and counted once.
 *
 * <p>Search matches the urn prefix without regard to case, and its documents can lag behind a
 * write, so each record found is then decided on what it stores:
 *
 * <ul>
 *   <li>every entity it is about is of the type: it is deleted, and counted under {@code
 *       count.<id>.found};
 *   <li>it is also about an entity of another type, such as an incident on an entity of the type
 *       and on a dataset: it is kept, and counted under {@code count.<id>Kept.found} at level
 *       {@link Level#STOP}. Removing only the retired urn needs the Warn handlers, so until they
 *       exist the record stops the tombstone, like any other reference;
 *   <li>it isn't about an entity of the type, or its stored value is gone: it is left alone, under
 *       {@code count.<id>.skipped};
 *   <li>its stored value can't be read: under {@code count.<id>.failed}, which fails the tombstone.
 * </ul>
 *
 * <p>An entity is "of the type" when its urn's entity type is the tombstone's, exactly, or it is a
 * schema field whose parent is. The stored value is read as stored: a normal read removes urns of
 * entity types the registry doesn't know, a retired one included, so a record about the type and a
 * dataset would read as about the dataset alone.
 *
 * <p>A record is still missed when neither its search document nor a graph edge names the type,
 * such as an incident or assertion whose document lost the urn and whose edge a graph rebuild on
 * that version dropped. With a graph backend other than Elasticsearch, no edges are read, so such a
 * record is missed once its document loses the urn.
 */
@Slf4j
public abstract class RetiredRecordLookup implements RetiredReferenceLookup {

  private final SearchService searchService;
  @Nullable private final GraphIndexSearch graphIndexSearch;
  private final RetiredRecordDeleter deleter;
  @Nullable protected final AspectDao aspectDao;
  private final String recordEntityName;
  @Nullable private final String aspectName;
  @Nullable private final Class<? extends RecordTemplate> aspectClass;

  /** What a record is decided to be. */
  enum Decision {
    /** Every entity it is about is of the type. */
    DELETE,
    /** It is about an entity of the type and one of another type. */
    KEEP,
    /** It isn't about an entity of the type, or its stored value is gone. */
    NOT_ABOUT_TYPE,
    /** Its stored value can't be read. */
    UNREADABLE
  }

  /**
   * One entity a record is about.
   *
   * @param field where the record names it, as {@code <aspect>.<field>}
   * @param value the urn, or for a version set its key's entity type
   * @param ofType whether it is of the retired type
   */
  record Subject(@Nonnull String field, @Nonnull String value, boolean ofType) {}

  /**
   * One record found, and what it was decided to be.
   *
   * @param field for {@link Decision#DELETE}, where it names the type; for {@link Decision#KEEP},
   *     where it names another entity, and that entity's urn
   */
  record Candidate(@Nonnull Urn urn, @Nonnull Decision decision, @Nullable String field) {}

  /**
   * @param graphIndexSearch reads the graph index for the edges of {@link #decidedRelationships()};
   *     null when the graph isn't stored in Elasticsearch or OpenSearch, or the lookup decides no
   *     relationships, and records are found without edges
   * @param recordEntityName the entity type of the records, such as {@code incident}
   * @param aspectName the aspect that says what a record is about, read as stored; null when the
   *     urn says it, as for schema fields
   */
  protected RetiredRecordLookup(
      @Nonnull final SearchService searchService,
      @Nullable final GraphIndexSearch graphIndexSearch,
      @Nonnull final RetiredRecordDeleter deleter,
      @Nullable final AspectDao aspectDao,
      @Nonnull final String recordEntityName,
      @Nullable final String aspectName,
      @Nullable final Class<? extends RecordTemplate> aspectClass) {
    this.searchService = Objects.requireNonNull(searchService, "searchService");
    this.graphIndexSearch = graphIndexSearch;
    this.deleter = Objects.requireNonNull(deleter, "deleter");
    this.recordEntityName = Objects.requireNonNull(recordEntityName, "recordEntityName");
    if ((aspectName == null) != (aspectClass == null)
        || (aspectName != null && aspectDao == null)) {
      throw new IllegalArgumentException(
          "An aspect to read needs its name, its class and the aspect DAO");
    }
    this.aspectDao = aspectDao;
    this.aspectName = aspectName;
    this.aspectClass = aspectClass;
  }

  /** No: the records exist for entities of the type; an aspect tombstone deletes none. */
  @Override
  public final boolean looksUpAspects() {
    return false;
  }

  @Nonnull
  @Override
  public final Level level() {
    return Level.DELETE;
  }

  /** The entity type of the records. */
  @Nonnull
  public final String recordEntityName() {
    return recordEntityName;
  }

  /**
   * The relationships from {@link #recordEntityName()} whose graph edges into the type come from
   * the fields this lookup decides on. {@link GraphEdgeReferenceLookup} doesn't count those edges,
   * since this lookup decides each such record.
   */
  @Nonnull
  public abstract Set<String> decidedRelationships();

  /** The search for records that may be about {@code entityType}. */
  @Nonnull
  abstract Filter filter(@Nonnull String entityType);

  /**
   * The entities {@code record} is about. {@code aspect} is its stored aspect, or null when the
   * lookup reads none. Throws if the aspect can't be read.
   */
  @Nonnull
  abstract List<Subject> subjects(
      @Nonnull OperationContext opContext,
      @Nonnull Urn record,
      @Nullable RecordTemplate aspect,
      @Nonnull String entityType);

  /**
   * Deletes one record the way the product's API does, so its delete hooks run.
   *
   * @throws Exception if the delete fails; the handler counts it and carries on
   */
  final void delete(@Nonnull OperationContext opContext, @Nonnull final Urn record)
      throws Exception {
    deleter.delete(opContext, record);
  }

  @Nonnull
  @Override
  public RetiredReferenceFindings find(@Nonnull final RetiredTombstoneRun run) {
    final RetiredReferenceFindings.Collector toDelete = RetiredReferenceFindings.collector();
    final RetiredReferenceFindings.Collector kept = RetiredReferenceFindings.collector();
    forEachPage(
        run,
        page -> {
          for (Candidate candidate : page) {
            switch (candidate.decision()) {
              case DELETE -> toDelete.found(candidate.urn().toString(), candidate.field());
              case KEEP -> kept.found(candidate.urn().toString(), candidate.field());
              case NOT_ABOUT_TYPE -> toDelete.skipped();
              case UNREADABLE -> toDelete.failed();
            }
          }
        });
    final RetiredReferenceFindings found = toDelete.build();
    return new RetiredReferenceFindings(
        found.found(), found.skipped(), found.failed(), found.samples(), null, kept.build());
  }

  /**
   * Finds every record that may be about the tombstone's type, a page at a time: by search, then by
   * graph edge. Decides each record once and passes each page to {@code consumer}. Renews the lock
   * between pages.
   *
   * @throws RuntimeException if the search, the graph index or the stored rows can't be read
   */
  void forEachPage(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Consumer<List<Candidate>> consumer) {
    final String entityType = run.getTombstone().entityType();
    final Set<String> seen = new HashSet<>();
    final Consumer<List<Urn>> decideNew =
        urns -> {
          final List<Urn> unseen = urns.stream().filter(urn -> seen.add(urn.toString())).toList();
          if (!unseen.isEmpty()) {
            consumer.accept(decide(run.getOpContext(), unseen, entityType));
          }
        };
    forEachSearchPage(run, entityType, decideNew);
    if (graphIndexSearch != null && !decidedRelationships().isEmpty()) {
      forEachEdgePage(run, entityType, decideNew);
    }
  }

  /** Searches every record that may be about {@code entityType}, a page at a time. */
  private void forEachSearchPage(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final String entityType,
      @Nonnull final Consumer<List<Urn>> pages) {
    scroll(run, searchService, List.of(recordEntityName), filter(entityType), pages);
  }

  /**
   * Scrolls the search documents of {@code entityNames} that match {@code filter}, soft-deleted
   * ones included, and passes the urns of each page to {@code consumer}. Renews the lock between
   * pages. An empty {@code entityNames} searches nothing.
   *
   * @throws RuntimeException if the search fails
   */
  static void scroll(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final SearchService searchService,
      @Nonnull final List<String> entityNames,
      @Nonnull final Filter filter,
      @Nonnull final Consumer<List<Urn>> consumer) {
    final OperationContext searchContext =
        run.getOpContext()
            .withSearchFlags(
                flags ->
                    flags
                        .setFulltext(false)
                        .setSkipCache(true)
                        .setSkipHighlighting(true)
                        .setSkipAggregates(true)
                        .setIncludeSoftDeleted(true));
    boolean first = true;
    for (List<String> searched : searches(entityNames)) {
      String scrollId = null;
      do {
        if (!first) {
          run.renewLock();
        }
        first = false;
        final ScrollResult page =
            searchService.scrollAcrossEntities(
                searchContext,
                searched,
                "*",
                filter,
                null,
                scrollId,
                null,
                RetiredPaging.PAGE_SIZE);
        final List<Urn> urns =
            page.getEntities().stream().map(SearchEntity::getEntity).collect(Collectors.toList());
        if (urns.isEmpty()) {
          break;
        }
        consumer.accept(urns);
        scrollId = page.getScrollId();
      } while (scrollId != null);
    }
  }

  /**
   * The entity types of each search {@link #scroll} runs for {@code entityNames}: one search for
   * all of them, except that ingestion sources get a search of their own. With view authorization
   * off, search refuses ingestion sources together with another type, for the system actor too.
   */
  @Nonnull
  static List<List<String>> searches(@Nonnull final List<String> entityNames) {
    final String ingestionSource = Constants.INGESTION_SOURCE_ENTITY_NAME;
    if (!entityNames.contains(ingestionSource)) {
      return entityNames.isEmpty() ? List.of() : List.of(entityNames);
    }
    final List<String> others =
        entityNames.stream().filter(name -> !ingestionSource.equals(name)).toList();
    return others.isEmpty()
        ? List.of(List.of(ingestionSource))
        : List.of(others, List.of(ingestionSource));
  }

  /**
   * Passes the source urns of the decided edges into {@code entityType}, a page at a time in order
   * of source urn, paged with {@code search_after} so the records deleted from one page don't move
   * the next. A record with several edges can come in more than one page.
   */
  private void forEachEdgePage(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final String entityType,
      @Nonnull final Consumer<List<Urn>> pages) {
    Object[] after = null;
    while (true) {
      run.renewLock();
      final SearchSourceBuilder source = edgeQuery(entityType).size(RetiredPaging.PAGE_SIZE);
      if (after != null) {
        source.searchAfter(after);
      }
      final SearchHit[] hits;
      try {
        hits =
            Objects.requireNonNull(graphIndexSearch)
                .search(run.getOpContext(), source)
                .getHits()
                .getHits();
      } catch (IOException e) {
        throw new UncheckedIOException("Couldn't search the graph index", e);
      }
      if (hits.length == 0) {
        return;
      }
      pages.accept(sourceUrns(hits));
      if (hits.length < RetiredPaging.PAGE_SIZE) {
        return;
      }
      after = hits[hits.length - 1].getSortValues();
    }
  }

  /**
   * The edges of {@link #decidedRelationships()} from records into {@code entityType} or a schema
   * field of it, soft-deleted records included, sorted for {@code search_after}. Edges that tie on
   * every sort field share their source, so a tie at a page boundary loses no record.
   */
  @Nonnull
  private SearchSourceBuilder edgeQuery(@Nonnull final String entityType) {
    return new SearchSourceBuilder()
        .query(
            QueryBuilders.boolQuery()
                .filter(
                    QueryBuilders.termQuery(IncomingEdgeIndex.SOURCE_ENTITY_TYPE, recordEntityName))
                .filter(
                    QueryBuilders.termsQuery(
                        IncomingEdgeIndex.RELATIONSHIP_TYPE, decidedRelationships()))
                .filter(
                    QueryBuilders.boolQuery()
                        .minimumShouldMatch(1)
                        .should(
                            QueryBuilders.termQuery(
                                IncomingEdgeIndex.DESTINATION_ENTITY_TYPE, entityType))
                        .should(
                            QueryBuilders.prefixQuery(
                                Edge.EDGE_DESTINATION_URN_FIELD,
                                schemaFieldUrnPrefix(entityType)))))
        .trackTotalHits(false)
        .fetchSource(new String[] {IncomingEdgeIndex.SOURCE_URN}, null)
        .sort(IncomingEdgeIndex.SOURCE_URN, SortOrder.ASC)
        .sort(IncomingEdgeIndex.RELATIONSHIP_TYPE, SortOrder.ASC)
        .sort(Edge.EDGE_DESTINATION_URN_FIELD, SortOrder.ASC);
  }

  /** The source urns of {@code hits}, each once, in order. */
  @Nonnull
  private static List<Urn> sourceUrns(@Nonnull final SearchHit[] hits) {
    final Set<String> urns = new LinkedHashSet<>();
    for (SearchHit hit : hits) {
      final Map<String, Object> document = hit.getSourceAsMap();
      if (document != null
          && document.get(Edge.EDGE_FIELD_SOURCE) instanceof Map<?, ?> source
          && source.get("urn") instanceof String urn) {
        urns.add(urn);
      }
    }
    return urns.stream().map(UrnUtils::getUrn).toList();
  }

  @Nonnull
  private List<Candidate> decide(
      @Nonnull OperationContext opContext,
      @Nonnull final List<Urn> urns,
      @Nonnull final String entityType) {
    final Map<String, EntityAspect> rows =
        aspectName == null ? Map.of() : readRows(opContext, urns);
    final List<Candidate> candidates = new ArrayList<>(urns.size());
    for (Urn urn : urns) {
      RecordTemplate aspect = null;
      if (aspectName != null) {
        final EntityAspect row = rows.get(urn.toString());
        if (row == null || row.getMetadata() == null) {
          candidates.add(new Candidate(urn, Decision.NOT_ABOUT_TYPE, null));
          continue;
        }
        try {
          aspect = RecordUtils.toRecordTemplate(aspectClass, row.getMetadata());
        } catch (RuntimeException e) {
          log.warn(
              "Couldn't read {} {} while looking for entity type {}",
              aspectName,
              urn,
              entityType,
              e);
          candidates.add(new Candidate(urn, Decision.UNREADABLE, null));
          continue;
        }
      }
      final List<Subject> subjects;
      try {
        subjects = subjects(opContext, urn, aspect, entityType);
      } catch (RuntimeException e) {
        log.warn(
            "Couldn't read what {} is about while looking for entity type {}", urn, entityType, e);
        candidates.add(new Candidate(urn, Decision.UNREADABLE, null));
        continue;
      }
      candidates.add(decide(urn, subjects));
    }
    return candidates;
  }

  /** Decides one record from the entities it is about. */
  @Nonnull
  static Candidate decide(@Nonnull final Urn urn, @Nonnull final List<Subject> subjects) {
    Subject ofType = null;
    Subject other = null;
    for (Subject subject : subjects) {
      if (subject.ofType()) {
        ofType = ofType == null ? subject : ofType;
      } else {
        other = other == null ? subject : other;
      }
    }
    if (ofType == null) {
      return new Candidate(urn, Decision.NOT_ABOUT_TYPE, null);
    }
    if (other != null) {
      return new Candidate(urn, Decision.KEEP, other.field() + ": " + other.value());
    }
    return new Candidate(urn, Decision.DELETE, ofType.field());
  }

  /** The latest stored rows of the page's aspect, by urn, read without removing unknown urns. */
  @Nonnull
  private Map<String, EntityAspect> readRows(
      @Nonnull OperationContext opContext, @Nonnull final List<Urn> urns) {
    final Set<EntityAspectIdentifier> keys =
        urns.stream()
            .map(urn -> new EntityAspectIdentifier(urn.toString(), aspectName, 0))
            .collect(Collectors.toSet());
    final Map<String, EntityAspect> rows = new LinkedHashMap<>();
    Objects.requireNonNull(aspectDao)
        .batchGet(opContext, keys, false)
        .forEach((key, row) -> rows.put(key.getUrn(), row));
    return rows;
  }

  /** A subject for a urn the record names at {@code field}. */
  @Nonnull
  static Subject urnSubject(
      @Nonnull final String field, @Nonnull final String value, @Nonnull final String entityType) {
    return new Subject(field, value, isOfType(value, entityType));
  }

  /**
   * Whether {@code value} is a urn of {@code entityType}, or of a schema field whose parent is. A
   * value that isn't a urn isn't of the type.
   */
  static boolean isOfType(@Nonnull final String value, @Nonnull final String entityType) {
    final Urn urn;
    try {
      urn = Urn.createFromString(value);
    } catch (URISyntaxException e) {
      return false;
    }
    if (entityType.equals(urn.getEntityType())) {
      return true;
    }
    if (Constants.SCHEMA_FIELD_ENTITY_NAME.equals(urn.getEntityType())
        && !urn.getEntityKey().getParts().isEmpty()) {
      return isOfType(urn.getEntityKey().get(0), entityType);
    }
    return false;
  }

  /**
   * One OR branch: {@code field} starts with {@code urn:li:<entityType>:} or with a schema field
   * urn of the type, {@code urn:li:schemaField:(urn:li:<entityType>:}. Search matches the prefix
   * without regard to case; {@link #isOfType} then checks the type exactly.
   */
  @Nonnull
  static Filter urnPrefixFilter(@Nonnull final String field, @Nonnull final String entityType) {
    return newFilter(
        buildCriterion(
            field, Condition.START_WITH, urnPrefix(entityType), schemaFieldUrnPrefix(entityType)));
  }

  /** {@code urn:li:<entityType>:}. */
  @Nonnull
  static String urnPrefix(@Nonnull final String entityType) {
    return "urn:li:" + entityType + ":";
  }

  /** {@code urn:li:schemaField:(urn:li:<entityType>:}, the start of a schema field of the type. */
  @Nonnull
  static String schemaFieldUrnPrefix(@Nonnull final String entityType) {
    return urnPrefix(Constants.SCHEMA_FIELD_ENTITY_NAME) + "(" + urnPrefix(entityType);
  }

  /** Each value as a subject named at {@code field}. */
  @Nonnull
  static List<Subject> urnSubjects(
      @Nonnull final String field,
      @Nonnull final List<String> values,
      @Nonnull final String entityType) {
    return values.stream().map(value -> urnSubject(field, value, entityType)).toList();
  }

  /**
   * The string at {@code field} of {@code aspect}, or each string in the list there, as stored;
   * empty when the field is absent.
   */
  @Nonnull
  static List<String> strings(@Nonnull final RecordTemplate aspect, @Nonnull final String field) {
    final Object value = aspect.data().get(field);
    if (value instanceof String string) {
      return List.of(string);
    }
    if (value instanceof DataList list) {
      return list.stream().filter(String.class::isInstance).map(String.class::cast).toList();
    }
    return List.of();
  }
}
