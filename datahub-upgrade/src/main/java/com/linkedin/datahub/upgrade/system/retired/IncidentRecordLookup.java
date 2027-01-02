package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.GraphIndexSearch;
import com.linkedin.incident.IncidentInfo;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.SearchService;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Incidents on entities of the type, found by their {@code entities} search field. An incident is
 * about every entity in {@code incidentInfo.entities}, so one that is also on an entity of another
 * type isn't deleted: {@link IncidentEntitiesPlace} removes the type's urn from it, and counts it,
 * so this lookup keeps none. Decides the {@code IncidentOn} edges.
 */
public class IncidentRecordLookup extends RetiredRecordLookup {

  static final String ID = "incidents";
  static final String SEARCH_FIELD = "entities";
  static final String FIELD = Constants.INCIDENT_INFO_ASPECT_NAME + ".entities";

  /**
   * @param graphIndexSearch reads the graph index for edges from records into the type; null when
   *     the graph isn't stored in Elasticsearch or OpenSearch
   */
  public IncidentRecordLookup(
      @Nonnull final SearchService searchService,
      @Nullable final GraphIndexSearch graphIndexSearch,
      @Nonnull final AspectDao aspectDao,
      @Nonnull final RetiredRecordDeleter deleter) {
    super(
        searchService,
        graphIndexSearch,
        deleter,
        aspectDao,
        Constants.INCIDENT_ENTITY_NAME,
        Constants.INCIDENT_INFO_ASPECT_NAME,
        IncidentInfo.class);
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Nonnull
  @Override
  public String place() {
    return "incidents on entities of the type (incidentInfo.entities)";
  }

  /** The incidents to delete; the ones it would keep are {@link IncidentEntitiesPlace}'s. */
  @Nonnull
  @Override
  public RetiredReferenceFindings find(@Nonnull final RetiredTombstoneRun run) {
    final RetiredReferenceFindings findings = super.find(run);
    return new RetiredReferenceFindings(
        findings.found(),
        findings.skipped(),
        findings.failed(),
        findings.samples(),
        findings.skipReason(),
        null);
  }

  @Nonnull
  @Override
  public Set<String> decidedRelationships() {
    return Set.of("IncidentOn");
  }

  @Nonnull
  @Override
  Filter filter(@Nonnull final String entityType) {
    return urnPrefixFilter(SEARCH_FIELD, entityType);
  }

  @Nonnull
  @Override
  List<Subject> subjects(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn record,
      @Nullable final RecordTemplate aspect,
      @Nonnull final String entityType) {
    return urnSubjects(FIELD, strings(Objects.requireNonNull(aspect), "entities"), entityType);
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(CoveredField.field("incidentInfo", "/entities"));
  }
}
