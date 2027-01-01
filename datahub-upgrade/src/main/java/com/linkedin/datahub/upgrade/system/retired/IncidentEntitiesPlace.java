package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.models.registry.EntityRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import javax.annotation.Nonnull;

/**
 * Removes a urn of a retired entity type from an incident that is also on an entity of another
 * type. The incident stays on its other entities, as it would after a normal hard delete of the
 * entity. An incident whose entities are all of the type, or schema fields of it, is left to {@link
 * IncidentRecordLookup}, which deletes it with the type's data. One that also names a schema field
 * of the type is left as it is, with the reason: the edit removes only urns of the type.
 *
 * <p>Every stored {@code incidentInfo} that holds the type's urn prefix is read, as the incident
 * lookup's search finds only those the search index still has.
 */
public class IncidentEntitiesPlace extends StoredAspectPlace {

  static final String ID = "incidentEntities";

  static final Map<String, String> ENTITIES_FIELDS =
      Map.of("/entities/*", IncidentRecordLookup.FIELD);

  public IncidentEntitiesPlace(@Nonnull final AspectDao aspectDao) {
    super(aspectDao, Map.of());
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Override
  public void forEachCandidatePage(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Consumer<List<AspectRef>> consumer) {
    run.renewLock();
    StoredAspectScan.forEachPage(
        run,
        aspectDao,
        Constants.INCIDENT_ENTITY_NAME,
        Constants.INCIDENT_INFO_ASPECT_NAME,
        RetiredPaging.PAGE_SIZE,
        consumer);
  }

  /** Each incident that is on an entity of the type and one of another type. */
  @Nonnull
  @Override
  List<Referrer> decide(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final Map<AspectRef, RecordTemplate> stored) {
    final String entityType = run.getTombstone().entityType();
    final EntityRegistry registry = run.getOpContext().getEntityRegistry();
    final List<Referrer> referrers = new ArrayList<>();
    stored.forEach(
        (candidate, aspect) -> {
          final List<String> entities = RetiredRecordLookup.strings(aspect, "entities");
          if (entities.stream().allMatch(urn -> RetiredRecordLookup.isOfType(urn, entityType))) {
            return;
          }
          final Referrer referrer =
              atPaths(registry, candidate, aspect, entityType, ENTITIES_FIELDS);
          if (referrer != null) {
            referrers.add(referrer);
          }
        });
    return referrers;
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(CoveredField.field(Constants.INCIDENT_INFO_ASPECT_NAME, "/entities"));
  }
}
