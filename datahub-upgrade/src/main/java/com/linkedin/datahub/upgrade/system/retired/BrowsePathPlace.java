package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.BROWSE_PATHS_V2_ASPECT_NAME;

import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import com.linkedin.metadata.models.registry.EntityRegistry;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Removes the entries of a retired entity type from browse paths ({@code browsePathsV2}): an entry
 * whose {@code urn} or {@code id} is a urn of the type goes, and the rest of the path stays. An
 * entry's {@code id} is its urn when it has one. A path with an entry whose urn nests one of the
 * type, such as a data job of a retired data flow, is left, with the reason.
 *
 * <p>A browse path is indexed only as text split at its separators, so no search finds a urn inside
 * it: every stored {@code browsePathsV2} of each entity type that has the aspect is scanned.
 */
public class BrowsePathPlace extends StoredAspectPlace {

  static final String ID = "browsePaths";

  static final String PATH = "path";
  static final String ENTRY_URN = "urn";
  static final String ENTRY_ID = "id";

  static final String FIELD = BROWSE_PATHS_V2_ASPECT_NAME + "." + PATH;
  static final List<String> PATHS = List.of("/path/*/urn", "/path/*/id");

  public BrowsePathPlace(@Nonnull final AspectDao aspectDao) {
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
    boolean first = true;
    for (String entityName : entityNamesWith(run, BROWSE_PATHS_V2_ASPECT_NAME)) {
      if (!first) {
        run.renewLock();
      }
      first = false;
      StoredAspectScan.forEachPage(
          run,
          aspectDao,
          entityName,
          BROWSE_PATHS_V2_ASPECT_NAME,
          RetiredPaging.PAGE_SIZE,
          consumer);
    }
  }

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
          if (!(aspect.data().get(PATH) instanceof DataList path)) {
            return;
          }
          if (path.stream().anyMatch(entry -> nestsUrnOf(registry, entry, entityType))) {
            referrers.add(
                new Referrer(
                    candidate,
                    List.of(FIELD),
                    PATHS,
                    Removal.LEAVE,
                    RetiredUrnStrip.NESTED_REASON,
                    null));
          } else if (path.stream().anyMatch(entry -> isOfType(entry, entityType))) {
            referrers.add(new Referrer(candidate, List.of(FIELD), PATHS, Removal.EDIT, null, null));
          }
        });
    return referrers;
  }

  /** Removes each entry of the type from the path. */
  @Nonnull
  @Override
  public RetiredReferenceRemover.Edit edit(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Referrer referrer) {
    final String entityType = run.getTombstone().entityType();
    return stored -> {
      if (!(stored.data().get(PATH) instanceof DataList path)) {
        return false;
      }
      return path.removeIf(entry -> isOfType(entry, entityType));
    };
  }

  private static boolean isOfType(@Nullable final Object entry, @Nonnull final String entityType) {
    return entry instanceof DataMap map
        && (isUrnOfType(map.get(ENTRY_URN), entityType)
            || isUrnOfType(map.get(ENTRY_ID), entityType));
  }

  private static boolean nestsUrnOf(
      @Nonnull final EntityRegistry registry,
      @Nullable final Object entry,
      @Nonnull final String entityType) {
    return entry instanceof DataMap map
        && (map.get(ENTRY_URN) instanceof String urn
                && RetiredUrnStrip.nestsUrnOf(registry, urn, entityType)
            || map.get(ENTRY_ID) instanceof String id
                && RetiredUrnStrip.nestsUrnOf(registry, id, entityType));
  }

  private static boolean isUrnOfType(
      @Nullable final Object value, @Nonnull final String entityType) {
    return value instanceof String string && RetiredUrnStrip.isOfType(string, entityType);
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(CoveredField.field("browsePathsV2", "/path"));
  }
}
