package com.linkedin.datahub.upgrade.system.retired;

import com.datahub.util.RecordUtils;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * A place that decides on each candidate's stored aspect. {@link #resolve} reads the latest rows
 * with {@link StoredCandidates}: from primary storage, as stored. A candidate that isn't stored is
 * left out. One whose aspect can't be read is {@link Removal#LEAVE}, with the reason, rather than
 * fail the whole place.
 */
public abstract class StoredAspectPlace implements RetiredReferencePlace {

  protected final AspectDao aspectDao;
  private final Map<String, Map<String, String>> fieldsByAspect;

  /**
   * @param fieldsByAspect for each aspect, the paths that may hold the type's urns, in the order to
   *     edit them, to the field each is named as; what the default {@link #decide} and {@link
   *     #edit} work on. Empty for a place that overrides both.
   */
  protected StoredAspectPlace(
      @Nonnull final AspectDao aspectDao,
      @Nonnull final Map<String, Map<String, String>> fieldsByAspect) {
    this.aspectDao = Objects.requireNonNull(aspectDao, "aspectDao");
    this.fieldsByAspect = Objects.requireNonNull(fieldsByAspect, "fieldsByAspect");
  }

  /**
   * The referrers among {@code stored}: each candidate that still holds urns of the run's type,
   * with what to do with it. By default, an edit of the paths of {@code fieldsByAspect} that hold
   * them.
   *
   * @param stored each stored candidate's aspect, as stored
   */
  @Nonnull
  List<Referrer> decide(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final Map<AspectRef, RecordTemplate> stored) {
    return atPaths(run, stored, fieldsByAspect);
  }

  /** By default, removes the type's urns from the referrer's paths with {@link RetiredUrnStrip}. */
  @Nonnull
  @Override
  public RetiredReferenceRemover.Edit edit(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Referrer referrer) {
    return RetiredUrnStrip.edit(run.getTombstone().entityType(), referrer.paths());
  }

  @Nonnull
  @Override
  public List<Referrer> resolve(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final List<AspectRef> candidates) {
    final Map<AspectRef, RecordTemplate> stored = new LinkedHashMap<>();
    final List<Referrer> referrers =
        new ArrayList<>(
            StoredCandidates.resolve(
                run,
                aspectDao,
                candidates,
                candidate -> false,
                Set.of(),
                (candidate, spec, row, others) -> {
                  stored.put(
                      candidate,
                      RecordUtils.toRecordTemplate(
                          spec.getDataTemplateClass(), Objects.requireNonNull(row).getMetadata()));
                  return null;
                }));
    if (!stored.isEmpty()) {
      referrers.addAll(decide(run, stored));
    }
    return referrers;
  }

  /**
   * {@link #atPaths(EntityRegistry, AspectRef, RecordTemplate, String, Map)} for each stored
   * candidate, with the paths {@code fieldsByAspect} gives for its aspect.
   */
  @Nonnull
  static List<Referrer> atPaths(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final Map<AspectRef, RecordTemplate> stored,
      @Nonnull final Map<String, Map<String, String>> fieldsByAspect) {
    final String entityType = run.getTombstone().entityType();
    final EntityRegistry registry = run.getOpContext().getEntityRegistry();
    final List<Referrer> referrers = new ArrayList<>();
    stored.forEach(
        (candidate, aspect) -> {
          final Referrer referrer =
              atPaths(
                  registry,
                  candidate,
                  aspect,
                  entityType,
                  fieldsByAspect.getOrDefault(candidate.aspectName(), Map.of()));
          if (referrer != null) {
            referrers.add(referrer);
          }
        });
    return referrers;
  }

  /**
   * A referrer that edits the paths of {@code fieldsByPath} that hold urns of {@code entityType},
   * or null when none does. When a path holds a urn that nests one of the type, such as a schema
   * field of it, the referrer is {@link Removal#LEAVE} instead, with the paths that hold one: the
   * edit removes only urns of the type, and a write may keep such a urn but never add one.
   *
   * @param fieldsByPath path specs, in the order to edit them, to the field each is named as
   */
  @Nullable
  static Referrer atPaths(
      @Nonnull final EntityRegistry registry,
      @Nonnull final AspectRef candidate,
      @Nonnull final RecordTemplate stored,
      @Nonnull final String entityType,
      @Nonnull final Map<String, String> fieldsByPath) {
    final List<String> paths = new ArrayList<>();
    final List<String> fields = new ArrayList<>();
    final List<String> nestingPaths = new ArrayList<>();
    final List<String> nestingFields = new ArrayList<>();
    fieldsByPath.forEach(
        (path, field) -> {
          final List<String> components = RetiredUrnStrip.components(path);
          if (!RetiredUrnStrip.urnsOfType(stored, components, entityType).isEmpty()) {
            paths.add(path);
            fields.add(field);
          }
          if (!RetiredUrnStrip.urnsNesting(registry, stored, components, entityType).isEmpty()) {
            nestingPaths.add(path);
            nestingFields.add(field);
          }
        });
    if (!nestingPaths.isEmpty()) {
      return new Referrer(
          candidate,
          nestingFields,
          nestingPaths,
          Removal.LEAVE,
          RetiredUrnStrip.NESTED_REASON,
          null);
    }
    return paths.isEmpty()
        ? null
        : new Referrer(candidate, fields, paths, Removal.EDIT, null, null);
  }

  /** The entity types the registry gives {@code aspectName}, in name order. */
  @Nonnull
  static List<String> entityNamesWith(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final String aspectName) {
    return run.getOpContext().getEntityRegistry().getEntitySpecs().values().stream()
        .filter(spec -> Boolean.TRUE.equals(spec.hasAspect(aspectName)))
        .map(EntitySpec::getName)
        .sorted()
        .toList();
  }

  /** The {@code aspectName} aspect of each of {@code urns}. */
  @Nonnull
  static List<AspectRef> candidates(
      @Nonnull final List<Urn> urns, @Nonnull final String aspectName) {
    return urns.stream().map(urn -> new AspectRef(urn, aspectName)).toList();
  }
}
