package com.linkedin.metadata.search.elasticsearch.indexbuilder;

import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.models.registry.config.RetiredAspect;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import lombok.EqualsAndHashCode;
import lombok.ToString;

/**
 * The aspects whose Search V3 mapping ({@code _aspects.<aspect>}) a live index may keep after the
 * entity registry retired them, without that being a mapping change. Retiring an aspect, or an
 * entity type, takes its aspects out of the target mapping. The cleanup clears their fields from
 * the documents instead, and the shared index keeps the mapping until it is rebuilt for another
 * reason, so a tombstone must never force a reindex.
 *
 * <p>A retired entity type's tombstone doesn't name its aspects, and the registry no longer has
 * them. So an aspect counts as retired when no entity type registers it any more and a tombstone
 * accounts for it: the aspect is retired from some entity type, or some entity type is retired.
 * Names match without regard to case, as {@link RetiredNames} matches them.
 */
@EqualsAndHashCode
@ToString
public final class RetiredAspectMappings {

  /** No tombstones: every aspect the live index maps and the target doesn't is a change. */
  public static final RetiredAspectMappings NONE =
      new RetiredAspectMappings(Set.of(), Set.of(), false);

  /** Lower case. */
  private final Set<String> registeredAspects;

  /** Lower case. */
  private final Set<String> retiredAspects;

  private final boolean entityTypeRetired;

  private RetiredAspectMappings(
      @Nonnull final Set<String> registeredAspects,
      @Nonnull final Set<String> retiredAspects,
      final boolean entityTypeRetired) {
    this.registeredAspects = registeredAspects;
    this.retiredAspects = retiredAspects;
    this.entityTypeRetired = entityTypeRetired;
  }

  /** The registry's tombstones, or {@link #NONE} when it has none. */
  @Nonnull
  public static RetiredAspectMappings of(@Nonnull final EntityRegistry entityRegistry) {
    final RetiredNames retiredNames = entityRegistry.getRetiredNames();
    if (retiredNames.isEmpty()) {
      return NONE;
    }
    return new RetiredAspectMappings(
        entityRegistry.getAspectSpecs().keySet().stream()
            .map(RetiredNames::key)
            .collect(Collectors.toUnmodifiableSet()),
        retiredNames.getAspects().stream()
            .map(RetiredAspect::getName)
            .map(RetiredNames::key)
            .collect(Collectors.toUnmodifiableSet()),
        !retiredNames.getEntities().isEmpty());
  }

  /**
   * Whether the live index's mapping of {@code aspectName}, which the target mapping doesn't have,
   * may stay without counting as a mapping change.
   */
  public boolean mayKeep(@Nonnull final String aspectName) {
    final String key = RetiredNames.key(aspectName);
    return !registeredAspects.contains(key) && (entityTypeRetired || retiredAspects.contains(key));
  }

  public boolean isEmpty() {
    return !entityTypeRetired && retiredAspects.isEmpty();
  }
}
