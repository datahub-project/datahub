package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Referrer;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityAspectIdentifier;
import com.linkedin.metadata.models.AspectSpec;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Reads the candidates of a place, for its {@link RetiredReferencePlace#resolve}: each distinct
 * candidate's latest row, from primary storage and as stored. A normal read removes urns of entity
 * types the registry doesn't know, a retired one included, so it would hide the references the
 * place looks for, and a replica may not have the latest write yet.
 *
 * <p>A candidate that isn't stored is left out. One whose aspect this version's registry doesn't
 * have is {@link RetiredReferencePlace.Removal#LEAVE}, as is one the place can't read, with the
 * reason, rather than fail the whole place.
 */
final class StoredCandidates {

  /** What a place does with one candidate it read. */
  @FunctionalInterface
  interface Decider {
    /**
     * @param row the candidate's latest stored row; null only for one read from its urn
     * @param others the stored rows of the other aspects read with it, by aspect name
     * @return what to do with it, or null when it holds no urn of the type
     * @throws RuntimeException if it can't be read; the candidate is then left
     */
    @Nullable
    Referrer decide(
        @Nonnull AspectRef candidate,
        @Nonnull AspectSpec spec,
        @Nullable EntityAspect row,
        @Nonnull Map<String, EntityAspect> others);
  }

  private StoredCandidates() {}

  /**
   * Reads each distinct candidate and has {@code decider} decide it, in the candidates' order.
   *
   * @param fromUrn the candidates whose aspect isn't read but spelled by the urn, such as a key
   *     aspect; decided with no row
   * @param alsoRead other aspects of each candidate's entity to read with it
   */
  @Nonnull
  static List<Referrer> resolve(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final AspectDao aspectDao,
      @Nonnull final List<AspectRef> candidates,
      @Nonnull final Predicate<AspectRef> fromUrn,
      @Nonnull final Set<String> alsoRead,
      @Nonnull final Decider decider) {
    final Set<AspectRef> distinct = new LinkedHashSet<>(candidates);
    final Set<EntityAspectIdentifier> keys = new HashSet<>();
    for (AspectRef candidate : distinct) {
      if (!fromUrn.test(candidate)) {
        keys.add(candidate.identifier());
      }
      alsoRead.forEach(other -> keys.add(new AspectRef(candidate.urn(), other).identifier()));
    }
    final Map<EntityAspectIdentifier, EntityAspect> rows =
        keys.isEmpty()
            ? Map.of()
            : aspectDao.batchGet(
                run.getOpContext().withReadPreference(ReadPreference.PRIMARY), keys, false);
    final List<Referrer> referrers = new ArrayList<>();
    for (AspectRef candidate : distinct) {
      final boolean spelled = fromUrn.test(candidate);
      final EntityAspect row = spelled ? null : rows.get(candidate.identifier());
      if (!spelled && (row == null || row.getMetadata() == null)) {
        continue;
      }
      final Optional<AspectSpec> spec =
          run.getOpContext()
              .getEntityRegistry()
              .findAspectSpec(candidate.urn().getEntityType(), candidate.aspectName());
      if (spec.isEmpty()) {
        referrers.add(Referrer.notInRegistry(candidate));
        continue;
      }
      final Map<String, EntityAspect> others = new HashMap<>();
      for (String other : alsoRead) {
        final EntityAspect otherRow = rows.get(new AspectRef(candidate.urn(), other).identifier());
        if (otherRow != null) {
          others.put(other, otherRow);
        }
      }
      final Referrer referrer;
      try {
        referrer = decider.decide(candidate, spec.get(), row, others);
      } catch (RuntimeException e) {
        referrers.add(Referrer.unreadable(candidate, "the aspect", e));
        continue;
      }
      if (referrer != null) {
        referrers.add(referrer);
      }
    }
    return referrers;
  }
}
