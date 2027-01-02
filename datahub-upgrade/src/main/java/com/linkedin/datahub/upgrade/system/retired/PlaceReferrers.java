package com.linkedin.datahub.upgrade.system.retired;

import com.google.common.collect.Lists;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Referrer;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Removal;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import javax.annotation.Nonnull;

/**
 * Counts, for a place's Warn lookup, the referrers the place reads as stored ({@link
 * RetiredReferencePlace#resolve}), each one once:
 *
 * <ul>
 *   <li>one the cleanup removes is found, as a Warn reference;
 *   <li>one the place leaves, and a pending entry that isn't {@code <urn> <aspect>}, is kept: it is
 *       reported as a Support reference and doesn't stop the tombstone. Up to {@value
 *       RetiredRecordKeys#MAX_SAMPLES} reasons go into the record under {@code
 *       <id>Kept.reason.<i>};
 *   <li>one that no longer holds the type's urns, or isn't stored, is neither.
 * </ul>
 *
 * <p>A sample's field is the referrer's fields, joined. The referrers the last run that deleted
 * couldn't remove ({@link RetiredTombstoneRun#previousPending}) are read first: once the type's
 * data is deleted, their graph edges may be gone, so the record is the only place they can be
 * found.
 */
final class PlaceReferrers {

  static final String REASON = "reason";

  private final RetiredTombstoneRun run;
  private final RetiredReferencePlace place;
  private final String keptStore;
  private final RetiredReferenceFindings.Collector found = RetiredReferenceFindings.collector();
  private final RetiredReferenceFindings.Collector kept = RetiredReferenceFindings.collector();
  private final Set<AspectRef> seen = new HashSet<>();
  private int reasons;

  PlaceReferrers(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final RetiredReferencePlace place) {
    this.run = run;
    this.place = place;
    this.keptStore = RetiredReferenceLookupsCheck.keptStore(place.id());
  }

  /**
   * Adds the pending referrers of the place. Renews the lock before each page.
   *
   * @throws RuntimeException if the place can't read them
   */
  void addPending() {
    final List<AspectRef> referrers = new ArrayList<>();
    for (String entry : run.previousPending(place.id())) {
      final AspectRef referrer = AspectRef.parse(entry);
      if (referrer == null) {
        kept.found(entry, null);
        reason(entry + ": not <urn> <aspect>");
      } else if (seen.add(referrer)) {
        referrers.add(referrer);
      }
    }
    for (List<AspectRef> page : Lists.partition(referrers, RetiredPaging.PAGE_SIZE)) {
      run.renewLock();
      add(place.resolve(run, page));
    }
  }

  /**
   * Adds the referrers among {@code candidates} not added before.
   *
   * @throws RuntimeException if the place can't read them
   */
  void addCandidates(@Nonnull final List<AspectRef> candidates) {
    final List<AspectRef> unseen = candidates.stream().filter(seen::add).toList();
    if (!unseen.isEmpty()) {
      add(place.resolve(run, unseen));
    }
  }

  /** The referrers the cleanup removes. */
  @Nonnull
  RetiredReferenceFindings found() {
    return found.build();
  }

  /** The referrers the cleanup keeps. */
  @Nonnull
  RetiredReferenceFindings kept() {
    return kept.build();
  }

  private void add(@Nonnull final List<Referrer> referrers) {
    for (Referrer referrer : referrers) {
      final String urn = referrer.aspect().urn().toString();
      final String field =
          referrer.fields().isEmpty() ? null : String.join(", ", referrer.fields());
      if (referrer.removal() == Removal.LEAVE) {
        kept.found(urn, field);
        reason(referrer.aspect() + ": " + referrer.reason());
      } else {
        found.found(urn, field);
      }
    }
  }

  /** Writes one reason a referrer is kept to the record, up to the cap. */
  private void reason(@Nonnull final String reason) {
    if (reasons < RetiredRecordKeys.MAX_SAMPLES) {
      run.report(
          RetiredRecordKeys.detail(keptStore, REASON + "." + reasons),
          RetiredRecordKeys.cut(reason));
      reasons++;
    }
  }
}
