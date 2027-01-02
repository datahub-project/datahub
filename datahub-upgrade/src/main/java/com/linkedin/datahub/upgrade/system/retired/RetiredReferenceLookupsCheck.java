package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceLookup.Level;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Runs {@link RetiredReferenceLookup}s for a tombstone and stops it while a {@link Level#STOP}
 * reference to the retired entity type, or to a search field of the retired aspect, is left: one an
 * admin deletes in the UI. It runs before any handler writes. The cleanup removes the records at
 * {@link Level#DELETE}, which a handler deletes with the type's data, and the references of a
 * {@link Level#WARN} lookup that a {@link RetiredReferencePlace} removes, when a {@link
 * RetiredReferenceRemover} exists (see {@link RemoveRetiredReferencesHandler}). A Stop reference
 * stops the tombstone, which deletes nothing, and the next run looks again. Any other reference the
 * cleanup can't remove is left in place and reported at {@link Level#SUPPORT}; it doesn't stop the
 * tombstone.
 *
 * <p>Every lookup runs, even after one has found references or failed, so the record shows all of
 * them at once, and {@link CatalogFieldReferenceLookup} runs after all the others, whatever their
 * order. Each lookup's findings go into the record under its id (see {@link
 * RetiredReferenceLookup}). A Warn lookup that found references no place removes is recorded at
 * level {@link Level#SUPPORT}, with samples: nothing in the UI removes them. The referrers a Delete
 * or Warn lookup keeps (see {@link RetiredReferenceFindings#kept()}), such as records that also
 * name an entity of another type, go under {@code <id>}{@value #KEPT_STORE_SUFFIX}, at level {@link
 * Level#SUPPORT}. Then, in a run that deletes:
 *
 * <ol>
 *   <li>if any Stop lookup found a reference, the tombstone is skipped. Support references, the
 *       references of a Warn lookup no place removes, the referrers a Delete or Warn lookup keeps,
 *       the records a Delete lookup would delete, and the references a place removes don't count;
 *   <li>otherwise, if any lookup threw or couldn't read a record, the check throws, which fails the
 *       tombstone: a record it couldn't read may hold a reference;
 *   <li>otherwise, if any lookup couldn't look at all, the tombstone is skipped;
 *   <li>otherwise it passes.
 * </ol>
 *
 * <p>In report-only mode it records the same findings and never skips, so the run also reports what
 * the handlers would delete. It still throws when a lookup couldn't read.
 *
 * <p>For an aspect tombstone it runs only the lookups that {@link
 * RetiredReferenceLookup#looksUpAspects() look up aspects}, the stored search filters, and the
 * outcome is decided the same way. Each other lookup records why it didn't run under {@code
 * <id>.skipReason}.
 */
@Slf4j
public class RetiredReferenceLookupsCheck implements RetiredTombstoneCheck {

  /** Appended to a Delete or Warn lookup's id to name the store of the referrers it keeps. */
  static final String KEPT_STORE_SUFFIX = "Kept";

  static final String ASPECT_TOMBSTONE_REASON =
      "not looked up for an aspect tombstone, since this place can't name a search field";

  private final String id;
  private final List<RetiredReferenceLookup> lookups;
  private final Set<String> removedLookups;

  /**
   * @param id the check's id, recorded as the reason's prefix when it skips a tombstone
   * @param lookups run in this order, but for the catalog field lookups, which run last; ids must
   *     be distinct stores (see {@link RetiredReferenceLookup#id()}), and so must each Delete and
   *     Warn lookup's kept store
   * @param removedLookups the ids of the Warn lookups whose references a place removes: a {@link
   *     RetiredReferencePlace} with that id is registered and a {@link RetiredReferenceRemover}
   *     exists. Their findings don't stop the tombstone. Empty when no writer exists.
   * @throws IllegalArgumentException if a lookup id isn't a store name, is used twice, or is one of
   *     the data deletes' stores, or a removed lookup isn't one of this check's Warn lookups
   */
  public RetiredReferenceLookupsCheck(
      @Nonnull final String id,
      @Nonnull final List<RetiredReferenceLookup> lookups,
      @Nonnull final Set<String> removedLookups) {
    this.id = Objects.requireNonNull(id, "id");
    this.lookups =
        Stream.concat(
                lookups.stream().filter(lookup -> !(lookup instanceof CatalogFieldReferenceLookup)),
                lookups.stream().filter(CatalogFieldReferenceLookup.class::isInstance))
            .toList();
    this.removedLookups = Set.copyOf(removedLookups);
    for (String removed : this.removedLookups) {
      if (this.lookups.stream()
          .noneMatch(lookup -> lookup.level() == Level.WARN && lookup.id().equals(removed))) {
        throw new IllegalArgumentException(
            "'"
                + removed
                + "' names no Warn lookup of check '"
                + id
                + "', so nothing counts what"
                + " its place removes");
      }
    }
    final Set<String> stores = new HashSet<>();
    for (RetiredReferenceLookup lookup : this.lookups) {
      final String lookupId = lookup.id();
      if (!RetiredRecordKeys.isStore(lookupId)) {
        throw new IllegalArgumentException(
            "Lookup id '" + lookupId + "' must be one lowerCamel word without dots");
      }
      final List<String> lookupStores =
          keeps(lookup) ? List.of(lookupId, keptStore(lookupId)) : List.of(lookupId);
      for (String store : lookupStores) {
        if (RetiredRecordKeys.DATA_STORES.contains(store)) {
          throw new IllegalArgumentException(
              "Lookup store '" + store + "' is a store of the data deletes; choose another id");
        }
        if (!stores.add(store)) {
          throw new IllegalArgumentException("Two lookups use the store '" + store + "'");
        }
      }
    }
  }

  /** Where a Delete or Warn lookup's kept referrers go in the record. */
  @Nonnull
  static String keptStore(@Nonnull final String lookupId) {
    return lookupId + KEPT_STORE_SUFFIX;
  }

  @Nonnull
  @Override
  public String id() {
    return id;
  }

  /**
   * Runs every lookup and records what it found. See the class description for the outcome.
   *
   * @throws IllegalStateException if a lookup threw or couldn't read a record, and no lookup found
   *     a reference in a run that deletes
   */
  @Nonnull
  @Override
  public Optional<String> skipReason(@Nonnull final RetiredTombstoneRun run) {
    final boolean aspect = run.getTombstone().isAspect();
    final List<String> found = new ArrayList<>();
    final List<String> unreadable = new ArrayList<>();
    final List<String> notLooked = new ArrayList<>();
    final List<StoreSamples> samples = new ArrayList<>();
    boolean first = true;
    for (RetiredReferenceLookup lookup : lookups) {
      if (aspect && !lookup.looksUpAspects()) {
        run.report(
            RetiredRecordKeys.detail(lookup.id(), RetiredRecordKeys.SKIP_REASON),
            ASPECT_TOMBSTONE_REASON);
        continue;
      }
      if (!first) {
        run.renewLock();
      }
      first = false;
      final RetiredReferenceFindings findings;
      try {
        findings = lookup.find(run);
      } catch (RetiredEntitiesLockLostException e) {
        throw e;
      } catch (RuntimeException e) {
        log.warn(
            "{}: lookup {} failed for tombstone {}", id, lookup.id(), run.getTombstone().key(), e);
        run.report(
            RetiredRecordKeys.detail(lookup.id(), RetiredRecordKeys.ERROR),
            DeleteRetiredEntitiesStep.describe(e));
        unreadable.add(lookup.id() + " (" + e.getClass().getSimpleName() + ")");
        continue;
      }
      final boolean left =
          findings.skipReason() == null
              && findings.found() > 0
              && lookup.level() != Level.DELETE
              && !removes(lookup);
      final Level level = left ? leftLevel(lookup) : lookup.level();
      record(run, lookup.id(), level, findings, samples);
      if (findings.skipReason() == null
          && lookup.level() == Level.STOP
          && lookup instanceof AdminDeletesInUi ui) {
        run.report(RetiredRecordKeys.detail(lookup.id(), RetiredRecordKeys.FIX), ui.fix().page());
      }
      if (findings.skipReason() != null) {
        notLooked.add(lookup.id() + " (" + findings.skipReason() + ")");
        continue;
      }
      if (left && level == Level.STOP) {
        found.add(lookup.id() + "=" + findings.found());
      }
      final RetiredReferenceFindings kept = findings.kept();
      if (keeps(lookup) && kept != null) {
        final String keptStore = keptStore(lookup.id());
        record(run, keptStore, Level.SUPPORT, kept, samples);
      }
      if (findings.failed() > 0) {
        unreadable.add(lookup.id() + " (" + findings.failed() + " unreadable)");
      }
    }
    recordSamples(run, samples);
    if (!run.isReportOnly() && !found.isEmpty()) {
      return Optional.of("references found: " + String.join(", ", found));
    }
    if (!unreadable.isEmpty()) {
      throw new IllegalStateException(
          "Couldn't read every place a reference can sit: " + String.join(", ", unreadable));
    }
    if (!notLooked.isEmpty()) {
      final String reason = "couldn't look for references: " + String.join(", ", notLooked);
      if (!run.isReportOnly()) {
        return Optional.of(reason);
      }
      // A report-only run goes on to count the rest, but records that a deleting run skips here.
      run.recordOutcome(DeleteRetiredEntitiesStep.REASON_KEY, id() + ": " + reason);
    }
    return Optional.empty();
  }

  /** Whether {@code lookup} may keep referrers, which go in a store of their own. */
  private static boolean keeps(@Nonnull final RetiredReferenceLookup lookup) {
    return lookup.level() == Level.DELETE || lookup.level() == Level.WARN;
  }

  /**
   * The level a lookup whose references the cleanup leaves is recorded at: Stop for a Stop lookup,
   * whose references stop the tombstone, and {@link Level#SUPPORT} for the others, which are only
   * reported.
   */
  @Nonnull
  private static Level leftLevel(@Nonnull final RetiredReferenceLookup lookup) {
    return lookup.level() == Level.STOP ? Level.STOP : Level.SUPPORT;
  }

  /**
   * Whether a place removes the references {@code lookup} finds, so they don't stop the tombstone.
   */
  private boolean removes(@Nonnull final RetiredReferenceLookup lookup) {
    return lookup.level() == Level.WARN && removedLookups.contains(lookup.id());
  }

  private static void record(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final String store,
      @Nonnull final Level level,
      @Nonnull final RetiredReferenceFindings findings,
      @Nonnull final List<StoreSamples> samples) {
    if (findings.skipReason() != null) {
      run.report(
          RetiredRecordKeys.detail(store, RetiredRecordKeys.SKIP_REASON),
          RetiredRecordKeys.cut(findings.skipReason()));
      return;
    }
    run.report(RetiredRecordKeys.count(store, Outcome.FOUND), String.valueOf(findings.found()));
    run.report(RetiredRecordKeys.count(store, Outcome.SKIPPED), String.valueOf(findings.skipped()));
    run.report(RetiredRecordKeys.count(store, Outcome.FAILED), String.valueOf(findings.failed()));
    run.report(RetiredRecordKeys.detail(store, RetiredRecordKeys.LEVEL), level.name());
    if ((level == Level.STOP || level == Level.SUPPORT) && !findings.samples().isEmpty()) {
      samples.add(new StoreSamples(store, findings.samples()));
    }
  }

  /**
   * Writes the Stop and Support stores' samples, in lookup order, until the record holds {@value
   * RetiredRecordKeys#MAX_RECORD_SAMPLES}. Stores past that keep only their counts. Delete and Warn
   * stores keep only counts: the cleanup handles those references itself, so nobody has anything to
   * act on.
   */
  private static void recordSamples(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final List<StoreSamples> samples) {
    int left = RetiredRecordKeys.MAX_RECORD_SAMPLES;
    for (StoreSamples store : samples) {
      final int written = Math.min(left, store.samples().size());
      for (int i = 0; i < written; i++) {
        final RetiredReferenceFindings.Sample sample = store.samples().get(i);
        run.report(RetiredRecordKeys.sample(store.store(), i), RetiredRecordKeys.cut(sample.urn()));
        if (sample.field() != null) {
          run.report(
              RetiredRecordKeys.sampleField(store.store(), i),
              RetiredRecordKeys.cut(sample.field()));
        }
      }
      left -= written;
      if (left == 0) {
        return;
      }
    }
  }

  private record StoreSamples(
      @Nonnull String store, @Nonnull List<RetiredReferenceFindings.Sample> samples) {}
}
