package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceLookup.Level;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Runs {@link RetiredReferenceLookup}s for an entity-type tombstone and stops it while anything
 * still references the type, before any handler writes. The cleanup removes no references yet,
 * except the records at {@link Level#DELETE}, which a handler deletes with the type's data: so a
 * Stop or Warn reference found stops the tombstone, which deletes nothing, and the next run looks
 * again. A {@link Level#SUPPORT} reference is only reported.
 *
 * <p>Every lookup runs, even after one has found references or failed, so the record shows all of
 * them at once. Each lookup's findings go into the record under its id (see {@link
 * RetiredReferenceLookup}). The records a Delete-level lookup keeps because they also name an
 * entity of another type (see {@link RetiredReferenceFindings#kept()}) go under {@code <id>}{@value
 * #KEPT_STORE_SUFFIX}, at level {@link Level#STOP}. Then, in a run that deletes:
 *
 * <ol>
 *   <li>if any lookup found a reference, the tombstone is skipped. That is every reference of a
 *       Stop or Warn lookup, and every record a Delete lookup keeps; the references of a Support
 *       lookup, and the records a Delete lookup would delete, don't count;
 *   <li>otherwise, if any lookup threw or couldn't read a record, the check throws, which fails the
 *       tombstone: a record it couldn't read may hold a reference;
 *   <li>otherwise, if any lookup couldn't look at all, the tombstone is skipped;
 *   <li>otherwise it passes.
 * </ol>
 *
 * <p>In report-only mode it records the same findings and never skips, so the run also reports what
 * the handlers would delete. It still throws when a lookup couldn't read.
 *
 * <p>An aspect tombstone passes without a lookup, and each lookup records why under {@code
 * <id>.skipReason}: references point at entities, not aspects.
 */
@Slf4j
public class RetiredReferenceLookupsCheck implements RetiredTombstoneCheck {

  /**
   * Appended to a Delete-level lookup's id to name the store of the records it keeps because they
   * also name an entity of another type.
   */
  static final String KEPT_STORE_SUFFIX = "Kept";

  static final String ASPECT_TOMBSTONE_REASON =
      "not looked up for an aspect tombstone, since references point at entities";

  private final String id;
  private final List<RetiredReferenceLookup> lookups;

  /**
   * @param id the check's id, recorded as the reason's prefix when it skips a tombstone
   * @param lookups run in this order; ids must be distinct stores (see {@link
   *     RetiredReferenceLookup#id()}), and so must each Delete-level lookup's kept store
   * @throws IllegalArgumentException if a lookup id isn't a store name, is used twice, or is one of
   *     the data deletes' stores
   */
  public RetiredReferenceLookupsCheck(
      @Nonnull final String id, @Nonnull final List<RetiredReferenceLookup> lookups) {
    this.id = Objects.requireNonNull(id, "id");
    this.lookups = List.copyOf(lookups);
    final Set<String> stores = new HashSet<>();
    for (RetiredReferenceLookup lookup : this.lookups) {
      final String lookupId = lookup.id();
      if (!RetiredRecordKeys.isStore(lookupId)) {
        throw new IllegalArgumentException(
            "Lookup id '" + lookupId + "' must be one lowerCamel word without dots");
      }
      final List<String> lookupStores =
          lookup.level() == Level.DELETE
              ? List.of(lookupId, keptStore(lookupId))
              : List.of(lookupId);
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

  /** Where a Delete-level lookup's kept records go in the record. */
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
    if (run.getTombstone().isAspect()) {
      for (RetiredReferenceLookup lookup : lookups) {
        run.report(
            RetiredRecordKeys.detail(lookup.id(), RetiredRecordKeys.SKIP_REASON),
            ASPECT_TOMBSTONE_REASON);
      }
      return Optional.empty();
    }
    final List<String> found = new ArrayList<>();
    final List<String> unreadable = new ArrayList<>();
    final List<String> notLooked = new ArrayList<>();
    final List<StoreSamples> samples = new ArrayList<>();
    boolean first = true;
    for (RetiredReferenceLookup lookup : lookups) {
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
      record(run, lookup.id(), lookup.level(), findings, samples);
      if (findings.skipReason() == null
          && lookup.level() == Level.STOP
          && lookup instanceof AdminDeletesInUi ui) {
        run.report(RetiredRecordKeys.detail(lookup.id(), RetiredRecordKeys.FIX), ui.fix().page());
      }
      if (findings.skipReason() != null) {
        notLooked.add(lookup.id() + " (" + findings.skipReason() + ")");
        continue;
      }
      if (findings.found() > 0
          && lookup.level() != Level.DELETE
          && lookup.level() != Level.SUPPORT) {
        found.add(lookup.id() + "=" + findings.found());
      }
      final RetiredReferenceFindings kept = findings.kept();
      if (lookup.level() == Level.DELETE && kept != null) {
        final String keptStore = keptStore(lookup.id());
        record(run, keptStore, Level.STOP, kept, samples);
        if (kept.found() > 0) {
          found.add(keptStore + "=" + kept.found());
        }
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
    if (!run.isReportOnly() && !notLooked.isEmpty()) {
      return Optional.of("couldn't look for references: " + String.join(", ", notLooked));
    }
    return Optional.empty();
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
