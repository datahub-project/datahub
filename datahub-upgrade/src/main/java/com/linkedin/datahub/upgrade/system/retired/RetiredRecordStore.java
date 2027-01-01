package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.system.retired.RetiredRecordKeys.Outcome;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * What one tombstone's record says about one store, read back from the keys {@link
 * RetiredRecordKeys} builds. The step reads every record this way to turn it into metrics and log
 * lines, so no check, lookup or handler reports those itself.
 *
 * @param store the store's name
 * @param counts the store's counts, by outcome
 * @param level {@code <store>.level}, or null
 * @param fix {@code <store>.fix}, the UI page where an admin deletes what a Stop store found, or
 *     null
 * @param skipReason {@code <store>.skipReason}, or null
 * @param error {@code <store>.error}, or null
 * @param samples the referrers, in index order
 */
record RetiredRecordStore(
    @Nonnull String store,
    @Nonnull Map<Outcome, Long> counts,
    @Nullable String level,
    @Nullable String fix,
    @Nullable String skipReason,
    @Nullable String error,
    @Nonnull List<RetiredReferenceFindings.Sample> samples) {

  private static final Logger log = LoggerFactory.getLogger(RetiredRecordStore.class);

  private static final Pattern DECIMAL = Pattern.compile("[0-9]+");

  RetiredRecordStore {
    Objects.requireNonNull(store, "store");
    counts = Collections.unmodifiableMap(counts.isEmpty() ? Map.of() : new EnumMap<>(counts));
    samples = List.copyOf(samples);
  }

  /**
   * Reads the stores of a tombstone's record, in the order their first key appears. The step's own
   * keys, and details other than the level, fix, skip reason, error and samples, are left out.
   *
   * <p>A {@code count.} key that doesn't follow {@code count.<store>.<outcome>}, or whose value
   * isn't a non-negative decimal integer, is left out with a warning: a bad key costs its own
   * number, never the step.
   *
   * @param tombstone the tombstone's key, for the warnings
   */
  @Nonnull
  static List<RetiredRecordStore> readAll(
      @Nonnull final Map<String, String> record, @Nonnull final String tombstone) {
    final Map<String, Builder> stores = new LinkedHashMap<>();
    for (Map.Entry<String, String> entry : record.entrySet()) {
      final String key = entry.getKey();
      final String value = entry.getValue();
      if (key.startsWith(RetiredRecordKeys.COUNT_PREFIX)) {
        readCount(stores, key, value, tombstone);
        continue;
      }
      final int dot = key.indexOf('.');
      if (dot < 0) {
        continue;
      }
      final String store = key.substring(0, dot);
      if (!RetiredRecordKeys.isStore(store)) {
        continue;
      }
      final String name = key.substring(dot + 1);
      switch (name) {
        case RetiredRecordKeys.LEVEL -> builder(stores, store).level = value;
        case RetiredRecordKeys.FIX -> builder(stores, store).fix = value;
        case RetiredRecordKeys.SKIP_REASON -> builder(stores, store).skipReason = value;
        case RetiredRecordKeys.ERROR -> builder(stores, store).error = value;
        default -> readSample(stores, store, name, value);
      }
    }
    return stores.values().stream().map(Builder::build).toList();
  }

  private static void readCount(
      @Nonnull final Map<String, Builder> stores,
      @Nonnull final String key,
      @Nonnull final String value,
      @Nonnull final String tombstone) {
    final String[] parts = key.substring(RetiredRecordKeys.COUNT_PREFIX.length()).split("\\.", -1);
    if (parts.length != 2 || !RetiredRecordKeys.isStore(parts[0])) {
      ignore(key, tombstone, "not count.<store>.<outcome>");
      return;
    }
    final Optional<Outcome> outcome = Outcome.ofKey(parts[1]);
    if (outcome.isEmpty()) {
      ignore(key, tombstone, "the outcome isn't found, deleted, skipped or failed");
      return;
    }
    final Optional<Long> count = parseCount(value);
    if (count.isEmpty()) {
      ignore(
          key,
          tombstone,
          "the value '" + RetiredRecordKeys.cut(value) + "' isn't a non-negative integer");
      return;
    }
    builder(stores, parts[0]).counts.put(outcome.get(), count.get());
  }

  /** {@code sample.<i>} or {@code sample.<i>.field}; other details of a store are left out. */
  private static void readSample(
      @Nonnull final Map<String, Builder> stores,
      @Nonnull final String store,
      @Nonnull final String name,
      @Nonnull final String value) {
    final String[] parts = name.split("\\.", -1);
    if (parts.length < 2
        || parts.length > 3
        || !RetiredRecordKeys.SAMPLE.equals(parts[0])
        || (parts.length == 3 && !RetiredRecordKeys.FIELD.equals(parts[2]))) {
      return;
    }
    final Optional<Long> index = parseCount(parts[1]);
    if (index.isEmpty() || index.get() >= RetiredRecordKeys.MAX_SAMPLES) {
      return;
    }
    final Builder builder = builder(stores, store);
    final int i = index.get().intValue();
    if (parts.length == 2) {
      builder.sampleUrns.put(i, value);
    } else {
      builder.sampleFields.put(i, value);
    }
  }

  @Nonnull
  private static Optional<Long> parseCount(@Nonnull final String value) {
    if (!DECIMAL.matcher(value).matches()) {
      return Optional.empty();
    }
    try {
      return Optional.of(Long.parseLong(value));
    } catch (NumberFormatException e) {
      // Only digits, so the number is too large for a long.
      return Optional.empty();
    }
  }

  /**
   * Whether {@code stores} show a run that found nothing to delete and left nothing behind: every
   * found, deleted and failed count is zero. What was left on purpose doesn't count, and neither
   * does what a {@code SUPPORT} store found: those references stay until support removes them, so
   * counting them would keep the tombstone from ever settling.
   */
  static boolean foundNothing(@Nonnull final List<RetiredRecordStore> stores) {
    return stores.stream()
        .flatMap(
            store ->
                store.counts().entrySet().stream()
                    .filter(count -> !(isSupport(store) && count.getKey() == Outcome.FOUND)))
        .allMatch(count -> count.getKey() == Outcome.SKIPPED || count.getValue() == 0);
  }

  /**
   * How many references in {@code stores} block the delete: everything found by a store at level
   * {@code STOP}, which an admin deletes in the UI. A {@code SUPPORT} store's references are left
   * in place and only reported, what a {@code DELETE} store finds is deleted with the type, and a
   * place removes what a {@code WARN} store finds.
   */
  static long blockers(@Nonnull final List<RetiredRecordStore> stores) {
    return found(stores, RetiredReferenceLookup.Level.STOP);
  }

  /** How many references the stores at {@code level} found. */
  static long found(
      @Nonnull final List<RetiredRecordStore> stores,
      @Nonnull final RetiredReferenceLookup.Level level) {
    return stores.stream()
        .filter(store -> level.name().equals(store.level()))
        .mapToLong(store -> store.counts().getOrDefault(Outcome.FOUND, 0L))
        .sum();
  }

  private static boolean isSupport(@Nonnull final RetiredRecordStore store) {
    return RetiredReferenceLookup.Level.SUPPORT.name().equals(store.level());
  }

  private static void ignore(
      @Nonnull final String key, @Nonnull final String tombstone, @Nonnull final String why) {
    log.warn(
        "{}: ignoring record key {} of tombstone {} in metrics and log lines: {}",
        DeleteRetiredEntitiesStep.STEP_ID,
        RetiredRecordKeys.cut(key),
        tombstone,
        why);
  }

  @Nonnull
  private static Builder builder(
      @Nonnull final Map<String, Builder> stores, @Nonnull final String store) {
    return stores.computeIfAbsent(store, Builder::new);
  }

  private static final class Builder {
    private final String store;
    private final Map<Outcome, Long> counts = new EnumMap<>(Outcome.class);
    private final SortedMap<Integer, String> sampleUrns = new TreeMap<>();
    private final Map<Integer, String> sampleFields = new HashMap<>();
    @Nullable private String level;
    @Nullable private String fix;
    @Nullable private String skipReason;
    @Nullable private String error;

    private Builder(@Nonnull final String store) {
      this.store = store;
    }

    /** A field without its urn is left out: a sample is its urn. */
    @Nonnull
    private RetiredRecordStore build() {
      final List<RetiredReferenceFindings.Sample> samples = new ArrayList<>();
      sampleUrns.forEach(
          (i, urn) -> samples.add(new RetiredReferenceFindings.Sample(urn, sampleFields.get(i))));
      return new RetiredRecordStore(store, counts, level, fix, skipReason, error, samples);
    }
  }
}
