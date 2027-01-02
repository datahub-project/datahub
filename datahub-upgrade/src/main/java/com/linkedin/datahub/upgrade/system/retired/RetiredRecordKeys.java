package com.linkedin.datahub.upgrade.system.retired;

import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Builds the keys of a tombstone's record. Every check, lookup and handler of the cleanup writes
 * its findings under these keys, so the record can be turned into metrics, log lines and an admin
 * report without knowing each writer ({@link RetiredRecordStore} reads them back):
 *
 * <ul>
 *   <li>{@code count.<store>.<outcome>}: a non-negative integer in decimal. {@code <store>} is one
 *       lowerCamel word fixed in code, never a urn, index or other open-ended value, because it
 *       becomes a metric tag. {@code <outcome>} is one of {@link Outcome}.
 *   <li>{@code <store>.<name>}: anything else about the store, such as {@code policies.skipReason}.
 *   <li>{@code <store>.level}: {@code STOP}, {@code SUPPORT}, {@code DELETE} or {@code WARN}, for a
 *       store that holds references.
 *   <li>{@code <store>.sample.<i>}, {@code <i>} from 0 to {@value #MAX_SAMPLES} - 1: a referrer
 *       urn; for a policy, the policy urn. {@code <store>.sample.<i>.field}: where in the referrer
 *       the reference sits, as {@code <aspect>.<field>} or a policy criterion, when known. Only
 *       {@code STOP} and {@code SUPPORT} stores keep samples, since those are what someone has to
 *       act on; a record holds at most {@value #MAX_RECORD_SAMPLES} samples across its stores.
 *   <li>{@code <store>.pending.<i>}, {@code <i>} from 0 to {@value #MAX_PENDING} - 1: a referrer
 *       the cleanup hasn't removed yet, as {@code <urn> <aspect>}. The next run reads them back,
 *       since a reference whose graph edge was deleted can't be found again.
 * </ul>
 */
public final class RetiredRecordKeys {

  /** Most referrers one store keeps in a record as samples. */
  public static final int MAX_SAMPLES = 20;

  /**
   * Most samples a record keeps across all its stores, so the record and its change event stay far
   * below aspect and Kafka message size limits however many stores find references. Stores past it
   * keep their counts, which are exact, without samples.
   */
  public static final int MAX_RECORD_SAMPLES = 500;

  /**
   * Most referrers a store keeps as pending. A run that would leave more stops before the type's
   * data is deleted, so the rest can still be found.
   */
  public static final int MAX_PENDING = 1000;

  /** Longest sample value kept, so one long urn or criterion can't bloat the record. */
  public static final int MAX_VALUE_LENGTH = 500;

  static final String COUNT_PREFIX = "count.";
  static final String SAMPLE = "sample";
  static final String FIELD = "field";
  static final String SKIP_REASON = "skipReason";
  static final String ERROR = "error";

  static final String LEVEL = "level";
  static final String FIX = "fix";

  /**
   * Stores the cleanup's handlers, and the graph edge lookup besides its own, write. A check or
   * lookup that used one of these names would mix its counts with theirs.
   */
  static final Set<String> DATA_STORES =
      Set.of(
          RetiredAspectRows.STORE,
          RetiredSearchRecordKeys.SEARCH_DOCUMENTS,
          RetiredSearchRecordKeys.GRAPH_EDGES,
          RetiredSearchRecordKeys.GRAPH_VIA,
          RetiredSearchRecordKeys.GRAPH_NODES,
          RetiredSearchRecordKeys.SYSTEM_METADATA,
          RetiredSearchRecordKeys.INDICES,
          GraphEdgeReferenceLookup.OUTGOING_STORE);

  /** Not a store: every {@code count.} key is read as a count. */
  private static final String COUNT_WORD = "count";

  static final String PENDING = "pending";

  private static final Pattern STORE = Pattern.compile("[a-z][A-Za-z0-9]*");
  private static final Pattern PENDING_KEY =
      Pattern.compile("([a-z][A-Za-z0-9]*)\\." + PENDING + "\\.(0|[1-9][0-9]*)");

  /** What a count counts. */
  public enum Outcome {
    /** References, or rows of the type's own data, that were found. */
    FOUND,
    /** What was deleted. */
    DELETED,
    /** What was left on purpose. */
    SKIPPED,
    /** What couldn't be read or deleted. */
    FAILED;

    @Nonnull
    String key() {
      return name().toLowerCase(Locale.ROOT);
    }

    /** The outcome whose {@link #key()} is {@code key}, or empty for any other text. */
    @Nonnull
    static Optional<Outcome> ofKey(@Nonnull final String key) {
      for (Outcome outcome : values()) {
        if (outcome.key().equals(key)) {
          return Optional.of(outcome);
        }
      }
      return Optional.empty();
    }
  }

  private RetiredRecordKeys() {}

  @Nonnull
  public static String count(@Nonnull final String store, @Nonnull final Outcome outcome) {
    return COUNT_PREFIX + requireStore(store) + "." + outcome.key();
  }

  /** {@code <store>.<name>}, for anything about the store that isn't a count. */
  @Nonnull
  public static String detail(@Nonnull final String store, @Nonnull final String name) {
    return requireStore(store) + "." + name;
  }

  @Nonnull
  public static String sample(@Nonnull final String store, final int index) {
    return detail(store, SAMPLE + "." + requireSampleIndex(index));
  }

  @Nonnull
  public static String sampleField(@Nonnull final String store, final int index) {
    return sample(store, index) + "." + FIELD;
  }

  /** {@code <store>.pending.<i>}, a referrer not yet removed. */
  @Nonnull
  public static String pending(@Nonnull final String store, final int index) {
    if (index < 0 || index >= MAX_PENDING) {
      throw new IllegalArgumentException(
          "A pending index is 0 to " + (MAX_PENDING - 1) + ", got " + index);
    }
    return detail(store, PENDING + "." + index);
  }

  /**
   * The store and index of a {@code <store>.pending.<i>} key, or null for any other key.
   *
   * @return the store, and the index as an integer
   */
  @Nullable
  static Map.Entry<String, Integer> parsePending(@Nonnull final String key) {
    final Matcher matcher = PENDING_KEY.matcher(key);
    if (!matcher.matches()) {
      return null;
    }
    try {
      final int index = Integer.parseInt(matcher.group(2));
      return index < MAX_PENDING ? Map.entry(matcher.group(1), index) : null;
    } catch (NumberFormatException e) {
      return null;
    }
  }

  /**
   * Whether {@code store} can name a store: one lowerCamel word of letters and digits, with no
   * dots, other than {@code count}.
   */
  public static boolean isStore(@Nonnull final String store) {
    return STORE.matcher(store).matches() && !COUNT_WORD.equals(store);
  }

  /**
   * Cuts {@code value} to {@value #MAX_VALUE_LENGTH} characters without splitting a surrogate pair.
   */
  @Nonnull
  static String cut(@Nonnull final String value) {
    if (value.length() <= MAX_VALUE_LENGTH) {
      return value;
    }
    int end = MAX_VALUE_LENGTH;
    if (Character.isHighSurrogate(value.charAt(end - 1))) {
      end--;
    }
    return value.substring(0, end) + "...";
  }

  @Nonnull
  private static String requireStore(@Nonnull final String store) {
    if (!isStore(store)) {
      throw new IllegalArgumentException(
          "A store is one lowerCamel word without dots, got '" + store + "'");
    }
    return store;
  }

  private static int requireSampleIndex(final int index) {
    if (index < 0 || index >= MAX_SAMPLES) {
      throw new IllegalArgumentException(
          "A sample index is 0 to " + (MAX_SAMPLES - 1) + ", got " + index);
    }
    return index;
  }
}
