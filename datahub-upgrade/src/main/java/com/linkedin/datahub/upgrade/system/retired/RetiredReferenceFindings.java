package com.linkedin.datahub.upgrade.system.retired;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * What one {@link RetiredReferenceLookup} found for a tombstone.
 *
 * @param found how many references to the type the lookup found
 * @param skipped how many records it left out on purpose
 * @param failed how many records it couldn't read; a record it couldn't read may hold a reference
 * @param samples up to {@link RetiredRecordKeys#MAX_SAMPLES} of the referrers; longer lists are cut
 * @param skipReason why the lookup didn't look at all, such as an unsupported backend; the counts
 *     are then zero and mean nothing
 * @param kept the referrers the lookup found but the cleanup keeps; they stop the tombstone as a
 *     {@link RetiredReferenceLookup.Level#STOP} reference would. For a {@link
 *     RetiredReferenceLookup.Level#DELETE} lookup, the records that also name an entity of another
 *     type; for a {@link RetiredReferenceLookup.Level#WARN} lookup, the referrers its place leaves
 *     (see {@link PlaceReferrers}). Null when the lookup keeps none by design, and always for a
 *     Stop lookup.
 */
public record RetiredReferenceFindings(
    long found,
    long skipped,
    long failed,
    @Nonnull List<Sample> samples,
    @Nullable String skipReason,
    @Nullable RetiredReferenceFindings kept) {

  /**
   * One referrer.
   *
   * @param urn the referrer, such as the policy or the entity whose aspect holds the reference
   * @param field where in the referrer the reference sits: {@code <aspect>.<field>}, or a policy
   *     criterion; null when not known
   */
  public record Sample(@Nonnull String urn, @Nullable String field) {
    public Sample {
      Objects.requireNonNull(urn, "urn");
    }
  }

  public RetiredReferenceFindings {
    if (found < 0 || skipped < 0 || failed < 0) {
      throw new IllegalArgumentException(
          "Counts can't be negative: found "
              + found
              + ", skipped "
              + skipped
              + ", failed "
              + failed);
    }
    samples =
        List.copyOf(
            samples.size() > RetiredRecordKeys.MAX_SAMPLES
                ? samples.subList(0, RetiredRecordKeys.MAX_SAMPLES)
                : samples);
  }

  /**
   * The lookup didn't look, for {@code reason}. The tombstone can't be shown to be unreferenced.
   */
  @Nonnull
  public static RetiredReferenceFindings notLooked(@Nonnull final String reason) {
    return new RetiredReferenceFindings(0, 0, 0, List.of(), Objects.requireNonNull(reason), null);
  }

  /** Counts references one at a time and keeps the first ones as samples. */
  @Nonnull
  public static Collector collector() {
    return new Collector();
  }

  /** For a lookup that reads its records one at a time. Not thread-safe. */
  public static final class Collector {
    private long found;
    private long skipped;
    private long failed;
    private final List<Sample> samples = new ArrayList<>();

    private Collector() {}

    /** One reference, held by {@code urn} at {@code field} (null when not known). */
    public void found(@Nonnull final String urn, @Nullable final String field) {
      found++;
      if (samples.size() < RetiredRecordKeys.MAX_SAMPLES) {
        samples.add(new Sample(urn, field));
      }
    }

    /** One record left out on purpose. */
    public void skipped() {
      skipped++;
    }

    /** One record that couldn't be read. */
    public void failed() {
      failed++;
    }

    @Nonnull
    public RetiredReferenceFindings build() {
      return new RetiredReferenceFindings(found, skipped, failed, samples, null, null);
    }
  }
}
