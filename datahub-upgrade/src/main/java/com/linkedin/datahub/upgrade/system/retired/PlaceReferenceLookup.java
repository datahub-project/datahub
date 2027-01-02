package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import javax.annotation.Nonnull;

/**
 * The Warn lookup of a {@link RetiredReferencePlace} that no other lookup counts for: it runs the
 * place's own search for candidates and has the place read each one, as the handler will, so the
 * count is what the handler removes. Its id is the place's.
 *
 * <p>Counts each referrer once, the ones the last run that deleted couldn't remove first, and keeps
 * the ones the place leaves, such as one whose aspect can't be read, which are reported as Support
 * references and don't stop the tombstone (see {@link PlaceReferrers}).
 */
public class PlaceReferenceLookup implements RetiredReferenceLookup {

  private final RetiredReferencePlace place;
  private final String description;

  /**
   * @param description what the place is, for the log
   */
  public PlaceReferenceLookup(
      @Nonnull final RetiredReferencePlace place, @Nonnull final String description) {
    this.place = Objects.requireNonNull(place, "place");
    this.description = Objects.requireNonNull(description, "description");
  }

  @Nonnull
  @Override
  public String id() {
    return place.id();
  }

  @Nonnull
  @Override
  public String place() {
    return description;
  }

  /** No: a place holds urns of entities, not search fields. */
  @Override
  public boolean looksUpAspects() {
    return false;
  }

  @Nonnull
  @Override
  public Level level() {
    return Level.WARN;
  }

  /**
   * @throws RuntimeException if the place can't be searched or read
   */
  @Nonnull
  @Override
  public RetiredReferenceFindings find(@Nonnull final RetiredTombstoneRun run) {
    final PlaceReferrers referrers = new PlaceReferrers(run, place);
    referrers.addPending();
    final long unreadable = forEachCandidatePage(run, referrers::addCandidates);
    final RetiredReferenceFindings found = referrers.found();
    return new RetiredReferenceFindings(
        found.found(), 0, unreadable, found.samples(), null, referrers.kept());
  }

  /**
   * Passes the place's candidates to {@code consumer} a page at a time, as the handler gets them.
   *
   * @return how many records that may hold a reference couldn't be read
   */
  protected long forEachCandidatePage(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Consumer<List<AspectRef>> consumer) {
    place.forEachCandidatePage(run, consumer);
    return 0;
  }

  /** Its place's fields. */
  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return place.coveredFields();
  }
}
