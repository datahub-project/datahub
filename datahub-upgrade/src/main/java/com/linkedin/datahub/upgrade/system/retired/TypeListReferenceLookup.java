package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import javax.annotation.Nonnull;

/**
 * Counts the references to a retired entity type in the entity-type lists of one kind of
 * definition, for the {@link TypeListPlace} with the same id, which removes them.
 *
 * <p>It counts as {@link PlaceReferenceLookup} does, with the definitions the place's scan finds. A
 * definition the scan can't read counts as failed.
 */
public class TypeListReferenceLookup extends PlaceReferenceLookup {

  private final TypeListPlace<?> place;

  public TypeListReferenceLookup(@Nonnull final TypeListPlace<?> place) {
    super(place, place.description());
    this.place = Objects.requireNonNull(place, "place");
  }

  /**
   * @throws RuntimeException if the definitions can't be read
   */
  @Override
  protected long forEachCandidatePage(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Consumer<List<AspectRef>> consumer) {
    final TypeListPlace.Scan scan = place.scan(run);
    TypeListPlace.forEachPage(run, scan, consumer);
    return scan.unreadable();
  }
}
