package com.linkedin.metadata.service;

import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/** What one hard delete removes, and which {@link KindSpecificArgs} it takes. */
public enum DeleteKind {
  /** The entity. */
  ENTITY(null),
  /**
   * The entity, then the references other entities hold to it. When the entity stays ({@code
   * PARTIAL}) the references are left alone, as a failed delete leaves them today.
   */
  ENTITY_AND_REFERENCES(null),
  /**
   * The entity, then its timeseries aspect values in a time window. When the entity stays the
   * values are left alone, as a failed delete leaves them today.
   */
  ENTITY_AND_TIMESERIES(TimeseriesArgs.class),
  /** Only the references other entities hold to the entity. */
  REFERENCES(null),
  /**
   * A version set with its snapshots, and its HEAD when asked to: what {@code
   * VersionSetCascadeDeleter} deletes. A dispatcher queues it or declines it: only the cascade can
   * report what was deleted.
   */
  VERSION_SET(VersionSetArgs.class);

  @Nullable private final Class<? extends KindSpecificArgs> argsType;

  DeleteKind(@Nullable final Class<? extends KindSpecificArgs> argsType) {
    this.argsType = argsType;
  }

  /** The args a request of this kind must carry; empty for a kind that takes none. */
  @Nonnull
  public Optional<Class<? extends KindSpecificArgs>> argsType() {
    return Optional.ofNullable(argsType);
  }
}
