package com.linkedin.metadata.service;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.entity.DeleteCeiling;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * One hard delete, as a {@link HardDeleteDispatcher} is offered it: what to delete, the aspect
 * versions the entity had when the delete was requested, and what only its kind needs.
 *
 * @param versions required for the kinds that delete the entity, null for {@link
 *     DeleteKind#REFERENCES}
 * @param args of the type {@link DeleteKind#argsType()} names, null for a kind that takes none
 */
public record HardDeleteRequest(
    @Nonnull Urn urn,
    @Nonnull DeleteKind kind,
    @Nullable DeleteCeiling versions,
    @Nullable KindSpecificArgs args) {

  /**
   * @throws IllegalArgumentException when the versions or the args are missing for {@code kind}, or
   *     given for a kind that does not take them
   */
  public HardDeleteRequest {
    Objects.requireNonNull(urn, "urn is required");
    Objects.requireNonNull(kind, "kind is required");
    if ((kind == DeleteKind.REFERENCES) != (versions == null)) {
      throw new IllegalArgumentException(
          kind + (versions == null ? " requires versions" : " takes no versions"));
    }
    final Class<?> requiredArgs = kind.argsType().orElse(null);
    final Class<?> givenArgs = args == null ? null : args.getClass();
    if (requiredArgs != givenArgs) {
      throw new IllegalArgumentException(
          kind + " takes args of type " + requiredArgs + ", not " + givenArgs);
    }
  }

  /** The args as the type this request's kind takes. */
  @Nonnull
  public <T extends KindSpecificArgs> T argsAs(@Nonnull final Class<T> type) {
    return type.cast(Objects.requireNonNull(args, () -> kind + " takes no args"));
  }

  @Nonnull
  public static HardDeleteRequest entity(@Nonnull Urn urn, @Nonnull DeleteCeiling versions) {
    return new HardDeleteRequest(urn, DeleteKind.ENTITY, versions, null);
  }

  @Nonnull
  public static HardDeleteRequest entityAndReferences(
      @Nonnull Urn urn, @Nonnull DeleteCeiling versions) {
    return new HardDeleteRequest(urn, DeleteKind.ENTITY_AND_REFERENCES, versions, null);
  }

  @Nonnull
  public static HardDeleteRequest entityAndTimeseries(
      @Nonnull Urn urn,
      @Nonnull DeleteCeiling versions,
      @Nonnull List<String> timeseriesAspects,
      @Nullable Long startTimeMillis,
      @Nullable Long endTimeMillis) {
    return new HardDeleteRequest(
        urn,
        DeleteKind.ENTITY_AND_TIMESERIES,
        versions,
        new TimeseriesArgs(timeseriesAspects, startTimeMillis, endTimeMillis));
  }

  @Nonnull
  public static HardDeleteRequest references(@Nonnull Urn urn) {
    return new HardDeleteRequest(urn, DeleteKind.REFERENCES, null, null);
  }

  @Nonnull
  public static HardDeleteRequest versionSet(
      @Nonnull Urn urn, @Nonnull DeleteCeiling versions, @Nonnull VersionSetArgs args) {
    return new HardDeleteRequest(urn, DeleteKind.VERSION_SET, versions, args);
  }
}
