package com.linkedin.datahub.graphql.resolvers.load;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.entity.versioning.EntityVersioningService;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Which entity's timeseries to read, and up to when. A version snapshot has no timeseries of its
 * own, so it reads its live entity's, up to the time it was taken. Any other entity reads its own.
 */
record SnapshotAsOf(@Nonnull String urn, @Nullable Long endTimeMillis) {

  @Nonnull
  static SnapshotAsOf of(
      @Nonnull OperationContext opContext,
      @Nonnull final EntityVersioningService versioningService,
      @Nonnull final String urn,
      @Nullable final Long requestedEndTimeMillis) {
    if (!opContext.getOperationContextConfig().isEntitySnapshotting()) {
      return new SnapshotAsOf(urn, requestedEndTimeMillis);
    }
    final Urn entityUrn = UrnUtils.getUrn(urn);
    final Optional<Urn> liveEntity = VersionSnapshotMarkers.headOf(opContext, entityUrn);
    if (liveEntity.isEmpty()) {
      return new SnapshotAsOf(urn, requestedEndTimeMillis);
    }
    // Fails when there is no time: an empty series would wrongly say the snapshot has no data.
    final long takenAtMillis =
        versioningService
            .snapshotAsOfTimestamp(entityUrn)
            .orElseThrow(
                () -> new IllegalStateException("No creation time for version snapshot " + urn));
    final long endTimeMillis =
        requestedEndTimeMillis == null
            ? takenAtMillis
            : Math.min(requestedEndTimeMillis, takenAtMillis);
    return new SnapshotAsOf(liveEntity.get().toString(), endTimeMillis);
  }
}
