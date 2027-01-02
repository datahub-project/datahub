package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.DATA_HUB_UPGRADE_ENTITY_NAME;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.aspect.validation.CreateIfNotExistsValidator;
import com.linkedin.metadata.entity.AspectUtils;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Reads and writes one aspect of a fixed {@code dataHubUpgrade} urn with optimistic concurrency,
 * for the cleanup's lock and history. A write that must not overwrite another run's either creates
 * the aspect, and is dropped quietly if it already exists, or requires the version it read. In a
 * system context a losing write is dropped without an exception, so callers read the aspect back to
 * learn whether their write won.
 */
final class RetiredUpgradeAspects {

  /** An aspect value and the version to require when replacing it. */
  record Versioned(@Nonnull DataMap value, @Nonnull String version) {}

  private RetiredUpgradeAspects() {}

  /**
   * Reads the aspect from the primary database: when the read pool is on, the job's context reads
   * from a replica, which can lag behind a write just made. Returns null when the aspect doesn't
   * exist.
   */
  @Nullable
  static Versioned read(
      @Nonnull final EntityService<?> entityService,
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final String aspectName)
      throws Exception {
    final EntityResponse response =
        entityService.getEntityV2(
            opContext.withReadPreference(ReadPreference.PRIMARY),
            DATA_HUB_UPGRADE_ENTITY_NAME,
            urn,
            Set.of(aspectName),
            false);
    if (response == null || !response.getAspects().containsKey(aspectName)) {
      return null;
    }
    final EnvelopedAspect enveloped = response.getAspects().get(aspectName);
    return new Versioned(
        enveloped.getValue().data(),
        String.valueOf(ConditionalWriteValidator.resolveAspectVersion(enveloped)));
  }

  /**
   * Writes the aspect and returns the error if the write threw, or null. A {@link
   * ChangeType#CREATE} that loses to an existing aspect is dropped quietly; any other write with
   * {@code expectedVersion} is dropped, or throws in a request context, when the stored version
   * differs.
   */
  @Nullable
  static RuntimeException write(
      @Nonnull final EntityService<?> entityService,
      @Nonnull OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final String aspectName,
      @Nonnull final RecordTemplate value,
      @Nonnull final ChangeType changeType,
      @Nullable final String expectedVersion,
      final long nowMs) {
    try {
      final MetadataChangeProposal mcp =
          AspectUtils.buildMetadataChangeProposal(urn, aspectName, value);
      mcp.setChangeType(changeType);
      if (changeType == ChangeType.CREATE) {
        // Asks CreateIfNotExistsValidator to drop a CREATE that lost the race quietly, rather than
        // reject it as an error that the entity service logs.
        mcp.setHeaders(
            new StringMap(
                Map.of(
                    CreateIfNotExistsValidator.FILTER_EXCEPTION_HEADER,
                    CreateIfNotExistsValidator.FILTER_EXCEPTION_VALUE)));
      } else if (expectedVersion != null) {
        mcp.setHeaders(
            new StringMap(
                Map.of(ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH, expectedVersion)));
      }
      final AuditStamp auditStamp =
          AuditStampUtils.getAuditStamp(opContext.getActorContext().getActorUrn(), nowMs);
      final AspectsBatchImpl batch =
          AspectsBatchImpl.builder()
              .mcps(List.of(mcp), auditStamp, opContext.getRetrieverContext())
              .build(opContext);
      entityService.ingestProposal(opContext, batch, false);
      return null;
    } catch (RuntimeException e) {
      return e;
    }
  }
}
