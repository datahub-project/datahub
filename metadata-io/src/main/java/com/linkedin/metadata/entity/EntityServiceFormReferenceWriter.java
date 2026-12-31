package com.linkedin.metadata.entity;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.plugins.validation.ValidationSubType;
import com.linkedin.metadata.aspect.plugins.validation.WriteRejectedException;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ProposedItem;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * The {@link FormReferenceWriter} of the entity service. It builds the one-proposal batch itself,
 * because ingesting a single proposal returns nothing both when {@code If-Match: *} skips it and
 * when batch building rejects it; only the batch's rejected proposals tell them apart.
 */
@Slf4j
public class EntityServiceFormReferenceWriter implements FormReferenceWriter {

  private final EntityService<?> entityService;

  public EntityServiceFormReferenceWriter(@Nonnull EntityService<?> entityService) {
    this.entityService = entityService;
  }

  @Nonnull
  @Override
  public Outcome write(
      @Nonnull OperationContext opContext,
      @Nonnull Urn deletedUrn,
      @Nonnull MetadataChangeProposal patch,
      @Nonnull AuditStamp auditStamp,
      boolean async) {
    try {
      final AspectsBatchImpl batch =
          AspectsBatchImpl.builder()
              .mcps(List.of(patch), auditStamp, opContext.getRetrieverContext())
              // A pre-commit rejection must throw: left out, it would read as an If-Match skip.
              .failsOnRejection(true)
              .build(opContext);
      if (!batch.getRejectedProposals().isEmpty()) {
        log.warn(
            "Forms patch for {} was rejected: {}",
            patch.getEntityUrn(),
            batch.describeRejectedProposals());
        return Outcome.REJECTED;
      }
      return entityService.ingestProposal(opContext, batch, async).isEmpty()
          ? Outcome.SKIPPED
          : Outcome.WRITTEN;
    } catch (ValidationException e) {
      // A precondition failure ends the pass like a transient error (412); JavaEntityClient never
      // retries a ValidationException. A missing privilege must surface as the authorization
      // failure, not as a 422 rejection.
      // The message is rebuilt because the validator's names the asset, which the delete's caller
      // may not be allowed to see.
      final ValidationExceptionCollection collection = e.getValidationExceptionCollection();
      // AUTHORIZATION first: it decides the status when both are present.
      final ValidationSubType endsPass =
          collection == null
              ? null
              : collection.getSubTypes().contains(ValidationSubType.AUTHORIZATION)
                  ? ValidationSubType.AUTHORIZATION
                  : collection.getSubTypes().contains(ValidationSubType.PRECONDITION)
                      ? ValidationSubType.PRECONDITION
                      : null;
      if (endsPass != null) {
        log.warn("Forms patch for {} ended the pass: {}", patch.getEntityUrn(), e.getMessage());
        throw passEnded(collection, endsPass, deletedUrn);
      }
      log.warn("Forms patch for {} was rejected: {}", patch.getEntityUrn(), e.getMessage());
      return Outcome.REJECTED;
    } catch (WriteRejectedException e) {
      log.warn("Forms patch for {} was rejected: {}", patch.getEntityUrn(), e.getMessage());
      return Outcome.REJECTED;
    }
  }

  @Nonnull
  @Override
  public RuntimeException rejected(
      @Nonnull OperationContext opContext,
      @Nonnull Urn deletedUrn,
      int rejectedCount,
      @Nonnull List<MetadataChangeProposal> sample) {
    final ValidationExceptionCollection collection = ValidationExceptionCollection.newCollection();
    final AuditStamp auditStamp = AuditStampUtils.createDefaultAuditStamp();
    final String message = "Could not remove " + deletedUrn + " from forms";
    boolean first = true;
    for (MetadataChangeProposal patch : sample) {
      collection.addException(
          AspectValidationException.forItem(
              ProposedItem.builder().build(patch, auditStamp, opContext.getEntityRegistry()),
              first
                  ? message
                      + "; "
                      + rejectedCount
                      + " asset(s) rejected. "
                      + removeLaterHint(deletedUrn)
                  : message));
      first = false;
    }
    // Built from the collection, never from a message alone: callers read its VALIDATION subtype
    // as a permanent failure, and a message-only exception would be retried.
    return new ValidationException(collection);
  }

  /** The pass-ending failure, rebuilt so its message does not name the asset. */
  @Nonnull
  private static ValidationException passEnded(
      @Nonnull ValidationExceptionCollection original,
      @Nonnull ValidationSubType subType,
      @Nonnull Urn deletedUrn) {
    // A subtype is only in getSubTypes() when an exception with it was added.
    final AspectValidationException cause =
        original
            .streamAllExceptions()
            .filter(exception -> exception.getSubType() == subType)
            .findFirst()
            .orElseThrow();
    final String reason =
        subType == ValidationSubType.AUTHORIZATION
            ? "not authorized to change an asset's forms"
            : "an asset's forms failed a precondition";
    final ValidationExceptionCollection collection = ValidationExceptionCollection.newCollection();
    collection.addException(
        new AspectValidationException(
            cause.getItem(),
            "Could not remove the deleted form "
                + deletedUrn
                + " from an asset's forms: "
                + reason
                + ". Assets not yet cleaned still reference it. "
                + removeLaterHint(deletedUrn),
            subType,
            null));
    return new ValidationException(collection);
  }

  /** How to remove {@code deletedUrn} later from the assets that still reference it. */
  @Nonnull
  private static String removeLaterHint(@Nonnull Urn deletedUrn) {
    return "To remove it from them later, run `datahub delete references --urn " + deletedUrn + "`";
  }
}
