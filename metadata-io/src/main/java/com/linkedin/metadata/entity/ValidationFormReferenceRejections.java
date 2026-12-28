package com.linkedin.metadata.entity;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.plugins.validation.ValidationSubType;
import com.linkedin.metadata.entity.ebean.batch.ProposedItem;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import javax.annotation.Nonnull;

/** The {@link FormReferenceRejections} of the entity service, built on its validation types. */
public class ValidationFormReferenceRejections implements FormReferenceRejections {

  @Override
  public boolean endsPass(@Nonnull RuntimeException rejection) {
    return rejection instanceof ValidationException validation
        && validation.getValidationExceptionCollection() != null
        && validation
            .getValidationExceptionCollection()
            .getSubTypes()
            .contains(ValidationSubType.AUTHORIZATION);
  }

  @Nonnull
  @Override
  public RuntimeException passEnded(@Nonnull Urn deletedUrn, @Nonnull RuntimeException rejection) {
    if (!(rejection instanceof ValidationException validation)
        || validation.getValidationExceptionCollection() == null) {
      return rejection;
    }
    final ValidationExceptionCollection original = validation.getValidationExceptionCollection();
    // AUTHORIZATION first: it decides the status when both are present.
    final ValidationSubType subType =
        original.getSubTypes().contains(ValidationSubType.AUTHORIZATION)
            ? ValidationSubType.AUTHORIZATION
            : ValidationSubType.PRECONDITION;
    final AspectValidationException cause =
        original
            .streamAllExceptions()
            .filter(exception -> exception.getSubType() == subType)
            .findFirst()
            .orElse(null);
    if (cause == null) {
      return rejection;
    }
    final String reason =
        subType == ValidationSubType.AUTHORIZATION
            ? "not authorized to change an asset's forms"
            : "an asset's forms failed a precondition";
    final ValidationExceptionCollection collection = ValidationExceptionCollection.newCollection();
    collection.addException(
        new AspectValidationException(
            cause.getItem(),
            "Could not remove " + deletedUrn + " from forms: " + reason,
            subType,
            null));
    return new ValidationException(collection);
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
    for (MetadataChangeProposal proposal : sample) {
      collection.addException(
          AspectValidationException.forItem(
              ProposedItem.builder().build(proposal, auditStamp, opContext.getEntityRegistry()),
              first
                  ? message
                      + "; "
                      + rejectedCount
                      + " asset(s) rejected. To remove it from them later, run `datahub delete"
                      + " references --urn "
                      + deletedUrn
                      + "`"
                  : message));
      first = false;
    }
    // Built from the collection, never from a message alone: callers read its VALIDATION subtype
    // as a permanent failure, and a message-only exception would be retried.
    return new ValidationException(collection);
  }
}
