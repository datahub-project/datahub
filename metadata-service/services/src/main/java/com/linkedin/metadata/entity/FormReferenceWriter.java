package com.linkedin.metadata.entity;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import javax.annotation.Nonnull;

/**
 * Writes the guarded patches that remove a deleted form from assets, and builds the failure a
 * cleanup pass ends with when assets rejected them. The batch and exception types it needs live in
 * a module {@link DeleteEntityService} cannot depend on.
 */
public interface FormReferenceWriter {

  /** What became of one asset's forms patch. */
  enum Outcome {
    WRITTEN,
    SKIPPED,
    REJECTED
  }

  /**
   * Writes one guarded forms patch (If-Match: *) that removes {@code deletedUrn}, which a thrown
   * failure names. async=false: committed when this returns. async=true: produced and acknowledged.
   * SKIPPED: the asset or its forms aspect was gone (If-Match: *). REJECTED: the proposal was
   * rejected (a rejected proposal in the batch, or a WriteRejectedException that is not a
   * PRECONDITION). Any other failure, a PRECONDITION rejection included, is thrown.
   */
  @Nonnull
  Outcome write(
      @Nonnull OperationContext opContext,
      @Nonnull Urn deletedUrn,
      @Nonnull MetadataChangeProposal patch,
      @Nonnull AuditStamp auditStamp,
      boolean async);

  /**
   * The one exception a pass throws after it, when assets rejected their forms patch: a
   * ValidationException built from a ValidationExceptionCollection whose only subtype is VALIDATION
   * (HTTP 422, non-retryable in JavaEntityClient).
   *
   * @param rejectedCount every rejected asset
   * @param sample at most 10 of their patches
   */
  @Nonnull
  RuntimeException rejected(
      @Nonnull OperationContext opContext,
      @Nonnull Urn deletedUrn,
      int rejectedCount,
      @Nonnull List<MetadataChangeProposal> sample);
}
