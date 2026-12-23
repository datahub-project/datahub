package com.linkedin.metadata.entity;

import com.linkedin.common.urn.Urn;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import javax.annotation.Nonnull;

/**
 * Classifies a rejected write removing a deleted form from an asset, and builds the failure a
 * cleanup pass ends with. The exception types live in a module {@link DeleteEntityService} cannot
 * depend on.
 */
public interface FormReferenceRejections {

  /**
   * True when the rejection must end the pass at once: a failed precondition or a missing
   * privilege.
   */
  boolean endsPass(@Nonnull RuntimeException rejection);

  /**
   * The failure a pass ends with on a rejection {@link #endsPass} accepts: same subtype, so the
   * same HTTP status, with a message naming only the deleted form. The rejection's own message
   * names the asset, which the caller may not be allowed to see.
   */
  @Nonnull
  RuntimeException passEnded(@Nonnull Urn deletedUrn, @Nonnull RuntimeException rejection);

  /**
   * One ValidationException (VALIDATION subtype only, HTTP 422, non-retryable) for every asset that
   * rejected the removal.
   *
   * @param rejectedCount every rejected asset
   * @param sample at most 10 of their proposals
   */
  @Nonnull
  RuntimeException rejected(
      @Nonnull OperationContext opContext,
      @Nonnull Urn deletedUrn,
      int rejectedCount,
      @Nonnull List<MetadataChangeProposal> sample);
}
