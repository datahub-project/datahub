package com.linkedin.metadata.entity.validation;

import com.linkedin.common.urn.Urn;
import com.linkedin.mxe.MetadataChangeProposal;
import javax.annotation.Nonnull;
import lombok.Getter;

/**
 * A write rejected because it adds a reference to an entity type this version doesn't know. It is
 * found while the write is applied, so it names what it rejects: a caller writing unrelated
 * proposals together can reject that one and write the rest.
 */
@Getter
public class UnknownReferenceAddedException extends ValidationException {
  @Nonnull private final Urn urn;
  @Nonnull private final String aspectName;

  /**
   * The proposal the rejected write was built from, or one built for it when the write was derived
   * (a side effect, for example). Several proposals of a batch can write the same urn and aspect,
   * so a caller matches this one rather than the urn and aspect.
   */
  @Nonnull private final MetadataChangeProposal proposal;

  public UnknownReferenceAddedException(
      @Nonnull final String message,
      @Nonnull final Urn urn,
      @Nonnull final String aspectName,
      @Nonnull final MetadataChangeProposal proposal) {
    super(message);
    this.urn = urn;
    this.aspectName = aspectName;
    this.proposal = proposal;
  }
}
