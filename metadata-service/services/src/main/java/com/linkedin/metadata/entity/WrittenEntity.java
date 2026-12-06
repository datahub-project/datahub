package com.linkedin.metadata.entity;

import com.linkedin.common.urn.Urn;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.metadata.utils.PegasusUtils;
import java.util.Map;
import javax.annotation.Nonnull;

/**
 * The outcome of a write that a caller turns into a response: the entity urn and the aspects the
 * write persisted.
 *
 * <p>{@code written} holds only aspects committed by the write. It is not a view of the entity: an
 * aspect the caller wrote can be absent (a validator filtered it, or the client cannot report
 * persisted aspects), and aspects the write did not touch are never present. A proposal that left
 * the stored aspect unchanged is not reported; a semantic no-op is reported with the stored value.
 * Whoever needs those must read them.
 */
public record WrittenEntity(@Nonnull Urn urn, @Nonnull EntityResponse written) {

  /** The entity {@code urn} with whatever {@code writtenByUrn} reports for it, possibly nothing. */
  public static WrittenEntity of(@Nonnull Urn urn, @Nonnull Map<Urn, EntityResponse> writtenByUrn) {
    final EntityResponse written = writtenByUrn.get(urn);
    return new WrittenEntity(urn, written != null ? written : withoutAspects(urn).written());
  }

  /** A write that reported no persisted aspects. */
  public static WrittenEntity withoutAspects(@Nonnull Urn urn) {
    return new WrittenEntity(
        urn,
        new EntityResponse()
            .setUrn(urn)
            .setEntityName(PegasusUtils.urnToEntityName(urn))
            .setAspects(new EnvelopedAspectMap()));
  }
}
