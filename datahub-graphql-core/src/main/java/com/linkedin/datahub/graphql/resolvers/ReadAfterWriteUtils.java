package com.linkedin.datahub.graphql.resolvers;

import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLErrorCode;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.metadata.entity.WrittenEntity;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.BiFunction;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Builds the response of a resolver that writes an entity and returns it.
 *
 * <p>The write has already committed when the response is built, so a read that comes back empty
 * must not turn into a null pointer or hide the write. The response is built from what the write
 * persisted, completed by a read from the primary store.
 */
@Slf4j
public final class ReadAfterWriteUtils {

  private ReadAfterWriteUtils() {}

  /**
   * Returns the entity as the resolver should map it: the aspects from {@code readBack}, read from
   * the primary store, overlaid with the aspects the write persisted. Aspects the write persisted
   * win because they are the committed values.
   *
   * @param expectedAspects aspects the response cannot be built without. When any is in neither the
   *     write result nor the read-back, the resolver fails with a server error that names the
   *     entity, since the write itself succeeded. Other aspects that are missing are left out of
   *     the response.
   * @param responseAspects every aspect the response is built from. When the write persisted all of
   *     them the read-back is skipped, since it could only repeat the committed values.
   * @param readBack reads the entity's aspects with the operation context it is given.
   */
  @Nonnull
  public static EntityResponse resolveAfterWrite(
      @Nonnull final QueryContext context,
      @Nonnull final WrittenEntity written,
      @Nonnull final Set<String> expectedAspects,
      @Nonnull final Set<String> responseAspects,
      @Nonnull final BiFunction<OperationContext, Urn, EntityResponse> readBack) {
    final OperationContext opContext = context.getOperationContext();
    final Urn urn = written.urn();

    final boolean writeCoversResponse =
        written.written().hasAspects()
            && written.written().getAspects().keySet().containsAll(responseAspects);
    EntityResponse readResponse = null;
    if (!writeCoversResponse) {
      try {
        readResponse = readBack.apply(opContext.withReadPreference(ReadPreference.PRIMARY), urn);
        if (readResponse == null) {
          log.warn(
              "Read-back of {} returned no entity after a committed write. requestId={} actor={}",
              urn,
              opContext.getRequestID(),
              context.getActorUrn());
        }
      } catch (RuntimeException e) {
        // The write is committed, so a failed read must not surface as a failed write: the
        // missing-aspect check below reports that the change was saved when it matters.
        log.warn(
            "Read-back of {} failed after a committed write. requestId={} actor={}",
            urn,
            opContext.getRequestID(),
            context.getActorUrn(),
            e);
      }
    }

    final EnvelopedAspectMap aspects = new EnvelopedAspectMap();
    if (readResponse != null && readResponse.hasAspects()) {
      aspects.putAll(readResponse.getAspects());
    }
    if (written.written().hasAspects()) {
      aspects.putAll(written.written().getAspects());
    }

    final Set<String> missing = new TreeSet<>(expectedAspects);
    missing.removeAll(aspects.keySet());
    if (!missing.isEmpty()) {
      log.error(
          "Write to {} committed but required aspects {} are in neither the write result nor the"
              + " primary read-back. requestId={} actor={}",
          urn,
          missing,
          opContext.getRequestID(),
          context.getActorUrn());
      throw new DataHubGraphQLException(
          String.format(
              "The change to %s was saved, but its current state could not be read (missing %s)."
                  + " Check the entity before submitting the change again, since a resubmitted"
                  + " create can make a duplicate.",
              urn, missing),
          DataHubGraphQLErrorCode.SERVER_ERROR);
    }

    return new EntityResponse()
        .setUrn(urn)
        .setEntityName(written.written().getEntityName())
        .setAspects(aspects);
  }
}
