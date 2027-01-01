package com.linkedin.datahub.graphql.resolvers;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLErrorCode;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.metadata.entity.WrittenEntity;
import com.linkedin.metadata.utils.PegasusUtils;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import javax.annotation.Nonnull;

/** Builders and assertions for resolver tests of the read-after-write path. */
public final class ReadAfterWriteTestUtils {

  private ReadAfterWriteTestUtils() {}

  /** An entity response holding the given aspects, as a read or a write would report them. */
  @Nonnull
  public static EntityResponse response(
      @Nonnull final Urn urn, @Nonnull final Map<String, ? extends RecordTemplate> aspects) {
    final EnvelopedAspectMap map = new EnvelopedAspectMap();
    aspects.forEach(
        (name, aspect) ->
            map.put(name, new EnvelopedAspect().setName(name).setValue(new Aspect(aspect.data()))));
    return new EntityResponse()
        .setUrn(urn)
        .setEntityName(PegasusUtils.urnToEntityName(urn))
        .setAspects(map);
  }

  /** A write that persisted the given aspects. */
  @Nonnull
  public static WrittenEntity written(
      @Nonnull final Urn urn, @Nonnull final Map<String, ? extends RecordTemplate> aspects) {
    return new WrittenEntity(urn, response(urn, aspects));
  }

  /**
   * Asserts the failure is the {@code SERVER_ERROR} a committed write whose state cannot be read
   * produces, not a null pointer or a wrapped generic exception.
   */
  public static void assertSavedButUnreadable(@Nonnull final Throwable thrown) {
    Throwable cause = thrown;
    while ((cause instanceof CompletionException || cause instanceof ExecutionException)
        && cause.getCause() != null) {
      cause = cause.getCause();
    }
    assertTrue(
        cause instanceof DataHubGraphQLException,
        "expected DataHubGraphQLException but was " + cause);
    assertEquals(
        ((DataHubGraphQLException) cause).errorCode(), DataHubGraphQLErrorCode.SERVER_ERROR);
  }
}
