package com.linkedin.datahub.graphql.resolvers;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLErrorCode;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.entity.WrittenEntity;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.Test;

public class ReadAfterWriteUtilsTest {

  private static final Urn URN = UrnUtils.getUrn("urn:li:assertion:test");
  private static final String INFO = Constants.ASSERTION_INFO_ASPECT_NAME;
  private static final String ACTIONS = Constants.ASSERTION_ACTIONS_ASPECT_NAME;

  private static EntityResponse response(Map<String, String> aspectMarkers) {
    final EnvelopedAspectMap aspects = new EnvelopedAspectMap();
    aspectMarkers.forEach(
        (name, marker) ->
            aspects.put(
                name,
                new EnvelopedAspect()
                    .setName(name)
                    .setValue(new Aspect(new DataMap(Map.of("marker", marker))))));
    return new EntityResponse()
        .setUrn(URN)
        .setEntityName(Constants.ASSERTION_ENTITY_NAME)
        .setAspects(aspects);
  }

  private static String marker(EntityResponse response, String aspectName) {
    return (String) response.getAspects().get(aspectName).getValue().data().get("marker");
  }

  @Test
  public void testWrittenAspectsWinAndReadBackFillsTheRest() {
    final QueryContext context = getMockAllowContext();
    final WrittenEntity written = new WrittenEntity(URN, response(Map.of(INFO, "written")));
    final List<ReadPreference> preferences = new ArrayList<>();

    final EntityResponse result =
        ReadAfterWriteUtils.resolveAfterWrite(
            context,
            written,
            Set.of(INFO),
            Set.of(INFO, ACTIONS),
            (opContext, urn) -> {
              preferences.add(opContext.getPrimaryStorageContext().getReadPreference());
              return response(Map.of(INFO, "stale", ACTIONS, "read"));
            });

    assertEquals(marker(result, INFO), "written");
    assertEquals(marker(result, ACTIONS), "read");
    assertEquals(preferences, List.of(ReadPreference.PRIMARY));
  }

  @Test
  public void testWrittenAspectsAloneAreEnoughWhenReadBackIsEmpty() {
    final QueryContext context = getMockAllowContext();
    final WrittenEntity written = new WrittenEntity(URN, response(Map.of(INFO, "written")));

    final EntityResponse result =
        ReadAfterWriteUtils.resolveAfterWrite(
            context,
            written,
            Set.of(INFO),
            Set.of(INFO, ACTIONS),
            (OperationContext opContext, Urn urn) -> null);

    assertEquals(marker(result, INFO), "written");
    assertFalse(result.getAspects().containsKey(ACTIONS));
  }

  @Test
  public void testMissingExpectedAspectIsAServerErrorNotANullPointer() {
    final QueryContext context = getMockAllowContext();

    final DataHubGraphQLException thrown =
        expectThrows(
            DataHubGraphQLException.class,
            () ->
                ReadAfterWriteUtils.resolveAfterWrite(
                    context,
                    WrittenEntity.withoutAspects(URN),
                    Set.of(INFO),
                    Set.of(INFO, ACTIONS),
                    (opContext, urn) -> response(Map.of(ACTIONS, "read"))));

    assertEquals(thrown.errorCode(), DataHubGraphQLErrorCode.SERVER_ERROR);
    assertTrue(thrown.getMessage().contains(URN.toString()));
  }

  @Test
  public void testNoWrittenAspectsAndNoReadBackFails() {
    final QueryContext context = getMockAllowContext();

    assertThrows(
        DataHubGraphQLException.class,
        () ->
            ReadAfterWriteUtils.resolveAfterWrite(
                context,
                WrittenEntity.withoutAspects(URN),
                Set.of(INFO),
                Set.of(INFO, ACTIONS),
                (OperationContext opContext, Urn urn) -> null));
  }

  @Test
  public void testFailedReadBackDoesNotHideAWriteThatCoversTheExpectedAspects() {
    final QueryContext context = getMockAllowContext();
    final WrittenEntity written = new WrittenEntity(URN, response(Map.of(INFO, "written")));

    final EntityResponse result =
        ReadAfterWriteUtils.resolveAfterWrite(
            context,
            written,
            Set.of(INFO),
            Set.of(INFO, ACTIONS),
            (opContext, urn) -> {
              throw new RuntimeException("read failed");
            });

    assertEquals(marker(result, INFO), "written");
    assertFalse(result.getAspects().containsKey(ACTIONS));
  }

  @Test
  public void testFailedReadBackReportsTheWriteWasSavedWhenAnExpectedAspectIsMissing() {
    final QueryContext context = getMockAllowContext();

    final DataHubGraphQLException thrown =
        expectThrows(
            DataHubGraphQLException.class,
            () ->
                ReadAfterWriteUtils.resolveAfterWrite(
                    context,
                    WrittenEntity.withoutAspects(URN),
                    Set.of(INFO),
                    Set.of(INFO, ACTIONS),
                    (opContext, urn) -> {
                      throw new RuntimeException("read failed");
                    }));

    assertEquals(thrown.errorCode(), DataHubGraphQLErrorCode.SERVER_ERROR);
    assertTrue(thrown.getMessage().contains(URN.toString()));
  }

  @Test
  public void testReadBackIsSkippedWhenTheWriteCoversTheResponse() {
    final QueryContext context = getMockAllowContext();
    final WrittenEntity written =
        new WrittenEntity(URN, response(Map.of(INFO, "written", ACTIONS, "written")));
    final List<Urn> reads = new ArrayList<>();

    final EntityResponse result =
        ReadAfterWriteUtils.resolveAfterWrite(
            context,
            written,
            Set.of(INFO),
            Set.of(INFO, ACTIONS),
            (opContext, urn) -> {
              reads.add(urn);
              return null;
            });

    assertEquals(marker(result, ACTIONS), "written");
    assertTrue(reads.isEmpty());
  }
}
