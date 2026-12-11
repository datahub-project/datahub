package com.linkedin.datahub.graphql.types.dataset.mappers;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.assertion.AssertionResult;
import com.linkedin.assertion.AssertionResultError;
import com.linkedin.assertion.AssertionResultErrorType;
import com.linkedin.assertion.AssertionResultType;
import com.linkedin.assertion.AssertionRunEvent;
import com.linkedin.assertion.AssertionRunStatus;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.datahub.graphql.generated.StringMapEntry;
import com.linkedin.metadata.aspect.EnvelopedAspect;
import com.linkedin.metadata.utils.GenericRecordUtils;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.testng.annotations.Test;

public class AssertionRunEventMapperTest {
  @Test
  public void mapsStoredErrorTypeAndProperties() {
    final AssertionResult result =
        new AssertionResult()
            .setType(AssertionResultType.ERROR)
            .setError(
                new AssertionResultError()
                    .setType(AssertionResultErrorType.SOURCE_QUERY_FAILED)
                    .setProperties(
                        new StringMap(
                            Map.of("message", "Query exceeded its time limit", "code", "TIMEOUT"))))
            .setNativeResults(new StringMap(Map.of("rows", "0")));

    final com.linkedin.datahub.graphql.generated.AssertionResult mapped = mapResult(result);

    assertNotNull(mapped.getError());
    assertEquals(
        mapped.getError().getType(),
        com.linkedin.datahub.graphql.generated.AssertionResultErrorType.SOURCE_QUERY_FAILED);
    assertEquals(
        asMap(mapped.getError().getProperties()),
        Map.of("message", "Query exceeded its time limit", "code", "TIMEOUT"));
    assertEquals(asMap(mapped.getNativeResults()), Map.of("rows", "0"));
  }

  @Test
  public void preservesAbsentAndEmptyErrorProperties() {
    final AssertionResultError error =
        new AssertionResultError().setType(AssertionResultErrorType.INVALID_PARAMETERS);
    final AssertionResult result =
        new AssertionResult().setType(AssertionResultType.ERROR).setError(error);

    final var withoutProperties = mapResult(result).getError();
    assertNotNull(withoutProperties);
    assertNull(withoutProperties.getProperties());

    error.setProperties(new StringMap());
    final var withEmptyProperties = mapResult(result).getError();
    assertNotNull(withEmptyProperties);
    assertTrue(withEmptyProperties.getProperties().isEmpty());
  }

  @Test
  public void leavesTheErrorUnsetWhenNoneWasStored() {
    final var mapped = mapResult(new AssertionResult().setType(AssertionResultType.SUCCESS));
    assertNull(mapped.getError());
    assertEquals(
        mapped.getType(), com.linkedin.datahub.graphql.generated.AssertionResultType.SUCCESS);
  }

  @Test
  public void mapsAnUnrecognizedErrorTypeToUnknownError() {
    final AssertionResultError error = new AssertionResultError();
    error.data().put("type", "NEW_ERROR_TYPE");
    error.setProperties(new StringMap(Map.of("message", "Evaluation could not finish")));
    final AssertionResult result =
        new AssertionResult().setType(AssertionResultType.ERROR).setError(error);

    final var mapped = mapResult(result).getError();

    assertNotNull(mapped);
    assertEquals(
        mapped.getType(),
        com.linkedin.datahub.graphql.generated.AssertionResultErrorType.UNKNOWN_ERROR);
    assertEquals(asMap(mapped.getProperties()), Map.of("message", "Evaluation could not finish"));
  }

  private static com.linkedin.datahub.graphql.generated.AssertionResult mapResult(
      AssertionResult result) {
    final AssertionRunEvent event =
        new AssertionRunEvent()
            .setTimestampMillis(12L)
            .setAssertionUrn(UrnUtils.getUrn("urn:li:assertion:test"))
            .setAsserteeUrn(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:test,test,PROD)"))
            .setRunId("run-1")
            .setStatus(AssertionRunStatus.COMPLETE)
            .setResult(result);
    final EnvelopedAspect aspect =
        new EnvelopedAspect().setAspect(GenericRecordUtils.serializeAspect(event));
    return AssertionRunEventMapper.map(null, aspect).getResult();
  }

  private static Map<String, String> asMap(List<StringMapEntry> entries) {
    return entries.stream()
        .collect(Collectors.toMap(StringMapEntry::getKey, StringMapEntry::getValue));
  }
}
