package com.linkedin.datahub.graphql.resolvers.test;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.Dataset;
import com.linkedin.datahub.graphql.generated.TestResultType;
import com.linkedin.datahub.graphql.generated.TestResults;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.test.TestInfo;
import com.linkedin.test.TestResult;
import com.linkedin.test.TestResultArray;
import graphql.schema.DataFetchingEnvironment;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.Test;

/**
 * A test result whose type only a newer version defines (read after a rollback): with enum
 * tolerance on it is left out of its list; with it off the request fails as before.
 */
public class TestResultsFromNewerVersionTest {

  private static final Urn DATASET_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,my_db.my_table,PROD)");
  private static final Urn KNOWN_TEST = UrnUtils.getUrn("urn:li:test:known");
  private static final Urn NEWER_TEST = UrnUtils.getUrn("urn:li:test:newer");

  @AfterMethod
  public void resetHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void testTolerantLeavesOutTheResult() throws Exception {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    EntityClient client = clientWithResults();

    TestResults results = new TestResultsResolver(client).get(environment()).get();
    assertEquals(results.getFailing().size(), 1);
    assertEquals(results.getFailing().get(0).getTest().getUrn(), KNOWN_TEST.toString());
    assertEquals(results.getFailing().get(0).getType(), TestResultType.FAILURE);
    assertTrue(results.getPassing().isEmpty());
  }

  @Test
  public void testStrictStillFails() throws Exception {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    EntityClient client = clientWithResults();

    TestResultsResolver resolver = new TestResultsResolver(client);
    DataFetchingEnvironment environment = environment();
    ExecutionException thrown =
        expectThrows(ExecutionException.class, () -> resolver.get(environment).get());
    assertTrue(causedByIllegalArgument(thrown));
  }

  private static EntityClient clientWithResults() throws Exception {
    TestResult known =
        new TestResult().setTest(KNOWN_TEST).setType(com.linkedin.test.TestResultType.FAILURE);
    TestResult newer =
        new TestResult().setTest(NEWER_TEST).setType(com.linkedin.test.TestResultType.FAILURE);
    newer.data().put("type", "VALUE_FROM_NEWER_BUILD");
    com.linkedin.test.TestResults stored =
        new com.linkedin.test.TestResults()
            .setPassing(new TestResultArray())
            .setFailing(new TestResultArray(List.of(known, newer)));

    EnvelopedAspectMap aspects = new EnvelopedAspectMap();
    aspects.put(Constants.TEST_RESULTS_ASPECT_NAME, envelope(stored.data()));
    EntityClient client = mock(EntityClient.class);
    when(client.getV2(any(), anyString(), eq(DATASET_URN), any()))
        .thenReturn(new EntityResponse().setUrn(DATASET_URN).setAspects(aspects));
    // Both tests exist, so the resolver keeps both results before mapping them.
    when(client.batchGetV2(any(), eq(Constants.TEST_ENTITY_NAME), any(), any()))
        .thenReturn(
            Map.of(KNOWN_TEST, existingTest(KNOWN_TEST), NEWER_TEST, existingTest(NEWER_TEST)));
    return client;
  }

  private static EntityResponse existingTest(Urn urn) {
    EnvelopedAspectMap aspects = new EnvelopedAspectMap();
    aspects.put(Constants.TEST_INFO_ASPECT_NAME, envelope(new TestInfo().data()));
    return new EntityResponse().setUrn(urn).setAspects(aspects);
  }

  private static EnvelopedAspect envelope(com.linkedin.data.DataMap data) {
    return new EnvelopedAspect().setValue(new Aspect(data));
  }

  private static DataFetchingEnvironment environment() {
    QueryContext context = getMockAllowContext();
    Dataset source = new Dataset();
    source.setUrn(DATASET_URN.toString());
    DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getContext()).thenReturn(context);
    when(environment.getSource()).thenReturn(source);
    when(environment.getArgumentOrDefault(eq("includeSoftDeleted"), any())).thenReturn(false);
    return environment;
  }

  private static boolean causedByIllegalArgument(Throwable thrown) {
    for (Throwable t = thrown; t != null; t = t.getCause()) {
      if (t instanceof IllegalArgumentException) {
        return true;
      }
    }
    return false;
  }
}
