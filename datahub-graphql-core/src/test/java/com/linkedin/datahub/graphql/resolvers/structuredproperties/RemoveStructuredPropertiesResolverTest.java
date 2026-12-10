package com.linkedin.datahub.graphql.resolvers.structuredproperties;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContextForResource;
import static com.linkedin.datahub.graphql.TestUtils.getMockContextDenyingSubResource;
import static com.linkedin.datahub.graphql.TestUtils.getMockDenyContext;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.expectThrows;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.linkedin.assertion.AssertionInfo;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.RemoveStructuredPropertiesInput;
import com.linkedin.datahub.graphql.generated.StringValue;
import com.linkedin.datahub.graphql.resolvers.ReadAfterWriteTestUtils;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import graphql.schema.DataFetchingEnvironment;
import java.util.Map;
import java.util.concurrent.CompletionException;
import javax.annotation.Nullable;
import org.mockito.Mockito;
import org.testng.annotations.Test;

public class RemoveStructuredPropertiesResolverTest {

  private static final String TEST_DATASET_URN =
      "urn:li:dataset:(urn:li:dataPlatform:hive,name,PROD)";
  private static final String PROPERTY_URN_1 = "urn:li:structuredProperty:test1";
  private static final String PROPERTY_URN_2 = "urn:li:structuredProperty:test2";
  private static final String PROPERTY_URN_3 = "urn:li:structuredProperty:test3";

  private static final RemoveStructuredPropertiesInput TEST_INPUT =
      new RemoveStructuredPropertiesInput(
          TEST_DATASET_URN, ImmutableList.of(PROPERTY_URN_1, PROPERTY_URN_2));

  @Test
  public void testGetSuccess() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient();
    RemoveStructuredPropertiesResolver resolver =
        new RemoveStructuredPropertiesResolver(mockEntityClient);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    resolver.get(mockEnv).get();

    // Validate that we called ingest
    Mockito.verify(mockEntityClient, Mockito.times(1))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  @Test
  public void testGetUnauthorized() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient();
    RemoveStructuredPropertiesResolver resolver =
        new RemoveStructuredPropertiesResolver(mockEntityClient);

    // Execute resolver
    QueryContext mockContext = getMockDenyContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());

    // Validate that we did NOT call ingest
    Mockito.verify(mockEntityClient, Mockito.times(0))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  /** An empty list used to pass authorization and submit a patch that changes nothing. */
  @Test
  public void testEmptyInputDoesNotWrite() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient();
    RemoveStructuredPropertiesResolver resolver =
        new RemoveStructuredPropertiesResolver(mockEntityClient);
    RemoveStructuredPropertiesInput empty =
        new RemoveStructuredPropertiesInput(TEST_DATASET_URN, ImmutableList.of());

    QueryContext denyContext = getMockDenyContext();
    DataFetchingEnvironment denied = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(denied.getArgument(Mockito.eq("input"))).thenReturn(empty);
    Mockito.when(denied.getContext()).thenReturn(denyContext);
    assertThrows(CompletionException.class, () -> resolver.get(denied).join());

    QueryContext allowContext = getMockAllowContext();
    DataFetchingEnvironment allowed = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(allowed.getArgument(Mockito.eq("input"))).thenReturn(empty);
    Mockito.when(allowed.getContext()).thenReturn(allowContext);
    assertEquals(resolver.get(allowed).get().getProperties().size(), 0);

    Mockito.verify(mockEntityClient, Mockito.times(0))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  /** An asset that never had structured properties has no aspect to read back. */
  @Test
  public void testEmptyInputWithNoExistingAspectReturnsEmpty() throws Exception {
    EntityClient mockEntityClient = Mockito.mock(EntityClient.class);
    Mockito.when(mockEntityClient.exists(any(), any())).thenReturn(true);
    EntityResponse response = new EntityResponse();
    response.setAspects(new EnvelopedAspectMap());
    Mockito.when(mockEntityClient.getV2(any(), any(), any(), any())).thenReturn(response);
    RemoveStructuredPropertiesResolver resolver =
        new RemoveStructuredPropertiesResolver(mockEntityClient);

    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input")))
        .thenReturn(new RemoveStructuredPropertiesInput(TEST_DATASET_URN, ImmutableList.of()));
    QueryContext allowContext = getMockAllowContext();
    Mockito.when(mockEnv.getContext()).thenReturn(allowContext);

    assertEquals(resolver.get(mockEnv).get().getProperties().size(), 0);
    Mockito.verify(mockEntityClient, Mockito.times(0))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  // getMockDenyContext (used by testGetUnauthorized) denies every privilege outright, so it
  // would pass even if the resolver never forwarded the structured property urns for scoped
  // authorization. This proves a per-property constraint - entity edit allowed, one property
  // denied - actually blocks the removal.
  @Test
  public void testGetDeniedWhenStructuredPropertyConstrained() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient();
    RemoveStructuredPropertiesResolver resolver =
        new RemoveStructuredPropertiesResolver(mockEntityClient);

    QueryContext mockContext =
        getMockContextDenyingSubResource("urn:li:corpuser:test", UrnUtils.getUrn(PROPERTY_URN_1));
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());

    // Validate that we did NOT call ingest
    Mockito.verify(mockEntityClient, Mockito.times(0))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  @Test(
      dataProvider = "assertionTargets",
      dataProviderClass = AssertionPropertyAuthorizationCases.class)
  public void testAssertionTargetAuthorization(
      Urn assetUrn,
      String privilege,
      Urn grantedOn,
      @Nullable AssertionInfo assertionInfo,
      boolean allowed)
      throws Exception {
    EntityClient mockEntityClient =
        AssertionPropertyAuthorizationCases.entityClient(assetUrn, assertionInfo);
    RemoveStructuredPropertiesResolver resolver =
        new RemoveStructuredPropertiesResolver(mockEntityClient);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input")))
        .thenReturn(
            new RemoveStructuredPropertiesInput(
                assetUrn.toString(), ImmutableList.of(PROPERTY_URN_1)));
    QueryContext mockContext =
        getMockAllowContextForResource("urn:li:corpuser:test", privilege, grantedOn);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    if (allowed) {
      resolver.get(mockEnv).get();
    } else {
      assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());
    }

    Mockito.verify(mockEntityClient, Mockito.times(allowed ? 1 : 0))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  @Test
  public void testGetThrowsError() throws Exception {
    // if the entity you are trying to remove properties from doesn't exist
    EntityClient mockEntityClient = Mockito.mock(EntityClient.class);
    Mockito.when(mockEntityClient.exists(any(), Mockito.eq(UrnUtils.getUrn(TEST_DATASET_URN))))
        .thenReturn(false);
    RemoveStructuredPropertiesResolver resolver =
        new RemoveStructuredPropertiesResolver(mockEntityClient);

    // Execute resolver
    QueryContext mockContext = getMockDenyContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());

    // Validate that we did NOT call ingest
    Mockito.verify(mockEntityClient, Mockito.times(0))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  @Test
  public void testResponseUsesTheCommittedAspectWhenTheReadBackIsEmpty() throws Exception {
    EntityClient mockEntityClient = Mockito.mock(EntityClient.class);
    Mockito.when(mockEntityClient.exists(any(), Mockito.eq(UrnUtils.getUrn(TEST_DATASET_URN))))
        .thenReturn(true);
    // What remains on the asset after PROPERTY_URN_1 and PROPERTY_URN_2 are removed.
    StructuredProperties properties =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(UrnUtils.getUrn(PROPERTY_URN_3))
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create("kept value")))));
    Mockito.when(
            mockEntityClient.batchIngestProposalsReturningWritten(any(), Mockito.anyCollection()))
        .thenReturn(
            Map.of(
                UrnUtils.getUrn(TEST_DATASET_URN),
                ReadAfterWriteTestUtils.response(
                    UrnUtils.getUrn(TEST_DATASET_URN),
                    Map.of(STRUCTURED_PROPERTIES_ASPECT_NAME, properties))));
    RemoveStructuredPropertiesResolver resolver =
        new RemoveStructuredPropertiesResolver(mockEntityClient);
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    com.linkedin.datahub.graphql.generated.StructuredProperties result =
        resolver.get(mockEnv).get();

    assertEquals(result.getProperties().size(), 1);
    assertEquals(result.getProperties().get(0).getStructuredProperty().getUrn(), PROPERTY_URN_3);
    assertEquals(
        ((StringValue) result.getProperties().get(0).getValues().get(0)).getStringValue(),
        "kept value");
  }

  @Test
  public void testCommittedRemoveWithNothingReadableFailsAsSavedButUnreadable() throws Exception {
    EntityClient mockEntityClient = Mockito.mock(EntityClient.class);
    Mockito.when(mockEntityClient.exists(any(), Mockito.eq(UrnUtils.getUrn(TEST_DATASET_URN))))
        .thenReturn(true);
    RemoveStructuredPropertiesResolver resolver =
        new RemoveStructuredPropertiesResolver(mockEntityClient);
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    ReadAfterWriteTestUtils.assertSavedButUnreadable(
        expectThrows(CompletionException.class, () -> resolver.get(mockEnv).join()));
  }

  private EntityClient initMockEntityClient() throws Exception {
    EntityClient client = Mockito.mock(EntityClient.class);
    EntityResponse response = new EntityResponse();
    response.setEntityName(Constants.DATASET_ENTITY_NAME);
    response.setUrn(UrnUtils.getUrn(TEST_DATASET_URN));
    final EnvelopedAspectMap aspectMap = new EnvelopedAspectMap();
    StructuredProperties properties = new StructuredProperties();
    properties.setProperties(new StructuredPropertyValueAssignmentArray());
    aspectMap.put(
        STRUCTURED_PROPERTIES_ASPECT_NAME,
        new EnvelopedAspect().setValue(new Aspect(properties.data())));
    response.setAspects(aspectMap);
    Mockito.when(
            client.getV2(
                any(),
                Mockito.eq(Constants.DATASET_ENTITY_NAME),
                Mockito.eq(UrnUtils.getUrn(TEST_DATASET_URN)),
                Mockito.eq(ImmutableSet.of(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME))))
        .thenReturn(response);
    Mockito.when(client.exists(any(), Mockito.eq(UrnUtils.getUrn(TEST_DATASET_URN))))
        .thenReturn(true);

    return client;
  }
}
