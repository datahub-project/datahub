package com.linkedin.datahub.graphql.resolvers.structuredproperties;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContextForResource;
import static com.linkedin.datahub.graphql.TestUtils.getMockContextDenyingSubResource;
import static com.linkedin.datahub.graphql.TestUtils.getMockDenyContext;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.models.StructuredPropertyUtils.UI_SOURCE_URN;
import static org.mockito.ArgumentMatchers.any;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertThrows;

import com.linkedin.assertion.AssertionInfo;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.PropertyValueInput;
import com.linkedin.datahub.graphql.generated.StringValue;
import com.linkedin.datahub.graphql.generated.StructuredPropertyInputParams;
import com.linkedin.datahub.graphql.generated.UpsertStructuredPropertiesInput;
import com.linkedin.datahub.graphql.resolvers.ReadAfterWriteTestUtils;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.aspect.patch.PatchOperationUtils;
import com.linkedin.metadata.aspect.patch.template.common.StructuredPropertiesTemplate;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import graphql.com.google.common.collect.ImmutableList;
import graphql.com.google.common.collect.ImmutableSet;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Collection;
import java.util.Map;
import java.util.concurrent.CompletionException;
import javax.annotation.Nullable;
import org.mockito.Mockito;
import org.testng.annotations.Test;

public class UpsertStructuredPropertiesResolverTest {
  private static final String TEST_DATASET_URN =
      "urn:li:dataset:(urn:li:dataPlatform:hive,name,PROD)";
  private static final String PROPERTY_URN_1 = "urn:li:structuredProperty:test1";
  private static final String PROPERTY_URN_2 = "urn:li:structuredProperty:test2";
  private static final Urn OTHER_ACTOR = UrnUtils.getUrn("urn:li:corpuser:other");
  private StructuredProperties storedAspect;
  private static final StructuredPropertyInputParams PROP_INPUT_1 =
      new StructuredPropertyInputParams(
          PROPERTY_URN_1, ImmutableList.of(new PropertyValueInput("test1", null)));
  private static final StructuredPropertyInputParams PROP_INPUT_2 =
      new StructuredPropertyInputParams(
          PROPERTY_URN_2, ImmutableList.of(new PropertyValueInput("test2", null)));
  private static final UpsertStructuredPropertiesInput TEST_INPUT =
      new UpsertStructuredPropertiesInput(
          TEST_DATASET_URN, ImmutableList.of(PROP_INPUT_1, PROP_INPUT_2));

  @Test
  public void testGetSuccessUpdateExisting() throws Exception {
    // mock it so that this entity already has values for the given two properties
    StructuredPropertyValueAssignmentArray initialProperties =
        new StructuredPropertyValueAssignmentArray();
    PrimitivePropertyValueArray propertyValues = new PrimitivePropertyValueArray();
    propertyValues.add(PrimitivePropertyValue.create("hello"));
    initialProperties.add(
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(UrnUtils.getUrn(PROPERTY_URN_1))
            .setValues(propertyValues));
    initialProperties.add(
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(UrnUtils.getUrn(PROPERTY_URN_2))
            .setValues(propertyValues));
    EntityClient mockEntityClient = initMockEntityClient(true, initialProperties);
    UpsertStructuredPropertiesResolver resolver =
        new UpsertStructuredPropertiesResolver(mockEntityClient);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    com.linkedin.datahub.graphql.generated.StructuredProperties result =
        resolver.get(mockEnv).get();

    assertEquals(result.getProperties().size(), 2);
    assertEquals(result.getProperties().get(0).getStructuredProperty().getUrn(), PROPERTY_URN_1);
    assertEquals(result.getProperties().get(0).getValues().size(), 1);
    assertEquals(
        result.getProperties().get(0).getValues().get(0).toString(),
        new StringValue("test1").toString());
    assertEquals(result.getProperties().get(1).getStructuredProperty().getUrn(), PROPERTY_URN_2);
    assertEquals(result.getProperties().get(1).getValues().size(), 1);
    assertEquals(
        result.getProperties().get(1).getValues().get(0).toString(),
        new StringValue("test2").toString());

    // Validate that we called ingestProposal the correct number of times
    Mockito.verify(mockEntityClient, Mockito.times(1))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  @Test
  public void testGetSuccessNoExistingProps() throws Exception {
    // mock so the original entity has no structured properties
    EntityClient mockEntityClient = initMockEntityClient(true, null);
    UpsertStructuredPropertiesResolver resolver =
        new UpsertStructuredPropertiesResolver(mockEntityClient);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    com.linkedin.datahub.graphql.generated.StructuredProperties result =
        resolver.get(mockEnv).get();

    assertEquals(result.getProperties().size(), 2);
    assertEquals(result.getProperties().get(0).getStructuredProperty().getUrn(), PROPERTY_URN_2);
    assertEquals(result.getProperties().get(0).getValues().size(), 1);
    assertEquals(
        result.getProperties().get(0).getValues().get(0).toString(),
        new StringValue("test2").toString());
    assertEquals(result.getProperties().get(1).getStructuredProperty().getUrn(), PROPERTY_URN_1);
    assertEquals(result.getProperties().get(1).getValues().size(), 1);
    assertEquals(
        result.getProperties().get(1).getValues().get(0).toString(),
        new StringValue("test1").toString());

    // Validate that we called ingestProposal the correct number of times
    Mockito.verify(mockEntityClient, Mockito.times(1))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  @Test
  public void testGetSuccessOneExistingOneNew() throws Exception {
    // mock so the original entity has one of the input props and one is new
    StructuredPropertyValueAssignmentArray initialProperties =
        new StructuredPropertyValueAssignmentArray();
    PrimitivePropertyValueArray propertyValues = new PrimitivePropertyValueArray();
    propertyValues.add(PrimitivePropertyValue.create("hello"));
    initialProperties.add(
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(UrnUtils.getUrn(PROPERTY_URN_1))
            .setValues(propertyValues));
    EntityClient mockEntityClient = initMockEntityClient(true, initialProperties);
    UpsertStructuredPropertiesResolver resolver =
        new UpsertStructuredPropertiesResolver(mockEntityClient);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    com.linkedin.datahub.graphql.generated.StructuredProperties result =
        resolver.get(mockEnv).get();

    assertEquals(result.getProperties().size(), 2);
    assertEquals(result.getProperties().get(0).getStructuredProperty().getUrn(), PROPERTY_URN_1);
    assertEquals(result.getProperties().get(0).getValues().size(), 1);
    assertEquals(
        result.getProperties().get(0).getValues().get(0).toString(),
        new StringValue("test1").toString());
    assertEquals(result.getProperties().get(1).getStructuredProperty().getUrn(), PROPERTY_URN_2);
    assertEquals(result.getProperties().get(1).getValues().size(), 1);
    assertEquals(
        result.getProperties().get(1).getValues().get(0).toString(),
        new StringValue("test2").toString());

    // Validate that we called ingestProposal the correct number of times
    Mockito.verify(mockEntityClient, Mockito.times(1))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  @Test
  public void testUpdateTouchesOnlyTheEditedPropertyAndReturnsWhatIsStored() throws Exception {
    AuditStamp created = new AuditStamp().setTime(1L).setActor(OTHER_ACTOR);
    EntityClient mockEntityClient =
        initMockEntityClient(
            true,
            new StructuredPropertyValueAssignmentArray(
                assignment(PROPERTY_URN_1, "hello")
                    .setCreated(created)
                    .setLastModified(created)
                    .setAttribution(new MetadataAttribution().setTime(1L).setActor(OTHER_ACTOR))));
    // Written by someone else after the resolver read the aspect.
    storedAspect.getProperties().add(assignment(PROPERTY_URN_2, "concurrent"));
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input")))
        .thenReturn(
            new UpsertStructuredPropertiesInput(TEST_DATASET_URN, ImmutableList.of(PROP_INPUT_1)));
    QueryContext mockContext = getMockAllowContext();
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    com.linkedin.datahub.graphql.generated.StructuredProperties result =
        new UpsertStructuredPropertiesResolver(mockEntityClient).get(mockEnv).get();

    assertEquals(result.getProperties().size(), 2);
    StructuredPropertyValueAssignment edited = storedAspect.getProperties().get(0);
    assertEquals(edited.getValues().get(0).getString(), "test1");
    assertEquals(edited.getCreated().getTime(), created.getTime());
    assertNotEquals(edited.getLastModified().getTime(), created.getTime());
    assertEquals(edited.getAttribution().getSource(), UI_SOURCE_URN);
    assertEquals(storedAspect.getProperties().get(1).getValues().get(0).getString(), "concurrent");
  }

  @Test
  public void testGetUnauthorized() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true, null);
    UpsertStructuredPropertiesResolver resolver =
        new UpsertStructuredPropertiesResolver(mockEntityClient);

    // Execute resolver with a context that denies all privileges
    QueryContext mockContext = getMockDenyContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());

    // Validate that we never attempted to ingest the change
    Mockito.verify(mockEntityClient, Mockito.times(0))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  /** An empty list used to pass authorization and rewrite the current aspect. */
  @Test
  public void testEmptyInputDoesNotWrite() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true, null);
    UpsertStructuredPropertiesResolver resolver =
        new UpsertStructuredPropertiesResolver(mockEntityClient);
    UpsertStructuredPropertiesInput empty =
        new UpsertStructuredPropertiesInput(TEST_DATASET_URN, ImmutableList.of());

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

  // getMockDenyContext (used by testGetUnauthorized) denies every privilege outright, so it
  // would pass even if the resolver never forwarded the structured property urns for scoped
  // authorization. This proves a per-property constraint - entity edit allowed, one property
  // denied - actually blocks the write.
  @Test
  public void testGetDeniedWhenStructuredPropertyConstrained() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true, null);
    UpsertStructuredPropertiesResolver resolver =
        new UpsertStructuredPropertiesResolver(mockEntityClient);

    QueryContext mockContext =
        getMockContextDenyingSubResource("urn:li:corpuser:test", UrnUtils.getUrn(PROPERTY_URN_1));
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());

    // Validate that we never attempted to ingest the change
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
    UpsertStructuredPropertiesResolver resolver =
        new UpsertStructuredPropertiesResolver(mockEntityClient);
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input")))
        .thenReturn(
            new UpsertStructuredPropertiesInput(
                assetUrn.toString(), ImmutableList.of(PROP_INPUT_1)));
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
  public void testThrowsError() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(false, null);
    UpsertStructuredPropertiesResolver resolver =
        new UpsertStructuredPropertiesResolver(mockEntityClient);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());

    // Validate that we called ingestProposal the correct number of times
    Mockito.verify(mockEntityClient, Mockito.times(0))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  private EntityClient initMockEntityClient(
      final boolean shouldSucceed, @Nullable StructuredPropertyValueAssignmentArray properties)
      throws Exception {
    Urn assetUrn = UrnUtils.getUrn(TEST_DATASET_URN);
    EntityClient client = Mockito.mock(EntityClient.class);

    Mockito.when(client.exists(any(OperationContext.class), Mockito.eq(assetUrn), any()))
        .thenReturn(true);
    Mockito.when(client.exists(any(OperationContext.class), Mockito.eq(assetUrn))).thenReturn(true);

    storedAspect =
        new StructuredProperties()
            .setProperties(
                properties == null
                    ? new StructuredPropertyValueAssignmentArray()
                    : new StructuredPropertyValueAssignmentArray(properties));
    Mockito.when(client.batchIngestProposalsReturningWritten(any(), Mockito.anyCollection()))
        .thenAnswer(
            invocation -> {
              Collection<MetadataChangeProposal> proposals = invocation.getArgument(1);
              storedAspect =
                  new StructuredPropertiesTemplate()
                      .applyPatch(
                          storedAspect,
                          PatchOperationUtils.convertToJsonPatch(proposals.iterator().next())
                              .getFirst());
              return Map.of(
                  assetUrn,
                  ReadAfterWriteTestUtils.response(
                      assetUrn, Map.of(STRUCTURED_PROPERTIES_ASPECT_NAME, storedAspect)));
            });

    if (!shouldSucceed) {
      Mockito.doThrow(new RuntimeException())
          .when(client)
          .getV2(any(), Mockito.any(), Mockito.any(), Mockito.any());
    } else {
      if (properties == null) {
        Mockito.when(
                client.getV2(
                    any(),
                    Mockito.eq(assetUrn.getEntityType()),
                    Mockito.eq(assetUrn),
                    Mockito.eq(ImmutableSet.of(STRUCTURED_PROPERTIES_ASPECT_NAME))))
            .thenReturn(null);
      } else {
        StructuredProperties structuredProps = new StructuredProperties();
        structuredProps.setProperties(properties);
        EnvelopedAspectMap aspectMap = new EnvelopedAspectMap();
        aspectMap.put(
            STRUCTURED_PROPERTIES_ASPECT_NAME,
            new EnvelopedAspect().setValue(new Aspect(structuredProps.data())));
        EntityResponse response = new EntityResponse();
        response.setAspects(aspectMap);
        Mockito.when(
                client.getV2(
                    any(),
                    Mockito.eq(assetUrn.getEntityType()),
                    Mockito.eq(assetUrn),
                    Mockito.eq(ImmutableSet.of(STRUCTURED_PROPERTIES_ASPECT_NAME))))
            .thenReturn(response);
      }
    }
    return client;
  }

  private static StructuredPropertyValueAssignment assignment(String propertyUrn, String value) {
    return new StructuredPropertyValueAssignment()
        .setPropertyUrn(UrnUtils.getUrn(propertyUrn))
        .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(value)));
  }
}
