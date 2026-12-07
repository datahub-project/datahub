package com.linkedin.datahub.graphql.resolvers.structuredproperties;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static com.linkedin.datahub.graphql.TestUtils.getMockDenyContext;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.testng.Assert.*;

import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.AllowedValueInput;
import com.linkedin.datahub.graphql.generated.StructuredPropertyEntity;
import com.linkedin.datahub.graphql.generated.StructuredPropertySettingsInput;
import com.linkedin.datahub.graphql.generated.UpdateStructuredPropertyInput;
import com.linkedin.datahub.graphql.resolvers.ReadAfterWriteTestUtils;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.r2.RemoteInvocationException;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertySettings;
import graphql.schema.DataFetchingEnvironment;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.testng.annotations.Test;

public class UpdateStructuredPropertyResolverTest {
  private static final String TEST_STRUCTURED_PROPERTY_URN = "urn:li:structuredProperty:1";

  private static final UpdateStructuredPropertyInput TEST_INPUT =
      new UpdateStructuredPropertyInput(
          TEST_STRUCTURED_PROPERTY_URN,
          "New Display Name",
          "new description",
          true,
          null,
          null,
          null,
          null,
          null,
          null,
          null);

  @Test
  public void testGetSuccess() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    UpdateStructuredPropertyResolver resolver =
        new UpdateStructuredPropertyResolver(mockEntityClient);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    StructuredPropertyEntity prop = resolver.get(mockEnv).get();

    assertEquals(prop.getUrn(), TEST_STRUCTURED_PROPERTY_URN);

    // Validate that we called ingest
    Mockito.verify(mockEntityClient, Mockito.times(1))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  @Test
  public void testGetUnauthorized() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    UpdateStructuredPropertyResolver resolver =
        new UpdateStructuredPropertyResolver(mockEntityClient);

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
  public void testGetFailure() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(false);
    UpdateStructuredPropertyResolver resolver =
        new UpdateStructuredPropertyResolver(mockEntityClient);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());

    // Validate that ingest was not called since there was a get failure before ingesting
    Mockito.verify(mockEntityClient, Mockito.times(0))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  @Test
  public void testReplaceAllowedValuesPreservesInputOrder() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    UpdateStructuredPropertyResolver resolver =
        new UpdateStructuredPropertyResolver(mockEntityClient);
    AllowedValueInput first = new AllowedValueInput();
    first.setStringValue("Gold");
    AllowedValueInput second = new AllowedValueInput();
    second.setStringValue("Silver");
    UpdateStructuredPropertyInput input =
        new UpdateStructuredPropertyInput(
            TEST_STRUCTURED_PROPERTY_URN,
            null,
            null,
            null,
            null,
            null,
            List.of(first, second),
            null,
            null,
            null,
            null);

    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(input);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    resolver.get(mockEnv).get();

    ArgumentCaptor<List<MetadataChangeProposal>> mcpCaptor = ArgumentCaptor.forClass(List.class);
    Mockito.verify(mockEntityClient)
        .batchIngestProposalsReturningWritten(any(), mcpCaptor.capture());
    String patchJson =
        mcpCaptor.getValue().get(0).getAspect().getValue().asString(StandardCharsets.UTF_8);
    assertTrue(patchJson.contains("\"op\":\"replace\""));
    assertTrue(patchJson.indexOf("Gold") < patchJson.indexOf("Silver"));
  }

  @Test
  public void testRejectsBothAllowedValueUpdateModes() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    UpdateStructuredPropertyResolver resolver =
        new UpdateStructuredPropertyResolver(mockEntityClient);
    AllowedValueInput value = new AllowedValueInput();
    value.setStringValue("Gold");
    UpdateStructuredPropertyInput input =
        new UpdateStructuredPropertyInput(
            TEST_STRUCTURED_PROPERTY_URN,
            null,
            null,
            null,
            null,
            List.of(value),
            List.of(value),
            null,
            null,
            null,
            null);

    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(input);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());
    Mockito.verify(mockEntityClient, Mockito.never())
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  @Test
  public void testGetInvalidSettingsInput() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    UpdateStructuredPropertyResolver resolver =
        new UpdateStructuredPropertyResolver(mockEntityClient);

    // if isHidden is true, other fields should not be true
    StructuredPropertySettingsInput settingsInput = new StructuredPropertySettingsInput();
    settingsInput.setIsHidden(true);
    settingsInput.setShowInSearchFilters(true);

    final UpdateStructuredPropertyInput testInput =
        new UpdateStructuredPropertyInput(
            TEST_STRUCTURED_PROPERTY_URN,
            "New Display Name",
            "new description",
            true,
            null,
            null,
            null,
            null,
            null,
            null,
            settingsInput);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(testInput);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());

    // Validate that ingest was not called since there was a get failure before ingesting
    Mockito.verify(mockEntityClient, Mockito.times(0))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  @Test
  public void testGetValidSettingsInput() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    UpdateStructuredPropertyResolver resolver =
        new UpdateStructuredPropertyResolver(mockEntityClient);

    // if isHidden is true, other fields should not be true
    StructuredPropertySettingsInput settingsInput = new StructuredPropertySettingsInput();
    settingsInput.setIsHidden(true);

    final UpdateStructuredPropertyInput testInput =
        new UpdateStructuredPropertyInput(
            TEST_STRUCTURED_PROPERTY_URN,
            "New Display Name",
            "new description",
            true,
            null,
            null,
            null,
            null,
            null,
            null,
            settingsInput);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(testInput);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    StructuredPropertyEntity prop = resolver.get(mockEnv).get();

    assertEquals(prop.getUrn(), TEST_STRUCTURED_PROPERTY_URN);

    // Validate that we called ingest
    Mockito.verify(mockEntityClient, Mockito.times(1))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  @Test
  public void testShouldCorrectlySetHideInAssetSummaryWhenEmpty() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    UpdateStructuredPropertyResolver resolver =
        new UpdateStructuredPropertyResolver(mockEntityClient);

    // if isHidden is true, other fields should not be true
    StructuredPropertySettingsInput settingsInput = new StructuredPropertySettingsInput();
    settingsInput.setShowInAssetSummary(true);
    settingsInput.setHideInAssetSummaryWhenEmpty(true);

    final UpdateStructuredPropertyInput testInput =
        new UpdateStructuredPropertyInput(
            TEST_STRUCTURED_PROPERTY_URN,
            "New Display Name",
            "new description",
            true,
            null,
            null,
            null,
            null,
            null,
            null,
            settingsInput);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(testInput);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    StructuredPropertyEntity prop = resolver.get(mockEnv).get();

    assertEquals(prop.getUrn(), TEST_STRUCTURED_PROPERTY_URN);

    // Validate that we called ingest
    ArgumentCaptor<List<MetadataChangeProposal>> mcpCaptor = ArgumentCaptor.forClass(List.class);
    Mockito.verify(mockEntityClient, Mockito.times(1))
        .batchIngestProposalsReturningWritten(any(), mcpCaptor.capture());

    // Validate final values in mcp
    MetadataChangeProposal proposal = mcpCaptor.getValue().get(1);
    StructuredPropertySettings settings =
        GenericRecordUtils.deserializeAspect(
            proposal.getAspect().getValue(),
            proposal.getAspect().getContentType(),
            StructuredPropertySettings.class);
    assertTrue(settings.isShowInAssetSummary());
    assertTrue(settings.isHideInAssetSummaryWhenEmpty());
  }

  @Test
  public void testShouldCorrectlySetHideInAssetSummaryWhenEmptyIfShowInAssetSummaryIsFalse()
      throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    UpdateStructuredPropertyResolver resolver =
        new UpdateStructuredPropertyResolver(mockEntityClient);

    StructuredPropertySettingsInput settingsInput = new StructuredPropertySettingsInput();
    settingsInput.setShowInAssetSummary(false);
    settingsInput.setHideInAssetSummaryWhenEmpty(true);

    final UpdateStructuredPropertyInput testInput =
        new UpdateStructuredPropertyInput(
            TEST_STRUCTURED_PROPERTY_URN,
            "New Display Name",
            "new description",
            true,
            null,
            null,
            null,
            null,
            null,
            null,
            settingsInput);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(testInput);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    StructuredPropertyEntity prop = resolver.get(mockEnv).get();

    assertEquals(prop.getUrn(), TEST_STRUCTURED_PROPERTY_URN);

    // Validate that we called ingest
    ArgumentCaptor<List<MetadataChangeProposal>> mcpCaptor = ArgumentCaptor.forClass(List.class);
    Mockito.verify(mockEntityClient, Mockito.times(1))
        .batchIngestProposalsReturningWritten(any(), mcpCaptor.capture());

    // Validate final values in mcp
    MetadataChangeProposal proposal = mcpCaptor.getValue().get(1);
    StructuredPropertySettings settings =
        GenericRecordUtils.deserializeAspect(
            proposal.getAspect().getValue(),
            proposal.getAspect().getContentType(),
            StructuredPropertySettings.class);
    assertFalse(settings.isShowInAssetSummary());
    assertFalse(settings.isHideInAssetSummaryWhenEmpty());
  }

  @Test
  public void testWrittenDefinitionWinsOverAStaleReadBack() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    StructuredPropertyDefinition writtenDefinition = createDefinition();
    writtenDefinition.setDisplayName("written display name");
    Mockito.when(
            mockEntityClient.batchIngestProposalsReturningWritten(any(), Mockito.anyCollection()))
        .thenReturn(
            Map.of(
                UrnUtils.getUrn(TEST_STRUCTURED_PROPERTY_URN),
                ReadAfterWriteTestUtils.response(
                    UrnUtils.getUrn(TEST_STRUCTURED_PROPERTY_URN),
                    Map.of(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME, writtenDefinition))));
    UpdateStructuredPropertyResolver resolver =
        new UpdateStructuredPropertyResolver(mockEntityClient);
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    StructuredPropertyEntity prop = resolver.get(mockEnv).get();

    // The read-back still serves the old display name "test".
    assertEquals(prop.getDefinition().getDisplayName(), "written display name");
  }

  @Test
  public void testCommittedUpdateWithNothingReadableFailsAsSavedButUnreadable() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    // The first read is the one the update starts from; the one after the write finds nothing.
    EntityResponse existing =
        mockEntityClient.getV2(
            null,
            Constants.STRUCTURED_PROPERTY_ENTITY_NAME,
            UrnUtils.getUrn(TEST_STRUCTURED_PROPERTY_URN),
            null);
    Mockito.when(
            mockEntityClient.getV2(
                any(),
                Mockito.eq(Constants.STRUCTURED_PROPERTY_ENTITY_NAME),
                any(),
                Mockito.eq(null)))
        .thenReturn(existing, (EntityResponse) null);
    UpdateStructuredPropertyResolver resolver =
        new UpdateStructuredPropertyResolver(mockEntityClient);
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    ReadAfterWriteTestUtils.assertSavedButUnreadable(
        expectThrows(CompletionException.class, () -> resolver.get(mockEnv).join()));
  }

  private EntityClient initMockEntityClient(boolean shouldSucceed) throws Exception {
    EntityClient client = Mockito.mock(EntityClient.class);
    EntityResponse response = new EntityResponse();
    response.setEntityName(Constants.STRUCTURED_PROPERTY_ENTITY_NAME);
    response.setUrn(UrnUtils.getUrn(TEST_STRUCTURED_PROPERTY_URN));
    final EnvelopedAspectMap aspectMap = new EnvelopedAspectMap();
    aspectMap.put(
        STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
        new EnvelopedAspect().setValue(new Aspect(createDefinition().data())));
    response.setAspects(aspectMap);
    if (shouldSucceed) {
      Mockito.when(
              client.getV2(
                  any(),
                  Mockito.eq(Constants.STRUCTURED_PROPERTY_ENTITY_NAME),
                  any(),
                  Mockito.eq(null)))
          .thenReturn(response);
    } else {
      Mockito.when(
              client.getV2(
                  any(),
                  Mockito.eq(Constants.STRUCTURED_PROPERTY_ENTITY_NAME),
                  any(),
                  Mockito.eq(null)))
          .thenThrow(new RemoteInvocationException());
    }

    return client;
  }

  private StructuredPropertyDefinition createDefinition() {
    StructuredPropertyDefinition definition = new StructuredPropertyDefinition();
    definition.setDisplayName("test");
    definition.setQualifiedName("test");
    definition.setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.string"));
    definition.setEntityTypes(new UrnArray());
    return definition;
  }
}
