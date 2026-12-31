package com.linkedin.datahub.graphql.resolvers.structuredproperties;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static com.linkedin.datahub.graphql.TestUtils.getMockDenyContext;
import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.UI_SOURCE;
import static org.mockito.ArgumentMatchers.any;
import static org.testng.Assert.*;
import static org.testng.Assert.assertFalse;

import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.CreateStructuredPropertyInput;
import com.linkedin.datahub.graphql.generated.StructuredPropertyEntity;
import com.linkedin.datahub.graphql.generated.StructuredPropertySettingsInput;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.testng.annotations.Test;

public class CreateStructuredPropertyResolverTest {
  private static final String TEST_STRUCTURED_PROPERTY_URN =
      "urn:li:structuredProperty:io.acryl.test";

  private static final CreateStructuredPropertyInput TEST_INPUT =
      new CreateStructuredPropertyInput(
          null,
          "io.acryl.test",
          "Display Name",
          "description",
          true,
          null,
          null,
          null,
          null,
          new ArrayList<>(),
          null,
          null);

  @Test
  public void testGetSuccess() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    CreateStructuredPropertyResolver resolver =
        new CreateStructuredPropertyResolver(mockEntityClient);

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
  public void testGetMismatchIdAndQualifiedName() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    CreateStructuredPropertyResolver resolver =
        new CreateStructuredPropertyResolver(mockEntityClient);

    CreateStructuredPropertyInput testInput =
        new CreateStructuredPropertyInput(
            "mismatched",
            "io.acryl.test",
            "Display Name",
            "description",
            true,
            null,
            null,
            null,
            null,
            new ArrayList<>(),
            null,
            null);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(testInput);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());

    // Validate ingest is not called
    Mockito.verify(mockEntityClient, Mockito.times(0))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  @Test
  public void testGetUnauthorized() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    CreateStructuredPropertyResolver resolver =
        new CreateStructuredPropertyResolver(mockEntityClient);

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
    CreateStructuredPropertyResolver resolver =
        new CreateStructuredPropertyResolver(mockEntityClient);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());

    // Validate that ingest was called, but that caused a failure
    Mockito.verify(mockEntityClient, Mockito.times(1))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  @Test
  public void testGetInvalidSettingsInput() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    CreateStructuredPropertyResolver resolver =
        new CreateStructuredPropertyResolver(mockEntityClient);

    // if isHidden is true, other fields should not be true
    StructuredPropertySettingsInput settingsInput = new StructuredPropertySettingsInput();
    settingsInput.setIsHidden(true);
    settingsInput.setShowAsAssetBadge(true);

    CreateStructuredPropertyInput testInput =
        new CreateStructuredPropertyInput(
            null,
            "io.acryl.test",
            "Display Name",
            "description",
            true,
            null,
            null,
            null,
            null,
            new ArrayList<>(),
            null,
            settingsInput);

    // Execute resolver
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(testInput);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    assertThrows(CompletionException.class, () -> resolver.get(mockEnv).join());

    // Validate ingest is not called
    Mockito.verify(mockEntityClient, Mockito.times(0))
        .batchIngestProposalsReturningWritten(any(), Mockito.anyCollection());
  }

  @Test
  public void testCreatePropertyDefinitionMcpHasUiSource() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    CreateStructuredPropertyResolver resolver =
        new CreateStructuredPropertyResolver(mockEntityClient);

    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    resolver.get(mockEnv).get();

    ArgumentCaptor<List<MetadataChangeProposal>> mcpCaptor = ArgumentCaptor.forClass(List.class);
    Mockito.verify(mockEntityClient, Mockito.times(1))
        .batchIngestProposalsReturningWritten(any(), mcpCaptor.capture());

    MetadataChangeProposal definitionMcp = mcpCaptor.getValue().get(0);
    assertEquals(definitionMcp.getAspectName(), STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME);
    assertEquals(definitionMcp.getSystemMetadata().getProperties().get(APP_SOURCE), UI_SOURCE);
  }

  @Test
  public void testGetSuccessWithSettings() throws Exception {
    EntityClient mockEntityClient = initMockEntityClient(true);
    CreateStructuredPropertyResolver resolver =
        new CreateStructuredPropertyResolver(mockEntityClient);

    StructuredPropertySettingsInput settingsInput = new StructuredPropertySettingsInput();
    settingsInput.setShowAsAssetBadge(true);

    CreateStructuredPropertyInput testInput =
        new CreateStructuredPropertyInput(
            null,
            "io.acryl.test",
            "Display Name",
            "description",
            true,
            null,
            null,
            null,
            null,
            new ArrayList<>(),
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
    CreateStructuredPropertyResolver resolver =
        new CreateStructuredPropertyResolver(mockEntityClient);

    StructuredPropertySettingsInput settingsInput = new StructuredPropertySettingsInput();
    settingsInput.setShowInAssetSummary(true);
    settingsInput.setHideInAssetSummaryWhenEmpty(true);

    final CreateStructuredPropertyInput testInput =
        new CreateStructuredPropertyInput(
            null,
            "io.acryl.test",
            "Display Name",
            "description",
            true,
            null,
            null,
            null,
            null,
            new ArrayList<>(),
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
    CreateStructuredPropertyResolver resolver =
        new CreateStructuredPropertyResolver(mockEntityClient);

    StructuredPropertySettingsInput settingsInput = new StructuredPropertySettingsInput();
    settingsInput.setShowInAssetSummary(false);
    settingsInput.setHideInAssetSummaryWhenEmpty(true);

    final CreateStructuredPropertyInput testInput =
        new CreateStructuredPropertyInput(
            null,
            "io.acryl.test",
            "Display Name",
            "description",
            true,
            null,
            null,
            null,
            null,
            new ArrayList<>(),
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

  private static StructuredPropertyDefinition createdDefinition() {
    return new StructuredPropertyDefinition()
        .setQualifiedName("test")
        .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.string"))
        .setEntityTypes(new UrnArray());
  }

  @Test
  public void testResponseUsesTheCommittedDefinitionWhenTheReadBackIsEmpty() throws Exception {
    EntityClient mockEntityClient = Mockito.mock(EntityClient.class);
    Mockito.when(
            mockEntityClient.batchIngestProposalsReturningWritten(any(), Mockito.anyCollection()))
        .thenReturn(
            Map.of(
                UrnUtils.getUrn(TEST_STRUCTURED_PROPERTY_URN),
                ReadAfterWriteTestUtils.response(
                    UrnUtils.getUrn(TEST_STRUCTURED_PROPERTY_URN),
                    Map.of(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME, createdDefinition()))));
    CreateStructuredPropertyResolver resolver =
        new CreateStructuredPropertyResolver(mockEntityClient);
    QueryContext mockContext = getMockAllowContext();
    DataFetchingEnvironment mockEnv = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(mockEnv.getArgument(Mockito.eq("input"))).thenReturn(TEST_INPUT);
    Mockito.when(mockEnv.getContext()).thenReturn(mockContext);

    StructuredPropertyEntity prop = resolver.get(mockEnv).get();

    assertEquals(prop.getUrn(), TEST_STRUCTURED_PROPERTY_URN);
    assertEquals(prop.getDefinition().getQualifiedName(), createdDefinition().getQualifiedName());
  }

  @Test
  public void testCommittedCreateWithNothingReadableFailsAsSavedButUnreadable() throws Exception {
    EntityClient mockEntityClient = Mockito.mock(EntityClient.class);
    CreateStructuredPropertyResolver resolver =
        new CreateStructuredPropertyResolver(mockEntityClient);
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
    response.setAspects(new EnvelopedAspectMap());
    response
        .getAspects()
        .put(
            STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
            new EnvelopedAspect().setValue(new Aspect(createdDefinition().data())));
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
}
