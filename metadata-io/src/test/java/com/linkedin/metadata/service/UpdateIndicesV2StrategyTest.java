package com.linkedin.metadata.service;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.search.elasticsearch.ElasticSearchService;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.StructuredPropertyMappingCache;
import com.linkedin.metadata.search.elasticsearch.index.entity.v2.V2MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexConfig;
import com.linkedin.metadata.search.transformer.SearchDocumentTransformer;
import com.linkedin.metadata.systemmetadata.SystemMetadataService;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.structured.StructuredPropertyDefinition;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class UpdateIndicesV2StrategyTest {

  @Mock private EntityIndexVersionConfiguration v2Config;
  @Mock private ElasticSearchService elasticSearchService;
  @Mock private SearchDocumentTransformer searchDocumentTransformer;
  @Mock private TimeseriesAspectService timeseriesAspectService;
  @Mock private SystemMetadataService systemMetadataService;
  @Mock private MCLItem mockEvent;
  @Mock private EntitySpec mockEntitySpec;
  @Mock private AspectSpec mockAspectSpec;
  @Mock private RecordTemplate mockAspect;
  @Mock private RecordTemplate mockPreviousAspect;
  @Mock private SystemMetadata mockSystemMetadata;
  @Mock private AuditStamp mockAuditStamp;
  // A real node: the strategy copies it to build the base-index document.
  private ObjectNode testSearchDocument;
  @Mock private ObjectNode mockPreviousSearchDocument;
  @Mock private StructuredPropertyDefinition mockStructuredProperty;
  @Mock private V2MappingsBuilder mockMappingsBuilder;

  private OperationContext operationContext;
  private UpdateIndicesV2Strategy strategy;
  private Urn testUrn;

  @BeforeMethod
  public void setup() {
    MockitoAnnotations.openMocks(this);
    operationContext = TestOperationContexts.systemContextNoSearchAuthorization();
    testUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hdfs,SampleHdfsDataset,PROD)");
    testSearchDocument = JsonNodeFactory.instance.objectNode();
    testSearchDocument.put("urn", testUrn.toString());
    testSearchDocument.put("name", "SampleHdfsDataset");

    // Setup default mocks
    when(v2Config.isEnabled()).thenReturn(true);
    when(mockEvent.getUrn()).thenReturn(testUrn);
    when(mockEvent.getEntitySpec()).thenReturn(mockEntitySpec);
    when(mockEvent.getAspectSpec()).thenReturn(mockAspectSpec);
    when(mockEvent.getRecordTemplate()).thenReturn(mockAspect);
    when(mockEvent.getPreviousRecordTemplate()).thenReturn(mockPreviousAspect);
    when(mockEvent.getSystemMetadata()).thenReturn(mockSystemMetadata);
    when(mockEvent.getAuditStamp()).thenReturn(mockAuditStamp);
    when(mockEvent.getChangeType()).thenReturn(ChangeType.UPSERT);
    MetadataChangeLog mockMcl = mock(MetadataChangeLog.class);
    when(mockMcl.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(mockEvent.getMetadataChangeLog()).thenReturn(mockMcl);
    when(mockEvent.getAspectName()).thenReturn("datasetProperties");
    when(mockEntitySpec.getName()).thenReturn("dataset");
    when(mockEntitySpec.getKeyAspectName()).thenReturn("datasetKey");
    when(mockAspectSpec.getName()).thenReturn("datasetProperties");
    when(mockAspectSpec.isTimeseries()).thenReturn(false);

    // Setup RecordTemplate mocks
    DataMap mockDataMap = mock(DataMap.class);
    when(mockDataMap.containsKey(any())).thenReturn(false);
    when(mockAspect.data()).thenReturn(mockDataMap);
    when(mockPreviousAspect.data()).thenReturn(mockDataMap);

    // Setup StructuredPropertyDefinition mock
    com.linkedin.common.UrnArray mockUrnArray = mock(com.linkedin.common.UrnArray.class);
    when(mockUrnArray.contains(any())).thenReturn(false);
    when(mockStructuredProperty.getEntityTypes()).thenReturn(mockUrnArray);

    strategy =
        new UpdateIndicesV2Strategy(
            v2Config,
            elasticSearchService,
            searchDocumentTransformer,
            timeseriesAspectService,
            "MD5",
            null, // No semantic search config for basic tests
            mock(IndexConvention.class),
            true,
            mockMappingsBuilder,
            null);
  }

  @Test
  public void testIsEnabled() {
    // Test when enabled
    when(v2Config.isEnabled()).thenReturn(true);
    assertTrue(strategy.isEnabled());

    // Test when disabled
    when(v2Config.isEnabled()).thenReturn(false);
    assertFalse(strategy.isEnabled());
  }

  @Test
  public void testIsEnabledFollowsTheLiveConfigObject() {
    EntityIndexVersionConfiguration live = new EntityIndexVersionConfiguration();
    live.setEnabled(false);
    UpdateIndicesV2Strategy liveStrategy =
        new UpdateIndicesV2Strategy(
            live,
            elasticSearchService,
            searchDocumentTransformer,
            timeseriesAspectService,
            "MD5",
            null,
            mock(IndexConvention.class),
            true,
            mockMappingsBuilder,
            null);

    assertFalse(liveStrategy.isEnabled());
    live.setEnabled(true);
    assertTrue(liveStrategy.isEnabled());
  }

  @Test
  public void testUpdateSearchIndices_Success() throws Exception {
    // Setup mocks
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false), // Use eq(false) instead of anyBoolean()
            any(AuditStamp.class)))
        .thenReturn(Optional.of(testSearchDocument));

    // Mock the withSystemCreated method behavior by ensuring the document is not empty

    // Mock the previous search document to be different to avoid diff mode skip
    ObjectNode mockPreviousSearchDocument = mock(ObjectNode.class);
    when(mockPreviousSearchDocument.toString()).thenReturn("{\"previous\": \"document\"}");
    when(searchDocumentTransformer.transformAspect(
            eq(operationContext),
            eq(testUrn),
            eq(mockPreviousAspect),
            eq(mockAspectSpec),
            eq(false),
            eq(mockAuditStamp)))
        .thenReturn(Optional.of(mockPreviousSearchDocument));

    // Execute
    strategy.updateSearchIndices(operationContext, Collections.singletonList(mockEvent));

    // Verify
    verify(searchDocumentTransformer)
        .transformAspect(
            eq(operationContext),
            eq(testUrn),
            eq(mockAspect),
            eq(mockAspectSpec),
            eq(false),
            eq(mockAuditStamp));
    verify(elasticSearchService)
        .upsertDocument(eq(operationContext), eq("dataset"), anyString(), anyString());
  }

  @Test
  public void testUpdateSearchIndices_CallsAppendRunIdWhenRunIdPresent() throws Exception {
    when(mockSystemMetadata.hasRunId()).thenReturn(true);
    when(mockSystemMetadata.getRunId()).thenReturn("run-123");
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(testSearchDocument));

    ObjectNode mockPreviousSearchDocument = mock(ObjectNode.class);
    when(mockPreviousSearchDocument.toString()).thenReturn("{\"previous\": \"document\"}");
    when(searchDocumentTransformer.transformAspect(
            eq(operationContext),
            eq(testUrn),
            eq(mockPreviousAspect),
            eq(mockAspectSpec),
            eq(false),
            eq(mockAuditStamp)))
        .thenReturn(Optional.of(mockPreviousSearchDocument));

    strategy.updateSearchIndices(operationContext, Collections.singletonList(mockEvent));

    verify(elasticSearchService)
        .upsertDocument(eq(operationContext), eq("dataset"), anyString(), anyString());
    verify(elasticSearchService).appendRunId(eq(operationContext), eq(testUrn), eq("run-123"));
  }

  @Test
  public void testUpdateSearchIndices_EmptySearchDocument() throws Exception {
    // Setup mocks - return empty search document
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            anyBoolean(),
            any(AuditStamp.class)))
        .thenReturn(Optional.empty());

    // Execute
    strategy.updateSearchIndices(operationContext, Collections.singletonList(mockEvent));

    // Verify - should not call upsertDocument
    verify(elasticSearchService, never())
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString());
  }

  @Test
  public void testUpdateSearchIndices_WithForceIndexing() throws Exception {
    // Setup mocks with FORCE_INDEXING
    StringMap properties = new StringMap();
    properties.put("FORCE_INDEXING", "true");
    when(mockSystemMetadata.getProperties()).thenReturn(properties);
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            anyBoolean(),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(testSearchDocument));

    // Execute
    strategy.updateSearchIndices(operationContext, Collections.singletonList(mockEvent));

    // Verify - should call upsertDocument even with same content due to FORCE_INDEXING
    verify(elasticSearchService)
        .upsertDocument(eq(operationContext), eq("dataset"), anyString(), anyString());
  }

  @Test
  public void testUpdateSearchIndices_TransformException() throws Exception {
    // Setup mocks to throw exception
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            anyBoolean(),
            any(AuditStamp.class)))
        .thenThrow(new RuntimeException("Transform error"));

    // Execute
    strategy.updateSearchIndices(operationContext, Collections.singletonList(mockEvent));

    // Verify - should not call upsertDocument due to exception
    verify(elasticSearchService, never())
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString());
  }

  @Test
  public void testUpdateTimeseriesFields_NonTimeseriesAspect() throws Exception {
    // Setup mocks - non-timeseries aspect
    when(mockAspectSpec.isTimeseries()).thenReturn(false);

    // Execute
    strategy.updateTimeseriesFields(operationContext, Collections.singletonList(mockEvent));

    // Verify timeseries aspect service was not called
    verify(timeseriesAspectService, never())
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString(), any());
  }

  @Test
  public void testDeleteSearchData_KeyAspect() throws Exception {
    // Execute with isKeyAspect = true
    strategy.deleteSearchData(
        operationContext,
        testUrn,
        "dataset",
        mockAspectSpec,
        mockAspect,
        true, // isKeyAspect
        mockAuditStamp);

    // Verify deleteDocument was called
    verify(elasticSearchService).deleteDocument(eq(operationContext), eq("dataset"), anyString());
    verify(elasticSearchService, never())
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString());
  }

  @Test
  public void testDeleteSearchData_NonKeyAspect() throws Exception {
    // Setup mocks
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            anyBoolean(),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(testSearchDocument));

    // Execute
    strategy.deleteSearchData(
        operationContext,
        testUrn,
        "dataset",
        mockAspectSpec,
        mockAspect,
        false, // isKeyAspect
        mockAuditStamp);

    // Verify upsertDocument was called (not deleteDocument)
    verify(elasticSearchService, never())
        .deleteDocument(any(OperationContext.class), anyString(), anyString());
    verify(elasticSearchService)
        .upsertDocument(eq(operationContext), eq("dataset"), anyString(), anyString());
  }

  @Test
  public void testDeleteSearchData_EmptySearchDocument() throws Exception {
    // Setup mocks - return empty search document
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            anyBoolean(),
            any(AuditStamp.class)))
        .thenReturn(Optional.empty());

    // Execute
    strategy.deleteSearchData(
        operationContext,
        testUrn,
        "dataset",
        mockAspectSpec,
        mockAspect,
        false, // isKeyAspect
        mockAuditStamp);

    // Verify - should not call any elasticsearch operations
    verify(elasticSearchService, never())
        .deleteDocument(any(OperationContext.class), anyString(), anyString());
    verify(elasticSearchService, never())
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString());
  }

  @Test
  public void testUpdateIndexMappings_NonStructuredProperty() throws Exception {
    // Setup mocks for non-structured property
    when(mockEntitySpec.getName()).thenReturn("dataset");
    when(mockAspectSpec.getName()).thenReturn("datasetProperties");

    // Execute
    strategy.updateIndexMappings(
        operationContext, testUrn, mockEntitySpec, mockAspectSpec, mockAspect, null);

    // Verify elasticsearch service was not called
    verify(elasticSearchService, never())
        .buildReindexConfigsWithNewStructProp(
            any(OperationContext.class), any(Urn.class), any(StructuredPropertyDefinition.class));
  }

  @Test
  public void testUpdateIndexMappings_OneIndexFailureDoesNotAbortRemaining() throws Exception {
    // A property declaring multiple entity types produces one mapping update per entity index.
    // A failure applying the first index's mapping must not prevent the remaining indexes'
    // mapping updates (their values would otherwise stay unindexed under dynamic:false).
    AspectSpec spdSpec = mock(AspectSpec.class);
    when(spdSpec.getName()).thenReturn(Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME);
    EntitySpec spEntitySpec = mock(EntitySpec.class);
    when(spEntitySpec.getName()).thenReturn(Constants.STRUCTURED_PROPERTY_ENTITY_NAME);

    StructuredPropertyDefinition def =
        new StructuredPropertyDefinition()
            .setVersion("00000000000001")
            .setQualifiedName("multiTypeProp")
            .setEntityTypes(
                new UrnArray(
                    UrnUtils.getUrn("urn:li:entityType:datahub.dataset"),
                    UrnUtils.getUrn("urn:li:entityType:datahub.chart")))
            .setValueType(UrnUtils.getUrn("urn:li:logicalType:STRING"));

    ReindexConfig failing = mock(ReindexConfig.class);
    when(failing.name()).thenReturn("datasetindex_v2");
    ReindexConfig succeeding = mock(ReindexConfig.class);
    when(succeeding.name()).thenReturn("chartindex_v2");
    when(elasticSearchService.buildReindexConfigsWithNewStructProp(
            any(OperationContext.class), any(Urn.class), any(StructuredPropertyDefinition.class)))
        .thenReturn(List.of(failing, succeeding));

    ESIndexBuilder mockIndexBuilder = mock(ESIndexBuilder.class);
    when(elasticSearchService.getIndexBuilder()).thenReturn(mockIndexBuilder);
    when(elasticSearchService.getIndexBuilder(anyString())).thenReturn(mockIndexBuilder);
    doThrow(new IOException("index unavailable"))
        .when(mockIndexBuilder)
        .applyMappings(any(OperationContext.class), eq(failing), eq(false));

    strategy.updateIndexMappings(operationContext, testUrn, spEntitySpec, spdSpec, def, null);

    // The second index's mapping update must still have been applied.
    verify(mockIndexBuilder).applyMappings(any(OperationContext.class), eq(succeeding), eq(false));
  }

  @Test
  public void testGetIndexMappings() {
    // Execute
    Collection<MappingsBuilder.IndexMapping> mappings = strategy.getIndexMappings(operationContext);

    // Verify - should return mappings from LegacyMappingsBuilder
    assertTrue(mappings instanceof Collection);
    // Note: The actual content depends on the LegacyMappingsBuilder implementation
  }

  @Test
  public void testGetIndexMappingsWithNewStructuredProperty() {
    // Execute
    Collection<MappingsBuilder.IndexMapping> mappings =
        strategy.getIndexMappingsWithNewStructuredProperty(
            operationContext, testUrn, mockStructuredProperty);

    // Verify - should return mappings from LegacyMappingsBuilder
    assertTrue(mappings instanceof Collection);
    // Note: The actual content depends on the LegacyMappingsBuilder implementation
  }

  // ==================== Semantic Search Dual-Write Tests ====================

  @Test
  public void testShouldWriteToSemanticIndex_SemanticSearchDisabled() {
    // Strategy created without semantic config should not write to semantic index
    assertFalse(strategy.shouldWriteToSemanticIndex(operationContext, "dataset"));
  }

  @Test
  public void testShouldWriteToSemanticIndex_SemanticSearchNotEnabled() {
    // Setup: Create semantic config with enabled=false
    SemanticSearchConfiguration semanticConfig = mock(SemanticSearchConfiguration.class);
    when(semanticConfig.isEnabled()).thenReturn(false);
    IndexConvention indexConvention = mock(IndexConvention.class);

    UpdateIndicesV2Strategy strategyWithDisabledSemantic =
        new UpdateIndicesV2Strategy(
            v2Config,
            elasticSearchService,
            searchDocumentTransformer,
            timeseriesAspectService,
            "MD5",
            semanticConfig,
            indexConvention,
            false,
            mockMappingsBuilder,
            null);

    // Verify: Should not write to semantic index when not enabled
    assertFalse(
        strategyWithDisabledSemantic.shouldWriteToSemanticIndex(operationContext, "dataset"));
  }

  @Test
  public void testShouldWriteToSemanticIndex_EntityNotInEnabledList() {
    // Setup: Create semantic config with enabled=true but entity not in list
    SemanticSearchConfiguration semanticConfig = mock(SemanticSearchConfiguration.class);
    when(semanticConfig.isEnabled()).thenReturn(true);
    when(semanticConfig.getEnabledEntities()).thenReturn(Set.of("document")); // Only document
    IndexConvention indexConvention = mock(IndexConvention.class);

    UpdateIndicesV2Strategy strategyWithLimitedEntities =
        new UpdateIndicesV2Strategy(
            v2Config,
            elasticSearchService,
            searchDocumentTransformer,
            timeseriesAspectService,
            "MD5",
            semanticConfig,
            indexConvention,
            false,
            mockMappingsBuilder,
            null);

    // Verify: Should not write to semantic index for dataset (not in enabled list)
    assertFalse(
        strategyWithLimitedEntities.shouldWriteToSemanticIndex(operationContext, "dataset"));
  }

  @Test
  public void testShouldWriteToSemanticIndex_IndexDoesNotExist() {
    // Setup: Semantic config enabled, entity in list, but index doesn't exist
    SemanticSearchConfiguration semanticConfig = mock(SemanticSearchConfiguration.class);
    when(semanticConfig.isEnabled()).thenReturn(true);
    when(semanticConfig.getEnabledEntities()).thenReturn(Set.of("dataset"));
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.getEntityIndexNameSemantic(operationContext, "dataset"))
        .thenReturn("datasetindex_v2_semantic");
    when(elasticSearchService.indexExists(
            any(OperationContext.class), eq("datasetindex_v2_semantic")))
        .thenReturn(false);

    UpdateIndicesV2Strategy strategyWithMissingIndex =
        new UpdateIndicesV2Strategy(
            v2Config,
            elasticSearchService,
            searchDocumentTransformer,
            timeseriesAspectService,
            "MD5",
            semanticConfig,
            indexConvention,
            false,
            mockMappingsBuilder,
            null);

    // Verify: Should not write to semantic index when index doesn't exist
    assertFalse(strategyWithMissingIndex.shouldWriteToSemanticIndex(operationContext, "dataset"));
  }

  @Test
  public void testShouldWriteToSemanticIndex_AllConditionsMet() {
    // Setup: All conditions met
    SemanticSearchConfiguration semanticConfig = mock(SemanticSearchConfiguration.class);
    when(semanticConfig.isEnabled()).thenReturn(true);
    when(semanticConfig.getEnabledEntities()).thenReturn(Set.of("dataset"));
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.getEntityIndexNameSemantic(operationContext, "dataset"))
        .thenReturn("datasetindex_v2_semantic");
    when(elasticSearchService.indexExists(
            any(OperationContext.class), eq("datasetindex_v2_semantic")))
        .thenReturn(true);

    UpdateIndicesV2Strategy strategyWithAllConditions =
        new UpdateIndicesV2Strategy(
            v2Config,
            elasticSearchService,
            searchDocumentTransformer,
            timeseriesAspectService,
            "MD5",
            semanticConfig,
            indexConvention,
            false,
            mockMappingsBuilder,
            null);

    // Verify: Should write to semantic index when all conditions are met
    assertTrue(strategyWithAllConditions.shouldWriteToSemanticIndex(operationContext, "dataset"));
  }

  @Test
  public void testShouldWriteToSemanticIndex_CachesIndexExistsResult() {
    // Setup: All conditions met
    SemanticSearchConfiguration semanticConfig = mock(SemanticSearchConfiguration.class);
    when(semanticConfig.isEnabled()).thenReturn(true);
    when(semanticConfig.getEnabledEntities()).thenReturn(Set.of("dataset"));
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.getEntityIndexNameSemantic(operationContext, "dataset"))
        .thenReturn("datasetindex_v2_semantic");
    when(elasticSearchService.indexExists(
            any(OperationContext.class), eq("datasetindex_v2_semantic")))
        .thenReturn(true);

    UpdateIndicesV2Strategy strategyWithCaching =
        new UpdateIndicesV2Strategy(
            v2Config,
            elasticSearchService,
            searchDocumentTransformer,
            timeseriesAspectService,
            "MD5",
            semanticConfig,
            indexConvention,
            false,
            mockMappingsBuilder,
            null);

    // Call shouldWriteToSemanticIndex multiple times
    assertTrue(strategyWithCaching.shouldWriteToSemanticIndex(operationContext, "dataset"));
    assertTrue(strategyWithCaching.shouldWriteToSemanticIndex(operationContext, "dataset"));
    assertTrue(strategyWithCaching.shouldWriteToSemanticIndex(operationContext, "dataset"));

    // Verify: indexExists should only be called once due to caching
    verify(elasticSearchService, times(1))
        .indexExists(any(OperationContext.class), eq("datasetindex_v2_semantic"));
  }

  @Test
  public void testUpdateSearchIndices_DualWriteToSemanticIndex() throws Exception {
    // Setup: Create strategy with semantic search enabled
    SemanticSearchConfiguration semanticConfig = mock(SemanticSearchConfiguration.class);
    when(semanticConfig.isEnabled()).thenReturn(true);
    when(semanticConfig.getEnabledEntities()).thenReturn(Set.of("dataset"));
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.getEntityIndexNameSemantic(operationContext, "dataset"))
        .thenReturn("datasetindex_v2_semantic");
    when(elasticSearchService.indexExists(
            any(OperationContext.class), eq("datasetindex_v2_semantic")))
        .thenReturn(true);

    UpdateIndicesV2Strategy strategyWithSemantic =
        new UpdateIndicesV2Strategy(
            v2Config,
            elasticSearchService,
            searchDocumentTransformer,
            timeseriesAspectService,
            "MD5",
            semanticConfig,
            indexConvention,
            false,
            mockMappingsBuilder,
            null);

    // Setup mocks for document transformation
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(testSearchDocument));

    // Mock the previous search document to be different to avoid diff mode skip
    ObjectNode mockPreviousDoc = mock(ObjectNode.class);
    when(mockPreviousDoc.toString()).thenReturn("{\"previous\": \"document\"}");
    when(searchDocumentTransformer.transformAspect(
            eq(operationContext),
            eq(testUrn),
            eq(mockPreviousAspect),
            eq(mockAspectSpec),
            eq(false),
            eq(mockAuditStamp)))
        .thenReturn(Optional.of(mockPreviousDoc));

    // Execute
    strategyWithSemantic.updateSearchIndices(
        operationContext, Collections.singletonList(mockEvent));

    // Verify: Both V2 and semantic index should be written to
    verify(elasticSearchService)
        .upsertDocument(eq(operationContext), eq("dataset"), anyString(), anyString());
    verify(elasticSearchService)
        .upsertDocumentByIndexName(
            eq(operationContext), eq("datasetindex_v2_semantic"), anyString(), anyString());
  }

  @Test
  public void testUpdateSearchIndices_NoSemanticWriteWhenDisabled() throws Exception {
    // Use the default strategy without semantic search
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(testSearchDocument));

    // Mock the previous search document to be different
    ObjectNode mockPreviousDoc = mock(ObjectNode.class);
    when(mockPreviousDoc.toString()).thenReturn("{\"previous\": \"document\"}");
    when(searchDocumentTransformer.transformAspect(
            eq(operationContext),
            eq(testUrn),
            eq(mockPreviousAspect),
            eq(mockAspectSpec),
            eq(false),
            eq(mockAuditStamp)))
        .thenReturn(Optional.of(mockPreviousDoc));

    // Execute
    strategy.updateSearchIndices(operationContext, Collections.singletonList(mockEvent));

    // Verify: Only V2 index should be written to (no semantic write)
    verify(elasticSearchService)
        .upsertDocument(eq(operationContext), eq("dataset"), anyString(), anyString());
    verify(elasticSearchService, never())
        .upsertDocumentByIndexName(
            any(OperationContext.class), anyString(), anyString(), anyString());
  }

  @Test
  public void testDeleteSearchData_DualDeleteFromSemanticIndex() throws Exception {
    // Setup: Create strategy with semantic search enabled
    SemanticSearchConfiguration semanticConfig = mock(SemanticSearchConfiguration.class);
    when(semanticConfig.isEnabled()).thenReturn(true);
    when(semanticConfig.getEnabledEntities()).thenReturn(Set.of("dataset"));
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.getEntityIndexNameSemantic(operationContext, "dataset"))
        .thenReturn("datasetindex_v2_semantic");
    when(elasticSearchService.indexExists(
            any(OperationContext.class), eq("datasetindex_v2_semantic")))
        .thenReturn(true);

    UpdateIndicesV2Strategy strategyWithSemantic =
        new UpdateIndicesV2Strategy(
            v2Config,
            elasticSearchService,
            searchDocumentTransformer,
            timeseriesAspectService,
            "MD5",
            semanticConfig,
            indexConvention,
            false,
            mockMappingsBuilder,
            null);

    // Execute with isKeyAspect = true (full delete)
    strategyWithSemantic.deleteSearchData(
        operationContext,
        testUrn,
        "dataset",
        mockAspectSpec,
        mockAspect,
        true, // isKeyAspect
        mockAuditStamp);

    // Verify: Both V2 and semantic index should have documents deleted
    verify(elasticSearchService).deleteDocument(eq(operationContext), eq("dataset"), anyString());
    verify(elasticSearchService)
        .deleteDocumentByIndexName(
            eq(operationContext), eq("datasetindex_v2_semantic"), anyString());
  }

  @Test
  public void testDeleteSearchData_NonKeyAspectDualWritesSemanticIndex() throws Exception {
    // Setup: Create strategy with semantic search enabled
    SemanticSearchConfiguration semanticConfig = mock(SemanticSearchConfiguration.class);
    when(semanticConfig.isEnabled()).thenReturn(true);
    when(semanticConfig.getEnabledEntities()).thenReturn(Set.of("dataset"));
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.getEntityIndexNameSemantic(operationContext, "dataset"))
        .thenReturn("datasetindex_v2_semantic");
    when(elasticSearchService.indexExists(
            any(OperationContext.class), eq("datasetindex_v2_semantic")))
        .thenReturn(true);

    UpdateIndicesV2Strategy strategyWithSemantic =
        new UpdateIndicesV2Strategy(
            v2Config,
            elasticSearchService,
            searchDocumentTransformer,
            timeseriesAspectService,
            "MD5",
            semanticConfig,
            indexConvention,
            false,
            mockMappingsBuilder,
            null);

    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(true),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(semanticTextDeleteDocument()));

    // Execute with isKeyAspect = false (single-aspect delete)
    strategyWithSemantic.deleteSearchData(
        operationContext,
        testUrn,
        "dataset",
        mockAspectSpec,
        mockAspect,
        false, // isKeyAspect
        mockAuditStamp);

    // Verify: the delete-shaped document must reach BOTH indices. Deleting a semantic
    // aspect (semanticText override, semanticContent embeddings) has to clear/restamp
    // the semantic index too, not just the base V2 index.
    verify(elasticSearchService)
        .upsertDocument(eq(operationContext), eq("dataset"), anyString(), anyString());
    verify(elasticSearchService)
        .upsertDocumentByIndexName(
            eq(operationContext), eq("datasetindex_v2_semantic"), anyString(), anyString());
  }

  // ==================== base index never holds semantic-only fields ====================

  @Test
  public void testUpsertKeepsEmbeddingsOutOfTheBaseIndexAndInTheSidecar() throws Exception {
    stubTransform(semanticDocument(true));
    when(elasticSearchService.indexExists(any(), eq("datasetindex_v2_semantic"))).thenReturn(true);

    semanticStrategy().updateSearchIndicesForEvent(operationContext, mockEvent, null);

    JsonNode v2 = writtenV2Document();
    JsonNode semantic = writtenSemanticDocument();
    assertEquals(v2.get("name").asText(), "SampleHdfsDataset");
    assertFalse(v2.has("embeddings"));
    assertFalse(v2.has("skipReason"));
    assertFalse(v2.has("skippedAt"));
    assertTrue(semantic.has("embeddings"));
    assertEquals(semantic.get("name").asText(), "SampleHdfsDataset");
  }

  @Test
  public void testSemanticOnlyUpsertSkipsTheBaseIndexAndWritesTheSidecar() throws Exception {
    stubTransform(semanticDocument(false));
    when(elasticSearchService.indexExists(any(), eq("datasetindex_v2_semantic"))).thenReturn(true);

    semanticStrategy().updateSearchIndicesForEvent(operationContext, mockEvent, null);

    verify(elasticSearchService, never())
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString());
    assertTrue(writtenSemanticDocument().has("embeddings"));
  }

  @Test
  public void testSemanticContentDeleteSkipsTheBaseIndexAndClearsTheSidecar() throws Exception {
    ObjectNode deleteDocument = JsonNodeFactory.instance.objectNode();
    deleteDocument.put("urn", testUrn.toString());
    deleteDocument.putNull("embeddings");
    deleteDocument.putNull("skipReason");
    deleteDocument.putNull("skippedAt");
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(),
            any(AspectSpec.class),
            eq(true),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(deleteDocument));
    when(elasticSearchService.indexExists(any(), eq("datasetindex_v2_semantic"))).thenReturn(true);

    semanticStrategy()
        .deleteSearchData(
            operationContext, testUrn, "dataset", mockAspectSpec, null, false, mockAuditStamp);

    verify(elasticSearchService, never())
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString());
    assertTrue(writtenSemanticDocument().get("embeddings").isNull());
  }

  // ==================== processBatch coalescing tests ====================

  private MCLItem makeEvent(
      String aspectName,
      AspectSpec aspectSpec,
      RecordTemplate aspect,
      RecordTemplate previousAspect,
      String runId,
      ChangeType changeType) {
    MCLItem event = mock(MCLItem.class);
    when(event.getUrn()).thenReturn(testUrn);
    when(event.getAspectSpec()).thenReturn(aspectSpec);
    when(event.getAspectName()).thenReturn(aspectName);
    when(event.getEntitySpec()).thenReturn(mockEntitySpec);
    when(event.getRecordTemplate()).thenReturn(aspect);
    when(event.getPreviousRecordTemplate()).thenReturn(previousAspect);
    when(event.getAuditStamp()).thenReturn(mockAuditStamp);
    when(event.getChangeType()).thenReturn(changeType);

    SystemMetadata sm = mock(SystemMetadata.class);
    if (runId != null) {
      when(sm.hasRunId()).thenReturn(true);
      when(sm.getRunId()).thenReturn(runId);
    }
    when(event.getSystemMetadata()).thenReturn(sm);

    MetadataChangeLog mcl = mock(MetadataChangeLog.class);
    when(mcl.getChangeType()).thenReturn(changeType);
    when(event.getMetadataChangeLog()).thenReturn(mcl);
    return event;
  }

  private Map<Urn, List<MCLItem>> groupedFor(List<MCLItem> events) {
    Map<Urn, List<MCLItem>> grouped = new LinkedHashMap<>();
    grouped.put(testUrn, events);
    return grouped;
  }

  @Test
  public void testProcessBatch_CoalesceSameUrnSameAspect_OnlyLatestUpserted() throws Exception {
    AspectSpec ownershipSpec = mock(AspectSpec.class);
    when(ownershipSpec.getName()).thenReturn("ownership");
    when(ownershipSpec.isTimeseries()).thenReturn(false);

    RecordTemplate aspectA = mock(RecordTemplate.class);
    RecordTemplate aspectB = mock(RecordTemplate.class);

    MCLItem first =
        makeEvent("ownership", ownershipSpec, aspectA, null, "run-1", ChangeType.UPSERT);
    MCLItem second =
        makeEvent("ownership", ownershipSpec, aspectB, aspectA, "run-1", ChangeType.UPSERT);

    ObjectNode survivorDoc = JsonNodeFactory.instance.objectNode();
    survivorDoc.put("v", 2);
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(survivorDoc));

    strategy.processBatch(operationContext, groupedFor(List.of(first, second)), false);

    verify(searchDocumentTransformer)
        .transformAspect(
            any(OperationContext.class),
            eq(testUrn),
            eq(aspectB),
            eq(ownershipSpec),
            eq(false),
            any(AuditStamp.class));
    verify(searchDocumentTransformer, never())
        .transformAspect(
            any(OperationContext.class),
            eq(testUrn),
            eq(aspectA),
            eq(ownershipSpec),
            eq(false),
            any(AuditStamp.class));
    verify(elasticSearchService, times(1))
        .upsertDocument(eq(operationContext), eq("dataset"), anyString(), anyString());
  }

  @Test
  public void testProcessBatch_CoalesceSameUrnDifferentAspects_BothProcessed() throws Exception {
    AspectSpec ownershipSpec = mock(AspectSpec.class);
    when(ownershipSpec.getName()).thenReturn("ownership");
    when(ownershipSpec.isTimeseries()).thenReturn(false);
    AspectSpec tagsSpec = mock(AspectSpec.class);
    when(tagsSpec.getName()).thenReturn("globalTags");
    when(tagsSpec.isTimeseries()).thenReturn(false);

    RecordTemplate ownershipAspect = mock(RecordTemplate.class);
    RecordTemplate tagsAspect = mock(RecordTemplate.class);

    MCLItem ownershipEvent =
        makeEvent("ownership", ownershipSpec, ownershipAspect, null, "run-1", ChangeType.UPSERT);
    MCLItem tagsEvent =
        makeEvent("globalTags", tagsSpec, tagsAspect, null, "run-1", ChangeType.UPSERT);

    ObjectNode doc = JsonNodeFactory.instance.objectNode();
    doc.put("k", 1);
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(doc));

    strategy.processBatch(operationContext, groupedFor(List.of(ownershipEvent, tagsEvent)), false);

    verify(elasticSearchService, times(2))
        .upsertDocument(eq(operationContext), eq("dataset"), anyString(), anyString());
  }

  @Test
  public void testProcessBatch_TimeseriesNotCoalesced() throws Exception {
    AspectSpec tsSpec = mock(AspectSpec.class);
    when(tsSpec.getName()).thenReturn("datasetProfile");
    when(tsSpec.isTimeseries()).thenReturn(true);
    when(tsSpec.getTimeseriesFieldSpecs()).thenReturn(Collections.emptyList());
    when(tsSpec.getTimeseriesFieldCollectionSpecs()).thenReturn(Collections.emptyList());

    DataMap data1 = new DataMap();
    data1.put("timestampMillis", 1L);
    DataMap data2 = new DataMap();
    data2.put("timestampMillis", 2L);
    RecordTemplate ts1 = mock(RecordTemplate.class);
    RecordTemplate ts2 = mock(RecordTemplate.class);
    when(ts1.data()).thenReturn(data1);
    when(ts2.data()).thenReturn(data2);

    MCLItem first = makeEvent("datasetProfile", tsSpec, ts1, null, "run-1", ChangeType.UPSERT);
    MCLItem second = makeEvent("datasetProfile", tsSpec, ts2, null, "run-1", ChangeType.UPSERT);

    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.empty());

    strategy.processBatch(operationContext, groupedFor(List.of(first, second)), false);

    verify(searchDocumentTransformer)
        .transformAspect(
            any(OperationContext.class),
            eq(testUrn),
            eq(ts1),
            eq(tsSpec),
            eq(false),
            any(AuditStamp.class));
    verify(searchDocumentTransformer)
        .transformAspect(
            any(OperationContext.class),
            eq(testUrn),
            eq(ts2),
            eq(tsSpec),
            eq(false),
            any(AuditStamp.class));
    verify(timeseriesAspectService, times(2))
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString(), any());
  }

  @Test
  public void testProcessBatch_UnindexableTimeseriesEventDoesNotDropRestOfBatch() throws Exception {
    AspectSpec tsSpec = mock(AspectSpec.class);
    when(tsSpec.getName()).thenReturn("assertionRunEvent");
    when(tsSpec.isTimeseries()).thenReturn(true);
    when(tsSpec.getTimeseriesFieldSpecs()).thenReturn(Collections.emptyList());
    when(tsSpec.getTimeseriesFieldCollectionSpecs()).thenReturn(Collections.emptyList());
    AspectSpec ownershipSpec = mock(AspectSpec.class);
    when(ownershipSpec.getName()).thenReturn("ownership");
    when(ownershipSpec.isTimeseries()).thenReturn(false);

    // The transformer rejects a partitionSpec that sets both partition and timePartition.
    DataMap bothPartitions = new DataMap();
    bothPartitions.put("partition", "FULL_TABLE_SNAPSHOT");
    bothPartitions.put("timePartition", new DataMap());
    DataMap unindexableData = new DataMap();
    unindexableData.put("timestampMillis", 1L);
    unindexableData.put("partitionSpec", bothPartitions);
    DataMap validData = new DataMap();
    validData.put("timestampMillis", 2L);
    RecordTemplate unindexable = mock(RecordTemplate.class);
    RecordTemplate valid = mock(RecordTemplate.class);
    RecordTemplate ownership = mock(RecordTemplate.class);
    when(unindexable.data()).thenReturn(unindexableData);
    when(valid.data()).thenReturn(validData);

    Urn otherUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hdfs,OtherDataset,PROD)");
    MCLItem first =
        makeEvent("assertionRunEvent", tsSpec, unindexable, null, "run-1", ChangeType.UPSERT);
    MCLItem second =
        makeEvent("assertionRunEvent", tsSpec, valid, null, "run-1", ChangeType.UPSERT);
    MCLItem other =
        makeEvent("ownership", ownershipSpec, ownership, null, "run-1", ChangeType.UPSERT);
    when(other.getUrn()).thenReturn(otherUrn);

    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.empty());

    Map<Urn, List<MCLItem>> grouped = new LinkedHashMap<>();
    grouped.put(testUrn, List.of(first, second));
    grouped.put(otherUrn, List.of(other));
    strategy.processBatch(operationContext, grouped, false);

    // The valid event of the same urn still reaches the timeseries index...
    verify(timeseriesAspectService, times(1))
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString(), any());
    // ...and the next urn of the batch is still processed.
    verify(searchDocumentTransformer)
        .transformAspect(
            any(OperationContext.class),
            eq(otherUrn),
            eq(ownership),
            eq(ownershipSpec),
            eq(false),
            any(AuditStamp.class));
  }

  @Test
  public void testProcessBatch_CoalesceAppendsRunIdsFromPredecessors() throws Exception {
    AspectSpec ownershipSpec = mock(AspectSpec.class);
    when(ownershipSpec.getName()).thenReturn("ownership");
    when(ownershipSpec.isTimeseries()).thenReturn(false);

    RecordTemplate aspectA = mock(RecordTemplate.class);
    RecordTemplate aspectB = mock(RecordTemplate.class);

    MCLItem first =
        makeEvent("ownership", ownershipSpec, aspectA, null, "run-A", ChangeType.UPSERT);
    MCLItem second =
        makeEvent("ownership", ownershipSpec, aspectB, aspectA, "run-B", ChangeType.UPSERT);

    ObjectNode doc = JsonNodeFactory.instance.objectNode();
    doc.put("v", 1);
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(doc));

    strategy.processBatch(operationContext, groupedFor(List.of(first, second)), false);

    verify(elasticSearchService).appendRunId(eq(operationContext), eq(testUrn), eq("run-B"));
    verify(elasticSearchService).appendRunId(eq(operationContext), eq(testUrn), eq("run-A"));
  }

  @Test
  public void testProcessBatch_FlagDisabled_PreservesPerEventBehavior() throws Exception {
    UpdateIndicesV2Strategy legacyStrategy =
        new UpdateIndicesV2Strategy(
            v2Config,
            elasticSearchService,
            searchDocumentTransformer,
            timeseriesAspectService,
            "MD5",
            null,
            mock(IndexConvention.class),
            false,
            mockMappingsBuilder,
            null);

    AspectSpec ownershipSpec = mock(AspectSpec.class);
    when(ownershipSpec.getName()).thenReturn("ownership");
    when(ownershipSpec.isTimeseries()).thenReturn(false);

    RecordTemplate aspectA = mock(RecordTemplate.class);
    RecordTemplate aspectB = mock(RecordTemplate.class);

    // previousRecordTemplate=null on both events skips the per-event diff short-circuit so we can
    // observe pure per-event upsert behavior under coalesceBatchUpdates=false.
    MCLItem first =
        makeEvent("ownership", ownershipSpec, aspectA, null, "run-1", ChangeType.UPSERT);
    MCLItem second =
        makeEvent("ownership", ownershipSpec, aspectB, null, "run-1", ChangeType.UPSERT);

    ObjectNode doc = JsonNodeFactory.instance.objectNode();
    doc.put("v", 1);
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(doc));

    legacyStrategy.processBatch(operationContext, groupedFor(List.of(first, second)), false);

    verify(searchDocumentTransformer)
        .transformAspect(
            any(OperationContext.class),
            eq(testUrn),
            eq(aspectA),
            eq(ownershipSpec),
            eq(false),
            any(AuditStamp.class));
    verify(searchDocumentTransformer)
        .transformAspect(
            any(OperationContext.class),
            eq(testUrn),
            eq(aspectB),
            eq(ownershipSpec),
            eq(false),
            any(AuditStamp.class));
    verify(elasticSearchService, times(2))
        .upsertDocument(eq(operationContext), eq("dataset"), anyString(), anyString());
  }

  @Test
  public void testProcessBatch_CoalesceUsesOldestPredecessorAsDiffBaseline() throws Exception {
    AspectSpec ownershipSpec = mock(AspectSpec.class);
    when(ownershipSpec.getName()).thenReturn("ownership");
    when(ownershipSpec.isTimeseries()).thenReturn(false);

    RecordTemplate baselineRec = mock(RecordTemplate.class);
    RecordTemplate intermediate = mock(RecordTemplate.class);
    RecordTemplate finalRec = mock(RecordTemplate.class);

    MCLItem first =
        makeEvent(
            "ownership", ownershipSpec, intermediate, baselineRec, "run-1", ChangeType.UPSERT);
    MCLItem second =
        makeEvent("ownership", ownershipSpec, finalRec, intermediate, "run-1", ChangeType.UPSERT);
    MCLItem third =
        makeEvent("ownership", ownershipSpec, finalRec, finalRec, "run-1", ChangeType.UPSERT);

    ObjectNode finalDoc = JsonNodeFactory.instance.objectNode();
    finalDoc.put("v", "final");
    ObjectNode baselineDoc = JsonNodeFactory.instance.objectNode();
    baselineDoc.put("v", "base");
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            eq(finalRec),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(finalDoc));
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            eq(baselineRec),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(baselineDoc));

    strategy.processBatch(operationContext, groupedFor(List.of(first, second, third)), false);

    verify(elasticSearchService)
        .upsertDocument(eq(operationContext), eq("dataset"), anyString(), anyString());
    verify(searchDocumentTransformer)
        .transformAspect(
            any(OperationContext.class),
            eq(testUrn),
            eq(baselineRec),
            eq(ownershipSpec),
            eq(false),
            any(AuditStamp.class));
    verify(searchDocumentTransformer, never())
        .transformAspect(
            any(OperationContext.class),
            eq(testUrn),
            eq(intermediate),
            eq(ownershipSpec),
            eq(false),
            any(AuditStamp.class));
  }

  @Test
  public void testProcessBatch_CoalesceStructuredPropertyMappingsUseOldestPredecessorBaseline()
      throws Exception {
    // Two MCLs in the same batch on the same structured-property URN:
    //   MCL 1: prev entityTypes [] -> new [X]
    //   MCL 2 (survivor): prev [X] -> new [X, Y]
    // Under coalesce we fire updateIndexMappings only for the survivor. The mapping update now
    // applies the survivor's FULL declared entity-type set ([X, Y]) — put_mapping is idempotent —
    // so both X and Y are covered regardless of the coalesced diff baseline.
    AspectSpec spdSpec = mock(AspectSpec.class);
    when(spdSpec.getName()).thenReturn(Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME);
    when(spdSpec.isTimeseries()).thenReturn(false);
    EntitySpec spEntitySpec = mock(EntitySpec.class);
    when(spEntitySpec.getName()).thenReturn(Constants.STRUCTURED_PROPERTY_ENTITY_NAME);

    Urn typeX = UrnUtils.getUrn("urn:li:entityType:datahub.dataset");
    Urn typeY = UrnUtils.getUrn("urn:li:entityType:datahub.dashboard");

    StructuredPropertyDefinition baselineDef =
        new StructuredPropertyDefinition()
            .setVersion("00000000000001")
            .setQualifiedName("foo")
            .setEntityTypes(new UrnArray())
            .setValueType(UrnUtils.getUrn("urn:li:logicalType:STRING"));
    StructuredPropertyDefinition intermediateDef =
        new StructuredPropertyDefinition()
            .setVersion("00000000000001")
            .setQualifiedName("foo")
            .setEntityTypes(new UrnArray(typeX))
            .setValueType(UrnUtils.getUrn("urn:li:logicalType:STRING"));
    StructuredPropertyDefinition survivorDef =
        new StructuredPropertyDefinition()
            .setVersion("00000000000001")
            .setQualifiedName("foo")
            .setEntityTypes(new UrnArray(typeX, typeY))
            .setValueType(UrnUtils.getUrn("urn:li:logicalType:STRING"));

    MCLItem first =
        makeStructuredPropertyEvent(
            spEntitySpec, spdSpec, intermediateDef, baselineDef, "run-1", ChangeType.UPSERT);
    MCLItem second =
        makeStructuredPropertyEvent(
            spEntitySpec, spdSpec, survivorDef, intermediateDef, "run-1", ChangeType.UPSERT);

    ObjectNode doc = JsonNodeFactory.instance.objectNode();
    doc.put("v", 1);
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(doc));
    when(elasticSearchService.buildReindexConfigsWithNewStructProp(
            any(OperationContext.class), any(Urn.class), any(StructuredPropertyDefinition.class)))
        .thenReturn(Collections.emptyList());

    strategy.processBatch(operationContext, groupedFor(List.of(first, second)), true);

    org.mockito.ArgumentCaptor<StructuredPropertyDefinition> defCaptor =
        org.mockito.ArgumentCaptor.forClass(StructuredPropertyDefinition.class);
    verify(elasticSearchService)
        .buildReindexConfigsWithNewStructProp(
            any(OperationContext.class), eq(testUrn), defCaptor.capture());

    UrnArray applied = defCaptor.getValue().getEntityTypes();
    assertTrue(
        applied.contains(typeX),
        "Coalesced mapping diff dropped entityType X added by an earlier MCL in the batch");
    assertTrue(applied.contains(typeY), "Coalesced mapping diff missing newly-added entityType Y");
  }

  // ==================== Timeseries throttle tests ====================

  private TimeseriesWriteThrottleCache buildThrottleCache(
      boolean entityEnabled, boolean tsEnabled, boolean observeEnabled) {
    return new TimeseriesWriteThrottleCache(
        com.linkedin.metadata.config.search.TimeseriesWriteThrottleConfiguration.builder()
            .entityIndex(
                com.linkedin.metadata.config.search.TimeseriesWriteThrottleConfiguration
                    .IndexThrottleConfig.builder()
                    .enabled(entityEnabled)
                    .build())
            .timeseriesIndex(
                com.linkedin.metadata.config.search.TimeseriesWriteThrottleConfiguration
                    .IndexThrottleConfig.builder()
                    .enabled(tsEnabled)
                    .build())
            .observe(
                com.linkedin.metadata.config.search.TimeseriesWriteThrottleConfiguration
                    .IndexThrottleConfig.builder()
                    .enabled(observeEnabled)
                    .build())
            .refreshPeriodSeconds(3600)
            .maxCacheUrns(10_000)
            .build());
  }

  private UpdateIndicesV2Strategy strategyWithThrottle(TimeseriesWriteThrottleCache cache) {
    return new UpdateIndicesV2Strategy(
        v2Config,
        elasticSearchService,
        searchDocumentTransformer,
        timeseriesAspectService,
        "MD5",
        null,
        mock(IndexConvention.class),
        true,
        mockMappingsBuilder,
        cache);
  }

  @Test
  public void testThrottle_EntityIndexSuppressesEntityWrite() throws Exception {
    TimeseriesWriteThrottleCache cache = buildThrottleCache(true, false, false);
    UpdateIndicesV2Strategy throttledStrategy = strategyWithThrottle(cache);

    // Setup timeseries event with required timestampMillis field
    when(mockAspectSpec.isTimeseries()).thenReturn(true);
    when(mockAspectSpec.getName()).thenReturn("datasetProfile");
    when(mockAspectSpec.getTimeseriesFieldSpecs()).thenReturn(Collections.emptyList());
    when(mockAspectSpec.getTimeseriesFieldCollectionSpecs()).thenReturn(Collections.emptyList());
    when(mockEvent.getAspectName()).thenReturn("datasetProfile");
    DataMap tsData = new DataMap();
    tsData.put("timestampMillis", 1_000_001_000L);
    when(mockAspect.data()).thenReturn(tsData);

    // Prime the cache with a recent write
    cache.recordWrite(testUrn.toString(), "datasetProfile", 1_000_000_000L);

    // Process at t+1s (within 3600s refresh period)
    when(mockAuditStamp.getTime()).thenReturn(1_000_001_000L);
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.empty());

    throttledStrategy.processBatch(operationContext, groupedFor(List.of(mockEvent)), false);

    // Entity index write should be suppressed
    verify(elasticSearchService, never())
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString());
    // Timeseries index write still fires (only entity throttle enabled)
    verify(timeseriesAspectService)
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString(), any());
  }

  @Test
  public void testThrottle_TimeseriesIndexSuppressesTimeseriesWrite() throws Exception {
    TimeseriesWriteThrottleCache cache = buildThrottleCache(false, true, false);
    UpdateIndicesV2Strategy throttledStrategy = strategyWithThrottle(cache);

    when(mockAspectSpec.isTimeseries()).thenReturn(true);
    when(mockAspectSpec.getTimeseriesFieldSpecs()).thenReturn(Collections.emptyList());
    when(mockAspectSpec.getTimeseriesFieldCollectionSpecs()).thenReturn(Collections.emptyList());
    when(mockEvent.getAspectName()).thenReturn("datasetProfile");

    cache.recordWrite(testUrn.toString(), "datasetProfile", 1_000_000_000L);
    when(mockAuditStamp.getTime()).thenReturn(1_000_001_000L);
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.empty());

    throttledStrategy.processBatch(operationContext, groupedFor(List.of(mockEvent)), false);

    // Timeseries index write should be suppressed
    verify(timeseriesAspectService, never())
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString(), any());
  }

  @Test
  public void testThrottle_ObserveModeDoesNotSuppressWrites() throws Exception {
    TimeseriesWriteThrottleCache cache = buildThrottleCache(false, false, true);
    UpdateIndicesV2Strategy throttledStrategy = strategyWithThrottle(cache);

    when(mockAspectSpec.isTimeseries()).thenReturn(true);
    when(mockAspectSpec.getName()).thenReturn("datasetProfile");
    when(mockAspectSpec.getTimeseriesFieldSpecs()).thenReturn(Collections.emptyList());
    when(mockAspectSpec.getTimeseriesFieldCollectionSpecs()).thenReturn(Collections.emptyList());
    when(mockEvent.getAspectName()).thenReturn("datasetProfile");
    DataMap tsData = new DataMap();
    tsData.put("timestampMillis", 1_000_001_000L);
    when(mockAspect.data()).thenReturn(tsData);

    cache.recordWrite(testUrn.toString(), "datasetProfile", 1_000_000_000L);
    when(mockAuditStamp.getTime()).thenReturn(1_000_001_000L);
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.empty());

    throttledStrategy.processBatch(operationContext, groupedFor(List.of(mockEvent)), false);

    // Both writes should proceed (observe mode doesn't suppress)
    verify(timeseriesAspectService)
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString(), any());
  }

  @Test
  public void testThrottle_NonTimeseriesAspectBypasses() throws Exception {
    TimeseriesWriteThrottleCache cache = buildThrottleCache(true, true, false);
    UpdateIndicesV2Strategy throttledStrategy = strategyWithThrottle(cache);

    // Non-timeseries aspect should bypass throttle entirely
    when(mockAspectSpec.isTimeseries()).thenReturn(false);
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(testSearchDocument));

    ObjectNode mockPreviousDoc = mock(ObjectNode.class);
    when(mockPreviousDoc.toString()).thenReturn("{\"previous\": \"document\"}");
    when(searchDocumentTransformer.transformAspect(
            eq(operationContext),
            eq(testUrn),
            eq(mockPreviousAspect),
            eq(mockAspectSpec),
            eq(false),
            eq(mockAuditStamp)))
        .thenReturn(Optional.of(mockPreviousDoc));

    throttledStrategy.processBatch(operationContext, groupedFor(List.of(mockEvent)), false);

    // Entity index write should proceed (not timeseries, so no throttle)
    verify(elasticSearchService)
        .upsertDocument(eq(operationContext), eq("dataset"), anyString(), anyString());
  }

  @Test
  public void testThrottle_FirstWriteNotThrottled() throws Exception {
    TimeseriesWriteThrottleCache cache = buildThrottleCache(true, true, false);
    UpdateIndicesV2Strategy throttledStrategy = strategyWithThrottle(cache);

    when(mockAspectSpec.isTimeseries()).thenReturn(true);
    when(mockAspectSpec.getName()).thenReturn("datasetProfile");
    when(mockAspectSpec.getTimeseriesFieldSpecs()).thenReturn(Collections.emptyList());
    when(mockAspectSpec.getTimeseriesFieldCollectionSpecs()).thenReturn(Collections.emptyList());
    when(mockEvent.getAspectName()).thenReturn("datasetProfile");
    when(mockAuditStamp.getTime()).thenReturn(1_000_000_000L);
    DataMap tsData = new DataMap();
    tsData.put("timestampMillis", 1_000_000_000L);
    when(mockAspect.data()).thenReturn(tsData);
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.empty());

    // No prior cache entry — first write should not be throttled
    throttledStrategy.processBatch(operationContext, groupedFor(List.of(mockEvent)), false);

    // Timeseries write should proceed
    verify(timeseriesAspectService)
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString(), any());
  }

  @Test
  public void testThrottle_BothEntityAndTimeseriesSuppresses() throws Exception {
    TimeseriesWriteThrottleCache cache = buildThrottleCache(true, true, false);
    UpdateIndicesV2Strategy throttledStrategy = strategyWithThrottle(cache);

    when(mockAspectSpec.isTimeseries()).thenReturn(true);
    when(mockAspectSpec.getName()).thenReturn("datasetProfile");
    when(mockAspectSpec.getTimeseriesFieldSpecs()).thenReturn(Collections.emptyList());
    when(mockAspectSpec.getTimeseriesFieldCollectionSpecs()).thenReturn(Collections.emptyList());
    when(mockEvent.getAspectName()).thenReturn("datasetProfile");

    cache.recordWrite(testUrn.toString(), "datasetProfile", 1_000_000_000L);
    when(mockAuditStamp.getTime()).thenReturn(1_000_001_000L);
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.empty());

    throttledStrategy.processBatch(operationContext, groupedFor(List.of(mockEvent)), false);

    // Both entity index and timeseries index writes should be suppressed
    verify(elasticSearchService, never())
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString());
    verify(timeseriesAspectService, never())
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString(), any());
  }

  @Test
  public void testThrottle_CacheDisabledShortCircuits() throws Exception {
    // All throttle configs disabled — should short-circuit without calling shouldThrottle
    TimeseriesWriteThrottleCache cache = buildThrottleCache(false, false, false);
    UpdateIndicesV2Strategy throttledStrategy = strategyWithThrottle(cache);

    when(mockAspectSpec.isTimeseries()).thenReturn(true);
    when(mockAspectSpec.getName()).thenReturn("datasetProfile");
    when(mockAspectSpec.getTimeseriesFieldSpecs()).thenReturn(Collections.emptyList());
    when(mockAspectSpec.getTimeseriesFieldCollectionSpecs()).thenReturn(Collections.emptyList());
    when(mockEvent.getAspectName()).thenReturn("datasetProfile");
    when(mockAuditStamp.getTime()).thenReturn(1_000_000_000L);
    DataMap tsData = new DataMap();
    tsData.put("timestampMillis", 1_000_000_000L);
    when(mockAspect.data()).thenReturn(tsData);
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.empty());

    throttledStrategy.processBatch(operationContext, groupedFor(List.of(mockEvent)), false);

    // Both writes should proceed (throttle disabled → short-circuit)
    verify(timeseriesAspectService)
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString(), any());
  }

  @Test
  public void testThrottle_EntityAndObserveBothEnabled() throws Exception {
    TimeseriesWriteThrottleCache cache = buildThrottleCache(true, false, true);
    UpdateIndicesV2Strategy throttledStrategy = strategyWithThrottle(cache);

    when(mockAspectSpec.isTimeseries()).thenReturn(true);
    when(mockAspectSpec.getName()).thenReturn("datasetProfile");
    when(mockAspectSpec.getTimeseriesFieldSpecs()).thenReturn(Collections.emptyList());
    when(mockAspectSpec.getTimeseriesFieldCollectionSpecs()).thenReturn(Collections.emptyList());
    when(mockEvent.getAspectName()).thenReturn("datasetProfile");
    DataMap tsData = new DataMap();
    tsData.put("timestampMillis", 1_000_001_000L);
    when(mockAspect.data()).thenReturn(tsData);

    cache.recordWrite(testUrn.toString(), "datasetProfile", 1_000_000_000L);
    when(mockAuditStamp.getTime()).thenReturn(1_000_001_000L);
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.empty());

    throttledStrategy.processBatch(operationContext, groupedFor(List.of(mockEvent)), false);

    // Entity write suppressed, timeseries write proceeds, observe logged
    verify(elasticSearchService, never())
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString());
    verify(timeseriesAspectService)
        .upsertDocument(any(OperationContext.class), anyString(), anyString(), anyString(), any());
  }

  private MCLItem makeStructuredPropertyEvent(
      EntitySpec entitySpec,
      AspectSpec aspectSpec,
      StructuredPropertyDefinition aspect,
      StructuredPropertyDefinition previousAspect,
      String runId,
      ChangeType changeType) {
    String aspectName = aspectSpec.getName();
    MCLItem event = mock(MCLItem.class);
    when(event.getUrn()).thenReturn(testUrn);
    when(event.getAspectSpec()).thenReturn(aspectSpec);
    when(event.getAspectName()).thenReturn(aspectName);
    when(event.getEntitySpec()).thenReturn(entitySpec);
    when(event.getRecordTemplate()).thenReturn(aspect);
    when(event.getPreviousRecordTemplate()).thenReturn(previousAspect);
    when(event.getAuditStamp()).thenReturn(mockAuditStamp);
    when(event.getChangeType()).thenReturn(changeType);

    SystemMetadata sm = mock(SystemMetadata.class);
    if (runId != null) {
      when(sm.hasRunId()).thenReturn(true);
      when(sm.getRunId()).thenReturn(runId);
    }
    when(event.getSystemMetadata()).thenReturn(sm);

    MetadataChangeLog mcl = mock(MetadataChangeLog.class);
    when(mcl.getChangeType()).thenReturn(changeType);
    when(event.getMetadataChangeLog()).thenReturn(mcl);
    return event;
  }

  // ---------------------------------------------------------------------------------------------
  // resolvedTextSha256 stamping (semantic-index staleness provenance)
  // ---------------------------------------------------------------------------------------------

  private static ObjectNode objectNode() {
    return com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode();
  }

  private OperationContext contextWithRetriever(
      com.linkedin.metadata.aspect.AspectRetriever retriever) {
    OperationContext ctx = mock(OperationContext.class);
    when(ctx.getAspectRetriever()).thenReturn(retriever);
    return ctx;
  }

  private static com.linkedin.entity.Aspect aspectOf(Map<String, Object> data) {
    return new com.linkedin.entity.Aspect(new DataMap(data));
  }

  @Test
  public void testResolvedTextSha256_BodyOnlyDocument() {
    com.linkedin.metadata.aspect.AspectRetriever retriever =
        mock(com.linkedin.metadata.aspect.AspectRetriever.class);
    when(retriever.getLatestAspectObject(
            any(OperationContext.class), any(Urn.class), eq(Constants.SEMANTIC_TEXT_ASPECT_NAME)))
        .thenReturn(null);
    OperationContext ctx = contextWithRetriever(retriever);

    ObjectNode doc = objectNode();
    doc.put("text", "hello world");
    strategy.withResolvedTextSha256(
        ctx, testUrn, Constants.DOCUMENT_ENTITY_NAME, Constants.DOCUMENT_INFO_ASPECT_NAME, doc);

    org.testng.Assert.assertEquals(
        doc.get("resolvedTextSha256").asText(), UpdateIndicesV2Strategy.sha256Hex("hello world"));
  }

  @Test
  public void testResolvedTextSha256_OverrideFetchedOnBodyProjection() {
    // A documentInfo projection carries only the body; the override must be fetched and win --
    // deriving from the partial document would permanently mis-stamp write-once overrides.
    com.linkedin.metadata.aspect.AspectRetriever retriever =
        mock(com.linkedin.metadata.aspect.AspectRetriever.class);
    when(retriever.getLatestAspectObject(
            any(OperationContext.class), any(Urn.class), eq(Constants.SEMANTIC_TEXT_ASPECT_NAME)))
        .thenReturn(aspectOf(Map.of("text", "curated override")));
    OperationContext ctx = contextWithRetriever(retriever);

    ObjectNode doc = objectNode();
    doc.put("text", "churning body");
    strategy.withResolvedTextSha256(
        ctx, testUrn, Constants.DOCUMENT_ENTITY_NAME, Constants.DOCUMENT_INFO_ASPECT_NAME, doc);

    org.testng.Assert.assertEquals(
        doc.get("resolvedTextSha256").asText(),
        UpdateIndicesV2Strategy.sha256Hex("curated override"));
  }

  @Test
  public void testResolvedTextSha256_OverrideProjectionUsesOwnValue() {
    com.linkedin.metadata.aspect.AspectRetriever retriever =
        mock(com.linkedin.metadata.aspect.AspectRetriever.class);
    OperationContext ctx = contextWithRetriever(retriever);

    ObjectNode doc = objectNode();
    doc.put("semanticText", "curated override");
    strategy.withResolvedTextSha256(
        ctx, testUrn, Constants.DOCUMENT_ENTITY_NAME, Constants.SEMANTIC_TEXT_ASPECT_NAME, doc);

    org.testng.Assert.assertEquals(
        doc.get("resolvedTextSha256").asText(),
        UpdateIndicesV2Strategy.sha256Hex("curated override"));
    // Override present on the projected document itself: nothing to fetch.
    verify(retriever, never())
        .getLatestAspectObject(any(OperationContext.class), any(Urn.class), anyString());
  }

  @Test
  public void testResolvedTextSha256_EmptyOverrideFallsBackToFetchedBody() {
    com.linkedin.metadata.aspect.AspectRetriever retriever =
        mock(com.linkedin.metadata.aspect.AspectRetriever.class);
    when(retriever.getLatestAspectObject(
            any(OperationContext.class), any(Urn.class), eq(Constants.DOCUMENT_INFO_ASPECT_NAME)))
        .thenReturn(aspectOf(Map.of("contents", new DataMap(Map.of("text", "the body")))));
    OperationContext ctx = contextWithRetriever(retriever);

    ObjectNode doc = objectNode();
    doc.put("semanticText", "");
    strategy.withResolvedTextSha256(
        ctx, testUrn, Constants.DOCUMENT_ENTITY_NAME, Constants.SEMANTIC_TEXT_ASPECT_NAME, doc);

    org.testng.Assert.assertEquals(
        doc.get("resolvedTextSha256").asText(), UpdateIndicesV2Strategy.sha256Hex("the body"));
  }

  @Test
  public void testResolvedTextSha256_BlankOverrideFallsBackToFetchedBody() {
    // A whitespace-only override is truthy here and in the embedding pipeline's resolver. Stamping
    // it would agree with an embedding the pipeline no longer builds from it.
    com.linkedin.metadata.aspect.AspectRetriever retriever =
        mock(com.linkedin.metadata.aspect.AspectRetriever.class);
    when(retriever.getLatestAspectObject(
            any(OperationContext.class), any(Urn.class), eq(Constants.DOCUMENT_INFO_ASPECT_NAME)))
        .thenReturn(aspectOf(Map.of("contents", new DataMap(Map.of("text", "the body")))));
    OperationContext ctx = contextWithRetriever(retriever);

    ObjectNode doc = objectNode();
    doc.put("semanticText", "   \n  ");
    strategy.withResolvedTextSha256(
        ctx, testUrn, Constants.DOCUMENT_ENTITY_NAME, Constants.SEMANTIC_TEXT_ASPECT_NAME, doc);

    org.testng.Assert.assertEquals(
        doc.get("resolvedTextSha256").asText(), UpdateIndicesV2Strategy.sha256Hex("the body"));
  }

  @Test
  public void testResolvedTextSha256_BlankOverrideAndBlankBodyStampEmpty() {
    // The pipeline resolves "" here and skips the document. Stamping a hash of the whitespace
    // body instead would make coverage compare two different digests for the same document.
    com.linkedin.metadata.aspect.AspectRetriever retriever =
        mock(com.linkedin.metadata.aspect.AspectRetriever.class);
    OperationContext ctx = contextWithRetriever(retriever);

    ObjectNode doc = objectNode();
    doc.put("semanticText", "  ");
    doc.put("text", "   ");
    strategy.withResolvedTextSha256(
        ctx, testUrn, Constants.DOCUMENT_ENTITY_NAME, Constants.SEMANTIC_TEXT_ASPECT_NAME, doc);

    org.testng.Assert.assertEquals(
        doc.get("resolvedTextSha256").asText(), UpdateIndicesV2Strategy.sha256Hex(""));
  }

  @Test
  public void testResolvedTextSha256_NonBreakingSpaceOverrideCountsAsBlank() {
    // Python's str.strip() treats a non-breaking space as whitespace and Character.isWhitespace
    // does not, so a plain isBlank() here would hash the override while the pipeline fell back to
    // the body -- two different digests for the same document.
    com.linkedin.metadata.aspect.AspectRetriever retriever =
        mock(com.linkedin.metadata.aspect.AspectRetriever.class);
    when(retriever.getLatestAspectObject(
            any(OperationContext.class), any(Urn.class), eq(Constants.DOCUMENT_INFO_ASPECT_NAME)))
        .thenReturn(aspectOf(Map.of("contents", new DataMap(Map.of("text", "the body")))));
    OperationContext ctx = contextWithRetriever(retriever);

    ObjectNode doc = objectNode();
    doc.put("semanticText", "\u00a0\u2007");
    strategy.withResolvedTextSha256(
        ctx, testUrn, Constants.DOCUMENT_ENTITY_NAME, Constants.SEMANTIC_TEXT_ASPECT_NAME, doc);

    org.testng.Assert.assertEquals(
        doc.get("resolvedTextSha256").asText(), UpdateIndicesV2Strategy.sha256Hex("the body"));
  }

  @Test
  public void testResolvedTextSha256_NonEmbedAspectUntouched() {
    com.linkedin.metadata.aspect.AspectRetriever retriever =
        mock(com.linkedin.metadata.aspect.AspectRetriever.class);
    OperationContext ctx = contextWithRetriever(retriever);

    ObjectNode doc = objectNode();
    doc.put("removed", false);
    strategy.withResolvedTextSha256(
        ctx, testUrn, Constants.DOCUMENT_ENTITY_NAME, Constants.STATUS_ASPECT_NAME, doc);

    // doc_as_upsert merging preserves any existing stamp; nothing derived, nothing fetched.
    org.testng.Assert.assertNull(doc.get("resolvedTextSha256"));
    verify(retriever, never())
        .getLatestAspectObject(any(OperationContext.class), any(Urn.class), anyString());
  }

  @Test
  public void testResolvedTextSha256_NonDocumentEntityUntouched() {
    OperationContext ctx = mock(OperationContext.class);
    ObjectNode doc = objectNode();
    doc.put("text", "dataset description");
    strategy.withResolvedTextSha256(ctx, testUrn, "dataset", "datasetProperties", doc);
    org.testng.Assert.assertNull(doc.get("resolvedTextSha256"));
  }

  @Test
  public void testResolvedTextSha256_RetrieverFailureClearsStamp() {
    com.linkedin.metadata.aspect.AspectRetriever retriever =
        mock(com.linkedin.metadata.aspect.AspectRetriever.class);
    when(retriever.getLatestAspectObject(any(OperationContext.class), any(Urn.class), anyString()))
        .thenThrow(new RuntimeException("retriever unavailable"));
    OperationContext ctx = contextWithRetriever(retriever);

    ObjectNode doc = objectNode();
    doc.put("text", "hello world");
    strategy.withResolvedTextSha256(
        ctx, testUrn, Constants.DOCUMENT_ENTITY_NAME, Constants.DOCUMENT_INFO_ASPECT_NAME, doc);

    // Explicit null (not absent): doc_as_upsert would otherwise preserve a stale stamp.
    assertTrue(doc.get("resolvedTextSha256").isNull());
  }

  @Test
  public void testResolvedTextSha256_SemanticContentProjectionStamps() {
    // The embedding pipeline's own semanticContent write carries neither text field, but must
    // still stamp (via fetches) so re-embedding refreshes pre-existing index documents.
    com.linkedin.metadata.aspect.AspectRetriever retriever =
        mock(com.linkedin.metadata.aspect.AspectRetriever.class);
    when(retriever.getLatestAspectObject(
            any(OperationContext.class), any(Urn.class), eq(Constants.SEMANTIC_TEXT_ASPECT_NAME)))
        .thenReturn(null);
    when(retriever.getLatestAspectObject(
            any(OperationContext.class), any(Urn.class), eq(Constants.DOCUMENT_INFO_ASPECT_NAME)))
        .thenReturn(aspectOf(Map.of("contents", new DataMap(Map.of("text", "the body")))));
    OperationContext ctx = contextWithRetriever(retriever);

    ObjectNode doc = objectNode();
    doc.set("embeddings", objectNode());
    strategy.withResolvedTextSha256(
        ctx, testUrn, Constants.DOCUMENT_ENTITY_NAME, "semanticContent", doc);

    org.testng.Assert.assertEquals(
        doc.get("resolvedTextSha256").asText(), UpdateIndicesV2Strategy.sha256Hex("the body"));
  }

  @Test
  public void testSha256Hex_CrossLanguageVector() {
    // Pinned vector shared with the Python pipeline test
    // (test_source_text_sha256_cross_language_vector): both sides must produce identical
    // digests for identical unicode text (non-BMP emoji + CRLF).
    org.testng.Assert.assertEquals(
        UpdateIndicesV2Strategy.sha256Hex("h\u00e9llo \uD83D\uDE80\r\nworld"),
        "f319ae6318b99bf8c83d79fe08bdcbc42928dc83c0d9e23145440c83141321a9");
  }

  @Test
  public void testRestateWithoutPreviousNullsMappedStructuredPropertiesTheAspectOmits()
      throws Exception {
    IndexConvention indexConvention = v2IndexConvention();
    StructuredPropertyMappingCache cache = mock(StructuredPropertyMappingCache.class);
    when(cache.isEnabled()).thenReturn(true);
    when(cache.fields(any(), eq("datasetindex_v2")))
        .thenReturn(Optional.of(Set.of("structuredProperties.kept", "structuredProperties.gone")));
    ObjectNode document = structuredPropertyDocument();
    stubTransform(document);
    when(mockAspectSpec.getName()).thenReturn(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME);
    when(mockEvent.getChangeType()).thenReturn(ChangeType.RESTATE);

    strategyWithCatalog(cache, null, indexConvention)
        .updateSearchIndicesForEvent(operationContext, mockEvent, null);

    JsonNode written = writtenV2Document();
    assertEquals(written.get("structuredProperties.kept").asText(), "yes");
    assertTrue(written.get("structuredProperties.gone").isNull());
    assertEquals(written.get("name").asText(), "table");
    assertFalse(written.has("structuredProperties"));
  }

  @Test
  public void testRestateNullsVersionedLeavesAndKeepsTheOnesTheAspectSets() throws Exception {
    Map<String, Object> mapping =
        Map.of(
            "properties",
            Map.of(
                "structuredProperties",
                Map.of(
                    "properties",
                    Map.of(
                        "_versioned",
                        Map.of(
                            "properties",
                            Map.of(
                                "hello",
                                Map.of(
                                    "properties",
                                    Map.of(
                                        "00000000000001",
                                        Map.of(
                                            "properties",
                                            Map.of("string", Map.of("type", "keyword"))))),
                                "gone",
                                Map.of(
                                    "properties",
                                    Map.of(
                                        "00000000000001",
                                        Map.of(
                                            "properties",
                                            Map.of("string", Map.of("type", "keyword")))))))))));
    StructuredPropertyMappingCache cache =
        new StructuredPropertyMappingCache(true, 300, (opContext, indexName) -> mapping);
    ObjectNode document = JsonNodeFactory.instance.objectNode();
    document.put("structuredProperties._versioned.hello.00000000000001.string", "yes");
    document.put("name", "table");
    stubTransform(document);
    when(mockAspectSpec.getName()).thenReturn(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME);
    when(mockEvent.getChangeType()).thenReturn(ChangeType.RESTATE);

    strategyWithCatalog(cache, null, v2IndexConvention())
        .updateSearchIndicesForEvent(operationContext, mockEvent, null);

    JsonNode written = writtenV2Document();
    assertEquals(
        written.get("structuredProperties._versioned.hello.00000000000001.string").asText(), "yes");
    assertTrue(written.get("structuredProperties._versioned.gone.00000000000001.string").isNull());
    assertFalse(written.has("structuredProperties._versioned"));
    assertEquals(written.get("name").asText(), "table");
  }

  @Test
  public void testRestateNullsTheUnionOfTheV2AndSemanticMappings() throws Exception {
    IndexConvention indexConvention = v2IndexConvention();
    SemanticSearchConfiguration semanticConfig = enabledSemanticConfig();
    when(elasticSearchService.indexExists(any(), eq("datasetindex_v2_semantic"))).thenReturn(true);
    StructuredPropertyMappingCache cache = mock(StructuredPropertyMappingCache.class);
    when(cache.isEnabled()).thenReturn(true);
    when(cache.fields(any(), eq("datasetindex_v2")))
        .thenReturn(Optional.of(Set.of("structuredProperties.gone")));
    when(cache.fields(any(), eq("datasetindex_v2_semantic")))
        .thenReturn(Optional.of(Set.of("structuredProperties.semantic_only")));
    stubTransform(structuredPropertyDocument());
    when(mockAspectSpec.getName()).thenReturn(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME);
    when(mockEvent.getChangeType()).thenReturn(ChangeType.RESTATE);

    strategyWithCatalog(cache, semanticConfig, indexConvention)
        .updateSearchIndicesForEvent(operationContext, mockEvent, null);

    JsonNode v2 = writtenV2Document();
    JsonNode semantic = writtenSemanticDocument();
    assertTrue(v2.get("structuredProperties.gone").isNull());
    assertTrue(v2.get("structuredProperties.semantic_only").isNull());
    assertEquals(v2.get("structuredProperties.kept").asText(), "yes");
    assertEquals(semantic, v2);
  }

  @Test
  public void testUpsertWithPreviousDoesNotNullFromTheMappingCatalog() throws Exception {
    StructuredPropertyMappingCache cache = mock(StructuredPropertyMappingCache.class);
    when(cache.isEnabled()).thenReturn(true);
    StringMap properties = new StringMap();
    properties.put("FORCE_INDEXING", "true");
    when(mockSystemMetadata.getProperties()).thenReturn(properties);
    stubTransform(structuredPropertyDocument());
    when(mockAspectSpec.getName()).thenReturn(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME);
    when(mockEvent.getChangeType()).thenReturn(ChangeType.UPSERT);

    strategyWithCatalog(cache, null, v2IndexConvention())
        .updateSearchIndicesForEvent(operationContext, mockEvent, mockPreviousAspect);

    JsonNode written = writtenV2Document();
    assertEquals(written.get("structuredProperties.kept").asText(), "yes");
    assertFalse(written.has("structuredProperties.gone"));
    verify(cache, never()).fields(any(), anyString());
  }

  @Test
  public void testRestateWithTheFlagOffDoesNotNullFromTheMappingCatalog() throws Exception {
    StructuredPropertyMappingCache cache = mock(StructuredPropertyMappingCache.class);
    when(cache.isEnabled()).thenReturn(false);
    stubTransform(structuredPropertyDocument());
    when(mockAspectSpec.getName()).thenReturn(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME);
    when(mockEvent.getChangeType()).thenReturn(ChangeType.RESTATE);

    strategyWithCatalog(cache, null, v2IndexConvention())
        .updateSearchIndicesForEvent(operationContext, mockEvent, null);

    assertFalse(writtenV2Document().has("structuredProperties.gone"));
    verify(cache, never()).fields(any(), anyString());
  }

  @Test
  public void testMappingReadFailureLeavesTheRestateWriteUnchanged() throws Exception {
    StructuredPropertyMappingCache cache = mock(StructuredPropertyMappingCache.class);
    when(cache.isEnabled()).thenReturn(true);
    when(cache.fields(any(), anyString())).thenReturn(Optional.empty());
    stubTransform(structuredPropertyDocument());
    when(mockAspectSpec.getName()).thenReturn(Constants.STRUCTURED_PROPERTIES_ASPECT_NAME);
    when(mockEvent.getChangeType()).thenReturn(ChangeType.RESTATE);

    strategyWithCatalog(cache, null, v2IndexConvention())
        .updateSearchIndicesForEvent(operationContext, mockEvent, null);

    assertFalse(writtenV2Document().has("structuredProperties.gone"));
    verify(elasticSearchService)
        .upsertDocument(eq(operationContext), eq("dataset"), anyString(), anyString());
  }

  private static ObjectNode structuredPropertyDocument() {
    ObjectNode document = JsonNodeFactory.instance.objectNode();
    document.put("structuredProperties.kept", "yes");
    document.put("name", "table");
    return document;
  }

  private UpdateIndicesV2Strategy semanticStrategy() {
    StructuredPropertyMappingCache cache = mock(StructuredPropertyMappingCache.class);
    when(cache.isEnabled()).thenReturn(false);
    return strategyWithCatalog(cache, enabledSemanticConfig(), v2IndexConvention());
  }

  private ObjectNode semanticDocument(boolean withOtherFields) {
    ObjectNode document = JsonNodeFactory.instance.objectNode();
    document.put("urn", testUrn.toString());
    if (withOtherFields) {
      document.put("name", "SampleHdfsDataset");
    }
    document
        .putObject("embeddings")
        .putObject("model_a")
        .putArray("chunks")
        .addObject()
        .putArray("vector")
        .add(0.5);
    document.putNull("skipReason");
    document.putNull("skippedAt");
    return document;
  }

  private ObjectNode semanticTextDeleteDocument() {
    ObjectNode document = JsonNodeFactory.instance.objectNode();
    document.put("urn", testUrn.toString());
    document.putNull("semanticText");
    return document;
  }

  private void stubTransform(ObjectNode document) throws Exception {
    when(searchDocumentTransformer.transformAspect(
            any(OperationContext.class),
            any(Urn.class),
            any(RecordTemplate.class),
            any(AspectSpec.class),
            eq(false),
            any(AuditStamp.class)))
        .thenReturn(Optional.of(document));
  }

  private IndexConvention v2IndexConvention() {
    IndexConvention indexConvention = mock(IndexConvention.class);
    when(indexConvention.getEntityIndexName(any(), eq("dataset"))).thenReturn("datasetindex_v2");
    when(indexConvention.getEntityIndexNameSemantic(any(), eq("dataset")))
        .thenReturn("datasetindex_v2_semantic");
    return indexConvention;
  }

  private SemanticSearchConfiguration enabledSemanticConfig() {
    SemanticSearchConfiguration semanticConfig = mock(SemanticSearchConfiguration.class);
    when(semanticConfig.isEnabled()).thenReturn(true);
    when(semanticConfig.getEnabledEntities()).thenReturn(Set.of("dataset"));
    return semanticConfig;
  }

  private UpdateIndicesV2Strategy strategyWithCatalog(
      StructuredPropertyMappingCache cache,
      SemanticSearchConfiguration semanticConfig,
      IndexConvention indexConvention) {
    return new UpdateIndicesV2Strategy(
        v2Config,
        elasticSearchService,
        searchDocumentTransformer,
        timeseriesAspectService,
        "MD5",
        semanticConfig,
        indexConvention,
        true,
        mockMappingsBuilder,
        null,
        cache);
  }

  private JsonNode writtenV2Document() throws Exception {
    ArgumentCaptor<String> document = ArgumentCaptor.forClass(String.class);
    verify(elasticSearchService)
        .upsertDocument(eq(operationContext), eq("dataset"), document.capture(), anyString());
    return operationContext.getObjectMapper().readTree(document.getValue());
  }

  private JsonNode writtenSemanticDocument() throws Exception {
    ArgumentCaptor<String> document = ArgumentCaptor.forClass(String.class);
    verify(elasticSearchService)
        .upsertDocumentByIndexName(
            eq(operationContext), eq("datasetindex_v2_semantic"), document.capture(), anyString());
    return operationContext.getObjectMapper().readTree(document.getValue());
  }
}
