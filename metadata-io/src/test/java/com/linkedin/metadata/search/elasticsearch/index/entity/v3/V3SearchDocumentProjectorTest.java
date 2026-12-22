package com.linkedin.metadata.search.elasticsearch.index.entity.v3;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.assertion.AssertionInfo;
import com.linkedin.assertion.AssertionRunEvent;
import com.linkedin.assertion.AssertionRunStatus;
import com.linkedin.assertion.AssertionType;
import com.linkedin.assertion.BatchSpec;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.FabricType;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.Siblings;
import com.linkedin.common.TagAssociation;
import com.linkedin.common.TagAssociationArray;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.TagUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.dataset.DatasetProfile;
import com.linkedin.dataset.EditableDatasetProperties;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.key.DatasetKey;
import com.linkedin.metadata.key.SchemaFieldKey;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.SearchableFieldSpec;
import com.linkedin.metadata.models.annotation.AspectAnnotation;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.semantic.profile.SemanticVectorGate;
import com.linkedin.metadata.search.transformer.SearchDocumentTransformer;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.service.RetryableIndexingException;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.r2.RemoteInvocationException;
import com.linkedin.schema.EditableSchemaFieldInfo;
import com.linkedin.schema.EditableSchemaFieldInfoArray;
import com.linkedin.schema.EditableSchemaMetadata;
import com.linkedin.search.template.SearchTemplateDialect;
import com.linkedin.search.template.SearchTemplateProperties;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.net.URISyntaxException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class V3SearchDocumentProjectorTest {

  @Mock private SearchDocumentTransformer searchDocumentTransformer;
  @Mock private MCLItem event;
  @Mock private AspectSpec aspectSpec;
  @Mock private EntitySpec entitySpec;
  @Mock private RecordTemplate aspect;
  @Mock private RecordTemplate previousAspect;
  @Mock private AuditStamp auditStamp;
  @Mock private SystemAspect systemAspect;

  private OperationContext opContext;
  private V3SearchDocumentProjector projector;
  private Urn urn;

  @BeforeMethod
  public void setup() {
    MockitoAnnotations.openMocks(this);
    opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    projector = new V3SearchDocumentProjector(searchDocumentTransformer);
    urn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:test,my_db.my_table,PROD)");

    when(event.getUrn()).thenReturn(urn);
    when(event.getAspectName()).thenReturn("datasetProperties");
    when(event.getAspectSpec()).thenReturn(aspectSpec);
    when(event.getEntitySpec()).thenReturn(entitySpec);
    when(event.getRecordTemplate()).thenReturn(aspect);
    when(event.getPreviousRecordTemplate()).thenReturn(previousAspect);
    when(event.getAuditStamp()).thenReturn(auditStamp);
    when(event.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(aspectSpec.getName()).thenReturn("datasetProperties");
    when(aspectSpec.getSearchableFieldSpecs()).thenReturn(List.of());
    when(entitySpec.getName()).thenReturn("dataset");
    when(entitySpec.getKeyAspectName()).thenReturn("datasetKey");
    when(entitySpec.getSearchGroup()).thenReturn("primary");
    when(auditStamp.getTime()).thenReturn(123L);
  }

  /**
   * A has* field with no searchLabel is written directly on the root. Clearing the source stores
   * false, so "written then cleared" stays different from a document that never had the aspect.
   */
  @Test
  public void testDirectHasValuesKeepsTrueAndFalseOnTheRoot() {
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    V3SearchDocumentProjector realProjector = new V3SearchDocumentProjector(transformer);
    EntitySpec dataset = opContext.getEntityRegistry().getEntitySpec("dataset");
    Siblings linked =
        new Siblings()
            .setPrimary(true)
            .setSiblings(
                new UrnArray(
                    UrnUtils.getUrn(
                        "urn:li:dataset:(urn:li:dataPlatform:dbt,my_db.my_table,PROD)")));
    Siblings cleared = new Siblings().setPrimary(true).setSiblings(new UrnArray());
    when(event.getAspectName()).thenReturn("siblings");
    when(event.getAspectSpec()).thenReturn(dataset.getAspectSpec("siblings"));
    when(event.getEntitySpec()).thenReturn(dataset);
    when(event.getSystemMetadata()).thenReturn(null);
    ObjectNode document = realProjector.newEntityDocument(urn, dataset);

    when(event.getRecordTemplate()).thenReturn(linked);
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    realProjector.applyProjection(
        document, realProjector.projectAspect(opContext, event).orElseThrow());
    assertTrue(document.get("hasSiblings").booleanValue(), document.toString());
    assertFalse(
        document.get(MappingConstants.ASPECTS_FIELD_NAME).get("siblings").has("hasSiblings"),
        document.toString());

    when(event.getRecordTemplate()).thenReturn(cleared);
    when(event.getPreviousRecordTemplate()).thenReturn(linked);
    realProjector.applyProjection(
        document, realProjector.projectAspect(opContext, event).orElseThrow());
    assertTrue(document.get("hasSiblings").isBoolean(), document.toString());
    assertFalse(document.get("hasSiblings").booleanValue(), document.toString());
  }

  /** A run event must not replace the root customProperties that assertionInfo owns. */
  @Test
  public void testTimeseriesAspectKeepsVersionedAspectRootField() {
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    V3SearchDocumentProjector realProjector = new V3SearchDocumentProjector(transformer);
    EntitySpec assertion = opContext.getEntityRegistry().getEntitySpec("assertion");
    Urn assertionUrn = UrnUtils.getUrn("urn:li:assertion:my_assertion");
    when(event.getUrn()).thenReturn(assertionUrn);
    when(event.getEntitySpec()).thenReturn(assertion);
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    when(event.getSystemMetadata()).thenReturn(null);
    ObjectNode document = realProjector.newEntityDocument(assertionUrn, assertion);

    when(event.getAspectName()).thenReturn("assertionInfo");
    when(event.getAspectSpec()).thenReturn(assertion.getAspectSpec("assertionInfo"));
    when(event.getRecordTemplate())
        .thenReturn(
            new AssertionInfo()
                .setType(AssertionType.DATASET)
                .setCustomProperties(new StringMap(Map.of("owner_key", "x"))));
    realProjector.applyProjection(
        document, realProjector.projectAspect(opContext, event).orElseThrow());
    JsonNode expected = document.get("customProperties").deepCopy();

    when(event.getAspectName()).thenReturn("assertionRunEvent");
    when(event.getAspectSpec()).thenReturn(assertion.getAspectSpec("assertionRunEvent"));
    for (BatchSpec batchSpec :
        Arrays.asList(
            null, new BatchSpec().setCustomProperties(new StringMap(Map.of("batch_key", "a"))))) {
      AssertionRunEvent sent =
          new AssertionRunEvent()
              .setTimestampMillis(1700000000000L)
              .setRunId("run_1")
              .setAsserteeUrn(urn)
              .setAssertionUrn(assertionUrn)
              .setStatus(AssertionRunStatus.COMPLETE);
      if (batchSpec != null) {
        sent.setBatchSpec(batchSpec);
      }
      when(event.getRecordTemplate()).thenReturn(sent);
      V3SearchDocumentProjector.ProjectedAspect projected =
          realProjector.projectAspect(opContext, event).orElseThrow();
      assertFalse(projected.rootFields().has("customProperties"), projected.toString());
      realProjector.applyProjection(document, projected);
      assertEquals(document.get("customProperties"), expected, document.toString());
      assertTrue(document.has("lastCompletedTime"), document.toString());
    }
  }

  @Test
  public void testAnnotatedUrnReferencesProjectIdentityOnTheAspect() throws Exception {
    SearchDocumentTransformer transformer =
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH);
    V3SearchDocumentProjector realProjector = new V3SearchDocumentProjector(transformer);
    EntityRegistry registry = opContext.getEntityRegistry();

    EntitySpec chart = registry.getEntitySpec("chart");
    GlobalTags tags = new GlobalTags();
    tags.setTags(new TagAssociationArray(new TagAssociation().setTag(new TagUrn("Confidential"))));
    when(event.getUrn()).thenReturn(UrnUtils.getUrn("urn:li:chart:(looker,orders)"));
    when(event.getAspectName()).thenReturn("globalTags");
    when(event.getAspectSpec()).thenReturn(chart.getAspectSpec("globalTags"));
    when(event.getEntitySpec()).thenReturn(chart);
    when(event.getRecordTemplate()).thenReturn(tags);
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    when(event.getSystemMetadata()).thenReturn(null);

    V3SearchDocumentProjector.ProjectedAspect tagsProjection =
        realProjector.projectAspect(opContext, event).orElseThrow();
    assertEquals(
        tagsProjection.aspectFields().get("tags__urn_name").get(0).asText(), "Confidential");
    assertEquals(tagsProjection.aspectFields().get("tags__urn_name").size(), 1);
    assertTrue(tagsProjection.rootFields().get("tags").isNull());
    assertEquals(tagsProjection.rootFields().get("urn_name").asText(), "looker orders");

    EntitySpec dataset = registry.getEntitySpec("dataset");
    DatasetKey datasetKey =
        new DatasetKey()
            .setPlatform(UrnUtils.getUrn("urn:li:dataPlatform:hive"))
            .setName("sales.orders")
            .setOrigin(FabricType.PROD);
    when(event.getUrn())
        .thenReturn(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD)"));
    when(event.getAspectName()).thenReturn("datasetKey");
    when(event.getAspectSpec()).thenReturn(dataset.getAspectSpec("datasetKey"));
    when(event.getEntitySpec()).thenReturn(dataset);
    when(event.getRecordTemplate()).thenReturn(datasetKey);

    V3SearchDocumentProjector.ProjectedAspect datasetProjection =
        realProjector.projectAspect(opContext, event).orElseThrow();
    assertEquals(
        datasetProjection.aspectFields().get("platform__urn_name").get(0).asText(), "hive");
    assertEquals(datasetProjection.aspectFields().get("platform__urn_name").size(), 1);
    assertTrue(
        datasetProjection.aspectFields().get("platform").asText().contains("dataPlatform:hive"));
    assertTrue(datasetProjection.rootFields().get("platform").isNull());
    assertTrue(datasetProjection.rootFields().path("urnName").isMissingNode());
    assertEquals(datasetProjection.rootFields().get("urn_name").asText(), "sales.orders");
    assertTrue(datasetProjection.rootFields().path("name").isMissingNode());
    // glossaryTermKey keeps field name id, so the shared model retains that root.
    assertEquals(datasetProjection.rootFields().get("id").asText(), "sales.orders");

    EntitySpec schemaField = registry.getEntitySpec("schemaField");
    SchemaFieldKey schemaFieldKey =
        new SchemaFieldKey()
            .setParent(
                UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD)"))
            .setFieldPath("[version=2.0].[type=string].order_id");
    when(event.getUrn())
        .thenReturn(
            UrnUtils.getUrn(
                "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD),[version=2.0].[type=string].order_id)"));
    when(event.getAspectName()).thenReturn("schemaFieldKey");
    when(event.getAspectSpec()).thenReturn(schemaField.getAspectSpec("schemaFieldKey"));
    when(event.getEntitySpec()).thenReturn(schemaField);
    when(event.getRecordTemplate()).thenReturn(schemaFieldKey);

    V3SearchDocumentProjector.ProjectedAspect fieldProjection =
        realProjector.projectAspect(opContext, event).orElseThrow();
    assertEquals(
        fieldProjection.aspectFields().get("parent__urn_name").get(0).asText(), "sales.orders");
    assertTrue(fieldProjection.rootFields().get("parent").isNull());
    assertEquals(fieldProjection.rootFields().get("urn_name").asText(), "order_id");
  }

  @Test
  public void testProjectsRootFieldsAndAspectFieldsWithRemovalTombstones() throws Exception {
    ObjectNode currentDocument = JsonNodeFactory.instance.objectNode();
    currentDocument.put("urn", urn.toString());
    currentDocument.put("name", "new name");

    ObjectNode previousDocument = JsonNodeFactory.instance.objectNode();
    previousDocument.put("urn", urn.toString());
    previousDocument.put("name", "old name");
    previousDocument.put("description", "old description");

    SystemMetadata systemMetadata = new SystemMetadata().setRunId("run-1");
    when(event.getSystemMetadata()).thenReturn(systemMetadata);
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(currentDocument));
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(previousAspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(previousDocument));

    V3SearchDocumentProjector.ProjectedAspect projectedAspect =
        projector.projectAspect(opContext, event).orElseThrow();
    ObjectNode document = projector.newEntityDocument(urn, entitySpec);
    projector.applyProjection(document, projectedAspect);

    assertEquals(document.get("urn").asText(), urn.toString());
    assertEquals(document.get("_entityType").asText(), "dataset");
    assertEquals(document.get("name").asText(), "new name");
    assertTrue(document.get("description").isNull());
    assertFalse(document.has("_systemMetadata"));
    assertFalse(document.has("_systemmetadata"));

    ObjectNode aspectNode =
        (ObjectNode) document.get(MappingConstants.ASPECTS_FIELD_NAME).get("datasetProperties");
    assertEquals(aspectNode.get("name").asText(), "new name");
    assertTrue(aspectNode.get("description").isNull());
    assertEquals(aspectNode.get("_systemMetadata").get("runId").asText(), "run-1");
    assertFalse(aspectNode.has("_systemmetadata"));
  }

  @Test
  public void testBackfillRestateOfTheKeyAspectRecordsTheCreationTime() throws Exception {
    // A backfill restates stored rows; its key aspect carries the row's creation time, which the
    // document records as it does on the upsert that created the entity. A live restate does not.
    ObjectNode keyDocument = JsonNodeFactory.instance.objectNode();
    keyDocument.put("urn", urn.toString());
    when(event.getAspectName()).thenReturn("datasetKey");
    when(aspectSpec.getName()).thenReturn("datasetKey");
    when(event.getChangeType()).thenReturn(ChangeType.RESTATE);
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenAnswer(invocation -> Optional.of(keyDocument.deepCopy()));
    when(event.getMetadataChangeLog())
        .thenReturn(
            new MetadataChangeLog()
                .setHeaders(
                    new StringMap(
                        Map.of(BackfillHeaders.MODE_HEADER_NAME, BackfillHeaders.MODE_BASELINE))));

    V3SearchDocumentProjector.ProjectedAspect backfilled =
        projector.projectAspect(opContext, event).orElseThrow();
    assertEquals(backfilled.rootFields().get("systemCreated").asLong(), 123L);

    when(event.getMetadataChangeLog()).thenReturn(new MetadataChangeLog());
    V3SearchDocumentProjector.ProjectedAspect live =
        projector.projectAspect(opContext, event).orElseThrow();
    assertFalse(live.rootFields().has("systemCreated"));
  }

  @Test
  public void testStructuredPropertiesStayRootOnly() throws Exception {
    when(aspectSpec.getName()).thenReturn(STRUCTURED_PROPERTIES_ASPECT_NAME);
    ObjectNode currentDocument = JsonNodeFactory.instance.objectNode();
    currentDocument.put("urn", urn.toString());
    currentDocument.put("structuredProperties.my_property", "value");

    when(event.getPreviousRecordTemplate()).thenReturn(null);
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(currentDocument));

    V3SearchDocumentProjector.ProjectedAspect projectedAspect =
        projector.projectAspect(opContext, event).orElseThrow();
    ObjectNode document = projector.newEntityDocument(urn, entitySpec);
    projector.applyProjection(document, projectedAspect);

    assertTrue(projectedAspect.rootOnly());
    assertEquals(document.get("structuredProperties.my_property").asText(), "value");
    assertFalse(document.has(MappingConstants.ASPECTS_FIELD_NAME));
  }

  @Test
  public void testDeleteProjectionUsesDeleteTransform() throws Exception {
    when(event.getChangeType()).thenReturn(ChangeType.DELETE);
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    ObjectNode deleteDocument = JsonNodeFactory.instance.objectNode();
    deleteDocument.put("urn", urn.toString());
    deleteDocument.set("name", JsonNodeFactory.instance.nullNode());

    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(true), eq(auditStamp)))
        .thenReturn(Optional.of(deleteDocument));

    V3SearchDocumentProjector.ProjectedAspect projectedAspect =
        projector.projectAspect(opContext, event).orElseThrow();

    assertTrue(projectedAspect.rootFields().get("name").isNull());
    assertTrue(projectedAspect.aspectFields().get("name").isNull());
  }

  @Test
  public void testProjectAspectPropagatesTransformerFailure() throws Exception {
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenThrow(new IllegalStateException("transform failed"));

    assertThrows(IllegalStateException.class, () -> projector.projectAspect(opContext, event));
  }

  @Test
  public void testProjectAspectWrapsCheckedPreviousTransformFailure() throws Exception {
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(JsonNodeFactory.instance.objectNode()));
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(previousAspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenThrow(new URISyntaxException("bad", "previous transform failed"));

    IllegalStateException exception =
        expectThrows(IllegalStateException.class, () -> projector.projectAspect(opContext, event));
    assertTrue(exception.getCause() instanceof URISyntaxException);
  }

  @Test
  public void testProjectAspectRedeliversAFailedAspectRead() throws Exception {
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenThrow(new RemoteInvocationException("gms unavailable"));

    RetryableIndexingException exception =
        expectThrows(
            RetryableIndexingException.class, () -> projector.projectAspect(opContext, event));
    assertTrue(exception.getCause() instanceof RemoteInvocationException);
  }

  @Test
  public void testProjectAspectReturnsEmptyForValidNoProjectionAspect() throws Exception {
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.empty());

    assertTrue(projector.projectAspect(opContext, event).isEmpty());
  }

  @Test
  public void testProjectSystemAspectPropagatesTransformerFailure() throws Exception {
    when(systemAspect.getRecordTemplate()).thenReturn(aspect);
    when(systemAspect.getAspectSpec()).thenReturn(aspectSpec);
    when(systemAspect.getUrn()).thenReturn(urn);
    when(systemAspect.getAuditStamp()).thenReturn(auditStamp);
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenThrow(new IllegalStateException("stored transform failed"));

    assertThrows(
        IllegalStateException.class, () -> projector.projectSystemAspect(opContext, systemAspect));
  }

  @Test
  public void testProjectSystemAspectRejectsMissingAspectSpec() {
    when(systemAspect.getRecordTemplate()).thenReturn(aspect);
    when(systemAspect.getAspectSpec()).thenReturn(null);

    assertThrows(
        IllegalStateException.class, () -> projector.projectSystemAspect(opContext, systemAspect));
  }

  @Test
  public void testProjectSystemAspectRejectsMissingRecordTemplate() {
    when(systemAspect.getRecordTemplate()).thenReturn(null);
    when(systemAspect.getAspectSpec()).thenReturn(aspectSpec);

    assertThrows(
        IllegalStateException.class, () -> projector.projectSystemAspect(opContext, systemAspect));
  }

  @Test
  public void testProjectAspectPropagatesSystemMetadataSerializationFailure() throws Exception {
    OperationContext failingContext = mock(OperationContext.class);
    ObjectMapper objectMapper = mock(ObjectMapper.class);
    when(failingContext.getObjectMapper()).thenReturn(objectMapper);
    when(failingContext.getEntityRegistry()).thenReturn(opContext.getEntityRegistry());
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    when(event.getSystemMetadata()).thenReturn(new SystemMetadata().setRunId("run-1"));
    when(searchDocumentTransformer.transformAspect(
            eq(failingContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(JsonNodeFactory.instance.objectNode()));
    when(objectMapper.readTree(anyString()))
        .thenThrow(
            new JsonProcessingException("serialization failed") {
              private static final long serialVersionUID = 1L;
            });

    IllegalStateException exception =
        expectThrows(
            IllegalStateException.class, () -> projector.projectAspect(failingContext, event));
    assertTrue(exception.getCause() instanceof JsonProcessingException);
  }

  @Test
  public void testTombstoneDocumentMarksRemovedEntity() {
    ObjectNode tombstone = projector.newTombstoneDocument(urn, entitySpec);

    assertEquals(tombstone.get("urn").asText(), urn.toString());
    assertEquals(tombstone.get("_entityType").asText(), "dataset");
    assertTrue(tombstone.get("removed").asBoolean());
    assertTrue(tombstone.get("_v3Tombstone").asBoolean());
  }

  @Test
  public void testSystemMetadataMappingMatchesProjectedFieldSpelling() {
    EntitySpec dataset = opContext.getEntityRegistry().getEntitySpec("dataset");

    Map<String, Object> mappings = AspectMappingBuilder.createAspectMappings(dataset, null, null);
    @SuppressWarnings("unchecked")
    Map<String, Object> aspectMapping = (Map<String, Object>) mappings.get("datasetProperties");
    @SuppressWarnings("unchecked")
    Map<String, Object> properties = (Map<String, Object>) aspectMapping.get("properties");
    assertTrue(properties.containsKey("_systemMetadata"));
    assertFalse(properties.containsKey("_systemmetadata"));
    @SuppressWarnings("unchecked")
    Map<String, Object> systemMetadata = (Map<String, Object>) properties.get("_systemMetadata");
    @SuppressWarnings("unchecked")
    Map<String, Object> systemMetadataProperties =
        (Map<String, Object>) systemMetadata.get("properties");

    assertEquals(V3SearchDocumentProjector.SYSTEM_METADATA_FIELD, "_systemMetadata");
    assertEquals(Set.of("aspectCreated", "aspectModified"), systemMetadataProperties.keySet());
    assertEquals(
        Set.of("actor", "time"),
        auditStampProperties(systemMetadataProperties, "aspectCreated").keySet());
    assertEquals(
        Set.of("actor", "time"),
        auditStampProperties(systemMetadataProperties, "aspectModified").keySet());
    assertIndexedSystemField(
        systemMetadataProperties, "aspectCreated", "time", "date", "_system.created.time");
    assertIndexedSystemField(
        systemMetadataProperties, "aspectCreated", "actor", "keyword", "_system.created.actor");
    assertIndexedSystemField(
        systemMetadataProperties, "aspectModified", "time", "date", "_system.modified.time");
    assertIndexedSystemField(
        systemMetadataProperties, "aspectModified", "actor", "keyword", "_system.modified.actor");
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> auditStampProperties(
      Map<String, Object> systemMetadataProperties, String stamp) {
    return (Map<String, Object>)
        ((Map<String, Object>) systemMetadataProperties.get(stamp)).get("properties");
  }

  @SuppressWarnings("unchecked")
  private static void assertIndexedSystemField(
      Map<String, Object> systemMetadataProperties,
      String field,
      String property,
      String type,
      String rootField) {
    Map<String, Object> mapping = (Map<String, Object>) systemMetadataProperties.get(field);
    if (property != null) {
      mapping =
          (Map<String, Object>) ((Map<String, Object>) mapping.get("properties")).get(property);
    }
    String name = property == null ? field : field + "." + property;
    assertEquals(mapping.get("type"), type, name);
    assertFalse(mapping.containsKey("index"), name + " stays indexed under _aspects");
    assertFalse(mapping.containsKey("doc_values"), name + " keeps doc values under _aspects");
    if (rootField == null) {
      assertFalse(mapping.containsKey("copy_to"), name);
    } else {
      assertEquals(mapping.get("copy_to"), List.of(rootField), name);
    }
  }

  @Test
  public void testSemanticContentSkipsRootEmbeddingsForEntityWithoutSemanticSearch()
      throws Exception {
    when(entitySpec.getSearchGroup()).thenReturn("default");
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    ObjectNode semanticDocument = semanticContentSearchDocument();

    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(semanticDocument));

    V3SearchDocumentProjector.ProjectedAspect projectedAspect =
        projector.projectAspect(opContext, event).orElseThrow();
    ObjectNode document = projector.newEntityDocument(urn, entitySpec);
    projector.applyProjection(document, projectedAspect);

    assertTrue(projectedAspect.rootOnly());
    assertFalse(projectedAspect.rootFields().has("embeddings"));
    assertFalse(projectedAspect.aspectFields().has("embeddings"));
    assertFalse(document.has("embeddings"));
    assertFalse(document.has(MappingConstants.ASPECTS_FIELD_NAME));
  }

  @Test
  public void testSemanticContentProjectsRootEmbeddingsWhenEnabledOnPrimary() throws Exception {
    projector = new V3SearchDocumentProjector(searchDocumentTransformer, true);
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    ObjectNode semanticDocument = semanticContentSearchDocument();

    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(semanticDocument));

    V3SearchDocumentProjector.ProjectedAspect projectedAspect =
        projector.projectAspect(opContext, event).orElseThrow();
    ObjectNode document = projector.newEntityDocument(urn, entitySpec);
    projector.applyProjection(document, projectedAspect);

    assertTrue(projectedAspect.rootOnly());
    assertTrue(projectedAspect.rootFields().has("embeddings"));
    assertFalse(projectedAspect.aspectFields().has("embeddings"));
    assertTrue(document.has("embeddings"));
    assertFalse(document.has(MappingConstants.ASPECTS_FIELD_NAME));
  }

  @Test
  public void testSemanticContentProjectsRootEmbeddingsForNonPrimarySemanticEntity()
      throws Exception {
    projector =
        new V3SearchDocumentProjector(
            searchDocumentTransformer, true, new SemanticVectorGate(Set.of("dataset"), Map.of()));
    when(entitySpec.getSearchGroup()).thenReturn("dataset");
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    ObjectNode semanticDocument = semanticContentSearchDocument();
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(semanticDocument));

    V3SearchDocumentProjector.ProjectedAspect projectedAspect =
        projector.projectAspect(opContext, event).orElseThrow();

    assertTrue(projectedAspect.rootFields().has("embeddings"));
  }

  @Test
  public void testSemanticContentDropsVectorWithWrongConfiguredDimension() throws Exception {
    projector =
        new V3SearchDocumentProjector(
            searchDocumentTransformer,
            true,
            new SemanticVectorGate(Set.of(), Map.of("test_model", 2)));
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    ObjectNode semanticDocument = semanticContentSearchDocument();
    ((ObjectNode) semanticDocument.path("embeddings").path("test_model").path("chunks").get(0))
        .set("vector", JsonNodeFactory.instance.arrayNode().add(0.1));
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(semanticDocument));

    // Bad vectors must not fail the write (poison pill); the model is dropped and the
    // lexical document still projects.
    V3SearchDocumentProjector.ProjectedAspect projected =
        projector.projectAspect(opContext, event).orElseThrow();
    assertFalse(projected.rootFields().path("embeddings").has("test_model"));
  }

  @Test
  public void testSemanticContentDropsOnlyMismatchedModelAndKeepsValidOne() throws Exception {
    projector =
        new V3SearchDocumentProjector(
            searchDocumentTransformer,
            true,
            new SemanticVectorGate(Set.of(), Map.of("test_model", 2, "second_model", 3)));
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    ObjectNode semanticDocument = semanticContentSearchDocument();
    setVector(semanticDocument, "test_model", 0.1); // wrong: expects 2 dims
    setVector(semanticDocument, "second_model", 0.3, 0.4, 0.5); // valid
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(semanticDocument));

    V3SearchDocumentProjector.ProjectedAspect projected =
        projector.projectAspect(opContext, event).orElseThrow();
    assertFalse(projected.rootFields().path("embeddings").has("test_model"));
    assertTrue(projected.rootFields().path("embeddings").has("second_model"));
  }

  @Test
  public void testRepeatedDimensionMismatchStillDropsAfterLogDedup() throws Exception {
    // The per-model rejection log is deduplicated, but every document carrying the bad model must
    // still have it dropped — the dedup must gate only the log line, never the removal.
    projector =
        new V3SearchDocumentProjector(
            searchDocumentTransformer,
            true,
            new SemanticVectorGate(Set.of(), Map.of("test_model", 2)));
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    ObjectNode semanticDocument = semanticContentSearchDocument();
    setVector(semanticDocument, "test_model", 0.1); // wrong: expects 2 dims
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(semanticDocument));

    V3SearchDocumentProjector.ProjectedAspect first =
        projector.projectAspect(opContext, event).orElseThrow();
    V3SearchDocumentProjector.ProjectedAspect second =
        projector.projectAspect(opContext, event).orElseThrow();

    assertFalse(first.rootFields().path("embeddings").has("test_model"));
    assertFalse(second.rootFields().path("embeddings").has("test_model"));
  }

  @Test
  public void testSemanticContentExcludesRetiredModelVectorAndProjectsActiveModel()
      throws Exception {
    projector =
        new V3SearchDocumentProjector(
            searchDocumentTransformer,
            true,
            new SemanticVectorGate(Set.of(), Map.of("test_model", 1)));
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    ObjectNode semanticDocument = semanticContentSearchDocument();
    setVector(semanticDocument, "test_model", 0.1);
    setVector(semanticDocument, "retired_model", 0.2);
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(semanticDocument));

    V3SearchDocumentProjector.ProjectedAspect projected =
        projector.projectAspect(opContext, event).orElseThrow();

    assertTrue(projected.rootFields().path("embeddings").has("test_model"));
    assertFalse(projected.rootFields().path("embeddings").has("retired_model"));
  }

  @Test
  public void testSemanticContentAcceptsAllConfiguredModelDimensions() throws Exception {
    projector =
        new V3SearchDocumentProjector(
            searchDocumentTransformer,
            true,
            new SemanticVectorGate(Set.of(), Map.of("test_model", 2, "second_model", 3)));
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    ObjectNode semanticDocument = semanticContentSearchDocument();
    setVector(semanticDocument, "test_model", 0.1, 0.2);
    setVector(semanticDocument, "second_model", 0.3, 0.4, 0.5);
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(semanticDocument));

    V3SearchDocumentProjector.ProjectedAspect projected =
        projector.projectAspect(opContext, event).orElseThrow();

    assertTrue(projected.rootFields().path("embeddings").has("test_model"));
    assertTrue(projected.rootFields().path("embeddings").has("second_model"));
  }

  @Test
  public void testSemanticContentSystemAspectProjectsRootEmbeddingsWhenEnabledOnPrimary()
      throws Exception {
    projector = new V3SearchDocumentProjector(searchDocumentTransformer, true);
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(systemAspect.getRecordTemplate()).thenReturn(aspect);
    when(systemAspect.getAspectSpec()).thenReturn(aspectSpec);
    when(systemAspect.getUrn()).thenReturn(urn);
    when(systemAspect.getAuditStamp()).thenReturn(auditStamp);
    when(systemAspect.getEntitySpec()).thenReturn(entitySpec);
    when(systemAspect.getSystemMetadata()).thenReturn(new SystemMetadata().setRunId("run-1"));
    ObjectNode semanticDocument = semanticContentSearchDocument();

    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(semanticDocument));

    V3SearchDocumentProjector.ProjectedAspect projectedAspect =
        projector.projectSystemAspect(opContext, systemAspect).orElseThrow();
    ObjectNode document = projector.newEntityDocument(urn, entitySpec);
    projector.applyProjection(document, projectedAspect);

    assertTrue(projectedAspect.rootOnly());
    assertTrue(projectedAspect.rootFields().has("embeddings"));
    assertFalse(projectedAspect.aspectFields().has("embeddings"));
    assertTrue(document.has("embeddings"));
    assertFalse(document.has(MappingConstants.ASPECTS_FIELD_NAME));
  }

  @Test
  public void testSemanticContentSkipsRootEmbeddingsForNonPrimarySearchGroup() throws Exception {
    projector = new V3SearchDocumentProjector(searchDocumentTransformer, true);
    when(entitySpec.getSearchGroup()).thenReturn("default");
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    ObjectNode semanticDocument = semanticContentSearchDocument();

    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(semanticDocument));

    V3SearchDocumentProjector.ProjectedAspect projectedAspect =
        projector.projectAspect(opContext, event).orElseThrow();
    ObjectNode document = projector.newEntityDocument(urn, entitySpec);
    projector.applyProjection(document, projectedAspect);

    assertTrue(projectedAspect.rootOnly());
    assertFalse(projectedAspect.rootFields().has("embeddings"));
    assertFalse(projectedAspect.aspectFields().has("embeddings"));
    assertFalse(document.has("embeddings"));
    assertFalse(document.has(MappingConstants.ASPECTS_FIELD_NAME));
  }

  @Test
  public void testSemanticContentUpdateSendsOnlyChangedProfileFields() throws Exception {
    projector =
        new V3SearchDocumentProjector(
            searchDocumentTransformer,
            true,
            new SemanticVectorGate(Set.of(), Map.of("model_a", 1, "model_b", 1)));
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(event.getPreviousRecordTemplate()).thenReturn(previousAspect);
    ObjectNode previous = embeddingDocument();
    putProfile(previous, "model_a", "hash-1", true, 0.1);
    putProfile(previous, "model_b", "hash-2", true, 0.2);
    ObjectNode current = embeddingDocument();
    putProfile(current, "model_a", "hash-9", true, 0.1);
    putProfile(current, "model_b", "hash-2", true, 0.2);
    stubSemanticDocuments(current, previous);

    V3SearchDocumentProjector.ProjectedAspect projected =
        projector.projectAspect(opContext, event, previousAspect, true).orElseThrow();
    ObjectNode embeddings = (ObjectNode) projected.rootFields().path("embeddings");

    assertFalse(embeddings.has("model_b"));
    ObjectNode modelA = (ObjectNode) embeddings.get("model_a");
    assertEquals(modelA.get("contentHash").asText(), "hash-9");
    assertFalse(modelA.has("chunks"));
    assertFalse(modelA.has("current"));
    assertFalse(modelA.has("sourceTextSha256"));
  }

  @Test
  public void testSemanticContentUpdateNullsARemovedProfileAndOmitsTheRest() throws Exception {
    projector =
        new V3SearchDocumentProjector(
            searchDocumentTransformer,
            true,
            new SemanticVectorGate(Set.of(), Map.of("model_a", 1, "model_b", 1)));
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(event.getPreviousRecordTemplate()).thenReturn(previousAspect);
    ObjectNode previous = embeddingDocument();
    putProfile(previous, "model_a", "hash-1", true, 0.1);
    putProfile(previous, "model_b", "hash-2", true, 0.2);
    ObjectNode current = embeddingDocument();
    putProfile(current, "model_a", "hash-1", true, 0.1);
    stubSemanticDocuments(current, previous);

    V3SearchDocumentProjector.ProjectedAspect projected =
        projector.projectAspect(opContext, event, previousAspect, true).orElseThrow();
    ObjectNode embeddings = (ObjectNode) projected.rootFields().path("embeddings");

    assertTrue(embeddings.get("model_b").isNull());
    assertFalse(embeddings.has("model_a"));
  }

  @Test
  public void testSemanticContentRestateNullsAbsentAndInvalidConfiguredModels() throws Exception {
    projector =
        new V3SearchDocumentProjector(
            searchDocumentTransformer,
            true,
            new SemanticVectorGate(Set.of(), Map.of("model_a", 1, "model_b", 2, "model_c", 1)));
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(event.getChangeType()).thenReturn(ChangeType.RESTATE);
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    ObjectNode current = embeddingDocument();
    putProfile(current, "model_a", "hash-1", true, 0.1); // valid (1 dim)
    putProfile(current, "model_b", "hash-2", true, 0.2); // invalid (expects 2 dims -> dropped)
    // model_c is absent from current SQL embeddings
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(current));

    V3SearchDocumentProjector.ProjectedAspect projected =
        projector.projectAspect(opContext, event, null, true).orElseThrow();
    ObjectNode embeddings = (ObjectNode) projected.rootFields().path("embeddings");

    assertTrue(embeddings.get("model_a").isObject());
    assertTrue(embeddings.get("model_b").isNull());
    assertTrue(embeddings.get("model_c").isNull());
  }

  @Test
  public void testSemanticContentOnADisabledEntityKeepsOnlyRemovals() throws Exception {
    projector =
        new V3SearchDocumentProjector(
            searchDocumentTransformer,
            true,
            new SemanticVectorGate(Set.of(), Map.of("model_a", 1, "model_b", 1)));
    when(entitySpec.getSearchGroup()).thenReturn("default");
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(event.getPreviousRecordTemplate()).thenReturn(previousAspect);
    ObjectNode previous = embeddingDocument();
    putProfile(previous, "model_a", "hash-1", true, 0.1);
    putProfile(previous, "model_b", "hash-2", true, 0.2);
    ObjectNode current = embeddingDocument();
    putProfile(current, "model_a", "hash-9", true, 0.1);
    stubSemanticDocuments(current, previous);

    ObjectNode embeddings =
        (ObjectNode)
            projector
                .projectAspect(opContext, event, previousAspect, true)
                .orElseThrow()
                .rootFields()
                .path("embeddings");

    assertTrue(embeddings.get("model_b").isNull());
    assertFalse(embeddings.has("model_a"));
  }

  @Test
  public void testSemanticContentRestateOnADisabledEntityDoesNotNullConfiguredModels()
      throws Exception {
    projector =
        new V3SearchDocumentProjector(
            searchDocumentTransformer,
            true,
            new SemanticVectorGate(Set.of(), Map.of("model_a", 1)));
    when(entitySpec.getSearchGroup()).thenReturn("default");
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(event.getChangeType()).thenReturn(ChangeType.RESTATE);
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(embeddingDocument()));

    V3SearchDocumentProjector.ProjectedAspect projected =
        projector.projectAspect(opContext, event, null, true).orElseThrow();

    assertFalse(projected.rootFields().has("embeddings"));
  }

  @Test
  public void testSemanticContentKeepsTheRemovalOfARetiredModel() throws Exception {
    projector =
        new V3SearchDocumentProjector(
            searchDocumentTransformer,
            true,
            new SemanticVectorGate(Set.of(), Map.of("model_a", 1)));
    when(aspectSpec.getName()).thenReturn("semanticContent");
    when(event.getPreviousRecordTemplate()).thenReturn(previousAspect);
    ObjectNode previous = embeddingDocument();
    putProfile(previous, "model_a", "hash-1", true, 0.1);
    putProfile(previous, "retired_model", "hash-2", true, 0.2);
    ObjectNode current = embeddingDocument();
    putProfile(current, "model_a", "hash-1", true, 0.1);
    stubSemanticDocuments(current, previous);

    ObjectNode embeddings =
        (ObjectNode)
            projector
                .projectAspect(opContext, event, previousAspect, true)
                .orElseThrow()
                .rootFields()
                .path("embeddings");

    assertTrue(embeddings.get("retired_model").isNull());
  }

  private void stubSemanticDocuments(ObjectNode current, ObjectNode previous) throws Exception {
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(current));
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(previousAspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(previous));
  }

  private ObjectNode embeddingDocument() {
    ObjectNode document = JsonNodeFactory.instance.objectNode();
    document.put("urn", urn.toString());
    document.set("embeddings", JsonNodeFactory.instance.objectNode());
    return document;
  }

  private static void putProfile(
      ObjectNode document, String modelKey, String contentHash, boolean current, double vector) {
    ObjectNode profile = JsonNodeFactory.instance.objectNode();
    profile.put("contentHash", contentHash);
    profile.put("current", current);
    profile.put("sourceTextSha256", "digest-" + modelKey);
    ObjectNode chunk = JsonNodeFactory.instance.objectNode();
    chunk.set("vector", JsonNodeFactory.instance.arrayNode().add(vector));
    profile.set("chunks", JsonNodeFactory.instance.arrayNode().add(chunk));
    ((ObjectNode) document.get("embeddings")).set(modelKey, profile);
  }

  private ObjectNode semanticContentSearchDocument() {
    ObjectNode document = JsonNodeFactory.instance.objectNode();
    document.put("urn", urn.toString());
    ObjectNode embeddings = JsonNodeFactory.instance.objectNode();
    ObjectNode model = JsonNodeFactory.instance.objectNode();
    model.set(
        "chunks", JsonNodeFactory.instance.arrayNode().add(JsonNodeFactory.instance.objectNode()));
    embeddings.set("test_model", model);
    document.set("embeddings", embeddings);
    return document;
  }

  private static void setVector(ObjectNode document, String modelKey, double... values) {
    ObjectNode embeddings = (ObjectNode) document.path("embeddings");
    ObjectNode model;
    if (embeddings.has(modelKey)) {
      model = (ObjectNode) embeddings.path(modelKey);
    } else {
      model = JsonNodeFactory.instance.objectNode();
      model.set(
          "chunks",
          JsonNodeFactory.instance.arrayNode().add(JsonNodeFactory.instance.objectNode()));
      embeddings.set(modelKey, model);
    }
    ObjectNode chunk = (ObjectNode) model.path("chunks").get(0);
    var vector = JsonNodeFactory.instance.arrayNode();
    for (double value : values) {
      vector.add(value);
    }
    chunk.set("vector", vector);
  }

  @Test
  public void testEditedDescriptionSetsSharedHasValuesWithoutARootFalse() throws Exception {
    V3SearchDocumentProjector realProjector = realProjector();
    EntityRegistry registry = opContext.getEntityRegistry();
    EntitySpec dataset = registry.getEntitySpec("dataset");
    AspectSpec editable = dataset.getAspectSpec("editableDatasetProperties");
    when(event.getEntitySpec()).thenReturn(dataset);
    when(event.getAspectSpec()).thenReturn(editable);
    when(event.getAspectName()).thenReturn(editable.getName());
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    EditableDatasetProperties properties = new EditableDatasetProperties();
    properties.setDescription("An edited description");
    when(event.getRecordTemplate()).thenReturn(properties);

    V3SearchDocumentProjector.ProjectedAspect projected =
        realProjector.projectAspect(opContext, event).orElseThrow();

    assertTrue(projected.aspectFields().get("hasDescription").booleanValue());
    assertTrue(projected.rootFields().get("hasDescription").isNull());
    assertEquals(
        projected.aspectFields().get("editedDescription").asText(), "An edited description");
  }

  @Test
  public void testProfileRowCountWritesDirectHasRowCountOnTheRoot() throws Exception {
    V3SearchDocumentProjector realProjector = realProjector();
    EntityRegistry registry = opContext.getEntityRegistry();
    EntitySpec dataset = registry.getEntitySpec("dataset");
    AspectSpec profile = dataset.getAspectSpec("datasetProfile");
    when(event.getEntitySpec()).thenReturn(dataset);
    when(event.getAspectSpec()).thenReturn(profile);
    when(event.getAspectName()).thenReturn(profile.getName());
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    DatasetProfile properties = new DatasetProfile().setTimestampMillis(1L).setRowCount(0L);
    when(event.getRecordTemplate()).thenReturn(properties);

    V3SearchDocumentProjector.ProjectedAspect projected =
        realProjector.projectAspect(opContext, event).orElseThrow();

    // A count of 0 is still a value, as in V2.
    assertTrue(projected.rootFields().get("hasRowCount").booleanValue());
    assertFalse(projected.aspectFields().has("hasRowCount"));
    assertEquals(projected.rootFields().get("rowCount").asLong(), 0L);
  }

  @Test
  public void testClearingTheOnlyDescriptionRemovesSharedHasValues() throws Exception {
    V3SearchDocumentProjector realProjector = realProjector();
    EntityRegistry registry = opContext.getEntityRegistry();
    EntitySpec dataset = registry.getEntitySpec("dataset");
    AspectSpec editable = dataset.getAspectSpec("editableDatasetProperties");
    when(event.getEntitySpec()).thenReturn(dataset);
    when(event.getAspectSpec()).thenReturn(editable);
    when(event.getAspectName()).thenReturn(editable.getName());
    EditableDatasetProperties previous = new EditableDatasetProperties();
    previous.setDescription("An edited description");
    when(event.getPreviousRecordTemplate()).thenReturn(previous);
    when(event.getRecordTemplate()).thenReturn(new EditableDatasetProperties());

    V3SearchDocumentProjector.ProjectedAspect projected =
        realProjector.projectAspect(opContext, event).orElseThrow();

    assertFalse(projected.aspectFields().has("hasDescription"));
    assertTrue(projected.rootFields().get("hasDescription").isNull());
  }

  @Test
  public void testInlineFieldDescriptionUsesTheDegreeOneBoolean() throws Exception {
    V3SearchDocumentProjector realProjector = realProjector();
    EntityRegistry registry = opContext.getEntityRegistry();
    EntitySpec dataset = registry.getEntitySpec("dataset");
    AspectSpec editableSchema = dataset.getAspectSpec("editableSchemaMetadata");
    SearchableFieldSpec columnDescription =
        editableSchema.getSearchableFieldSpecs().stream()
            .filter(
                spec ->
                    "editedFieldDescriptions".equals(spec.getSearchableAnnotation().getFieldName()))
            .findFirst()
            .orElseThrow();
    assertEquals(
        columnDescription.getSearchableAnnotation().indexedHasValuesFieldName().orElseThrow(),
        "hasDescription_1");

    when(event.getEntitySpec()).thenReturn(dataset);
    when(event.getAspectSpec()).thenReturn(editableSchema);
    when(event.getAspectName()).thenReturn(editableSchema.getName());
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    EditableSchemaMetadata metadata =
        new EditableSchemaMetadata()
            .setEditableSchemaFieldInfo(
                new EditableSchemaFieldInfoArray(
                    new EditableSchemaFieldInfo()
                        .setFieldPath("amount")
                        .setDescription("Order amount")));
    when(event.getRecordTemplate()).thenReturn(metadata);

    V3SearchDocumentProjector.ProjectedAspect projected =
        realProjector.projectAspect(opContext, event).orElseThrow();

    assertTrue(projected.aspectFields().get("hasDescription").booleanValue());
    assertTrue(projected.rootFields().get("hasDescription").isNull());
    assertFalse(projected.aspectFields().has("hasDescription_1"));
    assertFalse(projected.rootFields().has("hasDescription_1"));
  }

  @Test
  public void testAspectJsonIsStoredAndNotIndexed() throws Exception {
    EditableDatasetProperties properties = new EditableDatasetProperties();
    properties.setDescription("Order events");
    when(aspectSpec.getAspectAnnotation())
        .thenReturn(new AspectAnnotation("datasetProperties", false, false, null, 1L, true));
    when(event.getRecordTemplate()).thenReturn(properties);
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    when(event.getChangeType()).thenReturn(ChangeType.UPSERT);
    ObjectNode currentDocument = JsonNodeFactory.instance.objectNode();
    currentDocument.put("urn", urn.toString());
    currentDocument.put("description", "Order events");
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(properties), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(currentDocument));

    V3SearchDocumentProjector.ProjectedAspect projected =
        projector.projectAspect(opContext, event).orElseThrow();

    JsonNode stored =
        opContext
            .getObjectMapper()
            .readTree(
                projected.aspectFields().get(V3SearchDocumentProjector.ASPECT_JSON_FIELD).asText());
    assertEquals(stored.get("description").asText(), "Order events");
    assertFalse(projected.rootFields().has(V3SearchDocumentProjector.ASPECT_JSON_FIELD));
    assertAspectJsonNotIndexed();
  }

  @Test
  public void testAspectJsonDropsAClearedField() throws Exception {
    when(aspectSpec.getAspectAnnotation())
        .thenReturn(new AspectAnnotation("datasetProperties", false, false, null, 1L, true));
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    when(event.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(event.getRecordTemplate()).thenReturn(new EditableDatasetProperties());
    ObjectNode currentDocument = JsonNodeFactory.instance.objectNode();
    currentDocument.put("urn", urn.toString());
    when(searchDocumentTransformer.transformAspect(
            eq(opContext),
            eq(urn),
            any(EditableDatasetProperties.class),
            eq(aspectSpec),
            eq(false),
            eq(auditStamp)))
        .thenReturn(Optional.of(currentDocument));

    V3SearchDocumentProjector.ProjectedAspect projected =
        projector.projectAspect(opContext, event).orElseThrow();

    JsonNode stored =
        opContext
            .getObjectMapper()
            .readTree(
                projected.aspectFields().get(V3SearchDocumentProjector.ASPECT_JSON_FIELD).asText());
    assertFalse(stored.has("description"));
  }

  @Test
  public void testAspectJsonDeleteClearsStoredAspect() throws Exception {
    when(aspectSpec.getAspectAnnotation())
        .thenReturn(new AspectAnnotation("datasetProperties", false, false, null, 1L, true));
    when(event.getChangeType()).thenReturn(ChangeType.DELETE);
    when(event.getRecordTemplate()).thenReturn(null);
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    ObjectNode deleteDocument = JsonNodeFactory.instance.objectNode();
    deleteDocument.put("urn", urn.toString());
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), isNull(), eq(aspectSpec), eq(true), eq(auditStamp)))
        .thenReturn(Optional.of(deleteDocument));

    V3SearchDocumentProjector.ProjectedAspect projected =
        projector.projectAspect(opContext, event).orElseThrow();

    assertTrue(projected.aspectFields().get(V3SearchDocumentProjector.ASPECT_JSON_FIELD).isNull());
    assertFalse(projected.rootFields().has(V3SearchDocumentProjector.ASPECT_JSON_FIELD));
  }

  @Test
  public void testAspectJsonStaysUnsetWhenAspectDoesNotOptIn() throws Exception {
    when(aspectSpec.getAspectAnnotation())
        .thenReturn(new AspectAnnotation("datasetProperties", false, false, null, 1L, false));
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    ObjectNode currentDocument = JsonNodeFactory.instance.objectNode();
    currentDocument.put("urn", urn.toString());
    currentDocument.put("name", "orders");
    when(searchDocumentTransformer.transformAspect(
            eq(opContext), eq(urn), eq(aspect), eq(aspectSpec), eq(false), eq(auditStamp)))
        .thenReturn(Optional.of(currentDocument));

    V3SearchDocumentProjector.ProjectedAspect projected =
        projector.projectAspect(opContext, event).orElseThrow();

    assertFalse(projected.aspectFields().has(V3SearchDocumentProjector.ASPECT_JSON_FIELD));
    assertFalse(projected.rootFields().has(V3SearchDocumentProjector.ASPECT_JSON_FIELD));
  }

  private void assertAspectJsonNotIndexed() {
    AspectSpec storedAspect = mock(AspectSpec.class);
    when(storedAspect.getName()).thenReturn("datasetProperties");
    when(storedAspect.getAspectAnnotation())
        .thenReturn(new AspectAnnotation("datasetProperties", false, false, null, 1L, true));
    when(storedAspect.getSearchableFieldSpecs()).thenReturn(List.of());
    EntitySpec storedEntity = mock(EntitySpec.class);
    when(storedEntity.getAspectSpecs()).thenReturn(List.of(storedAspect));

    @SuppressWarnings("unchecked")
    Map<String, Object> aspectMapping =
        (Map<String, Object>)
            ((Map<String, Object>)
                    AspectMappingBuilder.createAspectMappings(storedEntity, Map.of(), Map.of())
                        .get("datasetProperties"))
                .get("properties");
    @SuppressWarnings("unchecked")
    Map<String, Object> stored =
        (Map<String, Object>) aspectMapping.get(V3SearchDocumentProjector.ASPECT_JSON_FIELD);
    assertEquals(stored.get("type"), "text");
    assertEquals(stored.get("index"), false);
  }

  @Test
  public void testAspectJsonReadsStringAndObject() {
    ObjectMapper mapper = opContext.getObjectMapper();
    ObjectNode aspect = mapper.createObjectNode();
    aspect.put(V3SearchDocumentProjector.ASPECT_JSON_FIELD, "{\"description\":\"orders\"}");
    assertEquals(V3SearchDocumentProjector.aspectJson(aspect), "{\"description\":\"orders\"}");

    ObjectNode objectValue = mapper.createObjectNode();
    objectValue.put("description", "orders");
    aspect.set(V3SearchDocumentProjector.ASPECT_JSON_FIELD, objectValue);
    assertEquals(V3SearchDocumentProjector.aspectJson(aspect), objectValue.toString());

    assertNull(V3SearchDocumentProjector.aspectJson(mapper.createObjectNode()));
  }

  @Test
  public void testSearchTemplateBodyIsStoredAndNotIndexed() throws Exception {
    V3SearchDocumentProjector realProjector = realProjector();
    EntityRegistry registry = opContext.getEntityRegistry();
    EntitySpec entity = registry.getEntitySpec("searchTemplate");
    AspectSpec aspect = entity.getAspectSpec("searchTemplateProperties");
    assertTrue(aspect.getAspectAnnotation().isAspectJson());
    SearchTemplateProperties properties = new SearchTemplateProperties();
    properties.setName("Fulltext");
    properties.setDialect(SearchTemplateDialect.ELASTICSEARCH);
    properties.setQuery("{ \"match_all\": {} }");
    when(event.getUrn()).thenReturn(UrnUtils.getUrn("urn:li:searchTemplate:fulltext"));
    when(event.getEntitySpec()).thenReturn(entity);
    when(event.getAspectSpec()).thenReturn(aspect);
    when(event.getAspectName()).thenReturn(aspect.getName());
    when(event.getRecordTemplate()).thenReturn(properties);
    when(event.getPreviousRecordTemplate()).thenReturn(null);
    when(event.getSystemMetadata()).thenReturn(null);
    when(event.getChangeType()).thenReturn(ChangeType.UPSERT);

    V3SearchDocumentProjector.ProjectedAspect projected =
        realProjector.projectAspect(opContext, event).orElseThrow();
    JsonNode stored =
        opContext
            .getObjectMapper()
            .readTree(
                projected.aspectFields().get(V3SearchDocumentProjector.ASPECT_JSON_FIELD).asText());
    assertEquals(stored.get("query").asText(), "{ \"match_all\": {} }");
    assertFalse(projected.rootFields().has(V3SearchDocumentProjector.ASPECT_JSON_FIELD));

    @SuppressWarnings("unchecked")
    Map<String, Object> aspectMapping =
        (Map<String, Object>)
            ((Map<String, Object>)
                    AspectMappingBuilder.createAspectMappings(entity, Map.of(), Map.of())
                        .get("searchTemplateProperties"))
                .get("properties");
    @SuppressWarnings("unchecked")
    Map<String, Object> mapping =
        (Map<String, Object>) aspectMapping.get(V3SearchDocumentProjector.ASPECT_JSON_FIELD);
    assertEquals(mapping.get("type"), "text");
    assertEquals(mapping.get("index"), false);
    assertTrue(aspectMapping.containsKey("parent"));
    assertEquals(((Map<String, Object>) aspectMapping.get("dialect")).get("type"), "keyword");
    assertEquals(((Map<String, Object>) aspectMapping.get("apiVersion")).get("type"), "integer");
    assertEquals(((Map<String, Object>) aspectMapping.get("editable")).get("type"), "boolean");
    assertFalse(aspectMapping.containsKey("query"));
  }

  @Test
  public void testStoredSearchTemplateBodySurvivesRebuild() throws Exception {
    V3SearchDocumentProjector realProjector = realProjector();
    EntityRegistry registry = opContext.getEntityRegistry();
    EntitySpec entity = registry.getEntitySpec("searchTemplate");
    AspectSpec aspect = entity.getAspectSpec("searchTemplateProperties");
    SearchTemplateProperties properties = new SearchTemplateProperties();
    properties.setName("Fulltext");
    properties.setDialect(SearchTemplateDialect.ELASTICSEARCH);
    properties.setQuery("{ \"match_all\": {} }");
    SystemAspect stored = mock(SystemAspect.class);
    when(stored.getRecordTemplate()).thenReturn(properties);
    when(stored.getAspectSpec()).thenReturn(aspect);
    when(stored.getUrn()).thenReturn(UrnUtils.getUrn("urn:li:searchTemplate:fulltext"));
    when(stored.getEntitySpec()).thenReturn(entity);
    when(stored.getAuditStamp()).thenReturn(null);
    when(stored.getSystemMetadata()).thenReturn(null);

    V3SearchDocumentProjector.ProjectedAspect projected =
        realProjector.projectSystemAspect(opContext, stored).orElseThrow();
    JsonNode storedJson =
        opContext
            .getObjectMapper()
            .readTree(
                projected.aspectFields().get(V3SearchDocumentProjector.ASPECT_JSON_FIELD).asText());
    assertEquals(storedJson.get("query").asText(), "{ \"match_all\": {} }");
    assertFalse(projected.rootFields().has(V3SearchDocumentProjector.ASPECT_JSON_FIELD));
  }

  private V3SearchDocumentProjector realProjector() {
    return new V3SearchDocumentProjector(
        new SearchDocumentTransformer(1000, 1000, 1000, false, ESUtils.KEYWORD_MAXLENGTH));
  }
}
