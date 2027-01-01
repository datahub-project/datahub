package com.linkedin.metadata.entity.ebean.batch;

import static com.linkedin.metadata.Constants.CONTAINER_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATASET_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.FORMS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.GLOBAL_TAGS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.GLOSSARY_TERMS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.IF_ENTITY_EXISTS_HEADER_NAME;
import static com.linkedin.metadata.Constants.SCHEMA_METADATA_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SUB_TYPES_ASPECT_NAME;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.FormAssociation;
import com.linkedin.common.FormAssociationArray;
import com.linkedin.common.FormPromptAssociation;
import com.linkedin.common.FormPromptAssociationArray;
import com.linkedin.common.Forms;
import com.linkedin.common.GlossaryTerms;
import com.linkedin.common.SubTypes;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.DataTemplateUtil;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.builder.FormsPatchBuilder;
import com.linkedin.metadata.aspect.patch.template.AspectTemplateEngine;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.structured.AttributedPropertyValue;
import com.linkedin.structured.AttributedPropertyValueArray;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import jakarta.json.Json;
import jakarta.json.JsonPatch;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.testng.annotations.Test;

public class PatchItemImplTest {

  private final OperationContext opContext =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private final ObjectMapper objectMapper = opContext.getObjectMapper();
  private final EntityRegistry entityRegistry = opContext.getEntityRegistry();
  private final AspectRetriever aspectRetriever = opContext.getAspectRetriever();
  private final Urn urn =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,patchTest,PROD)");
  ;
  private final AuditStamp auditStamp =
      new AuditStamp().setTime(1000L).setActor(UrnUtils.getUrn("urn:li:corpuser:testUser"));

  @Test
  public void testSimplePatch() {
    // Create a simple JSON patch
    JsonPatch patch =
        Json.createPatch(
            Json.createReader(
                    new StringReader(
                        "[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"Test description\"}]"))
                .readArray());

    // Build a PatchItemImpl
    PatchItemImpl patchItem =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .auditStamp(auditStamp)
            .patch(patch)
            .build(entityRegistry);

    // Verify the built object
    assertEquals(patchItem.getUrn(), urn);
    assertEquals(patchItem.getAspectName(), DATASET_PROPERTIES_ASPECT_NAME);
    assertEquals(patchItem.getAuditStamp(), auditStamp);
    assertEquals(patchItem.getPatch(), patch);
    assertEquals(patchItem.getChangeType(), ChangeType.PATCH);
    assertNotNull(
        patchItem.getSystemMetadata(), "System metadata should be auto-generated if not provided");
    assertNull(patchItem.getRecordTemplate(), "Record template should be null for PatchItemImpl");
  }

  @Test
  public void testBuildWithMCP() {
    // Create a MetadataChangeProposal
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(urn);
    mcp.setEntityType(DATASET_ENTITY_NAME);
    mcp.setAspectName(DATASET_PROPERTIES_ASPECT_NAME);
    mcp.setChangeType(ChangeType.PATCH);

    // Create a JSON patch array string
    JsonPatch patch =
        Json.createPatch(
            Json.createReader(
                    new StringReader(
                        "[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"Test description\"}]"))
                .readArray());
    mcp.setAspect(GenericRecordUtils.serializePatch(patch));

    // Build a PatchItemImpl with MCP
    PatchItemImpl patchItem = PatchItemImpl.builder().build(mcp, auditStamp, entityRegistry);

    // Verify the built object
    assertEquals(patchItem.getUrn(), urn);
    assertEquals(patchItem.getAspectName(), DATASET_PROPERTIES_ASPECT_NAME);
    assertEquals(patchItem.getAuditStamp(), auditStamp);
    assertNotNull(patchItem.getPatch(), "Patch should be extracted from MCP");
    assertEquals(patchItem.getMetadataChangeProposal(), mcp);
    assertEquals(patchItem.getChangeType(), ChangeType.PATCH);
  }

  @Test
  public void testBuildWithGenericJsonPatch() throws Exception {
    // Create a GenericJsonPatch
    GenericJsonPatch.PatchOp patchOp = new GenericJsonPatch.PatchOp();
    patchOp.setOp("add");
    patchOp.setPath("/tags/urn:li:platformResource:my-source/urn:li:tag:tag1");
    patchOp.setValue(
        objectMapper.convertValue(
            Map.of("tag", "urn:li:tag:tag1", "source", "urn:li:platformResource:my-source"),
            JsonNode.class));

    Map<String, List<String>> arrayPrimaryKeys = new HashMap<>();
    arrayPrimaryKeys.put("tags", List.of("attribution", "source"));

    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder()
            .patch(List.of(patchOp))
            .arrayPrimaryKeys(arrayPrimaryKeys)
            .build();

    // Create MCP with GenericJsonPatch
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(urn);
    mcp.setEntityType(DATASET_ENTITY_NAME);
    mcp.setAspectName(GLOBAL_TAGS_ASPECT_NAME);
    mcp.setChangeType(ChangeType.PATCH);
    mcp.setAspect(GenericRecordUtils.serializePatch(genericJsonPatch, objectMapper));

    // Build a PatchItemImpl with MCP containing GenericJsonPatch
    PatchItemImpl patchItem = PatchItemImpl.builder().build(mcp, auditStamp, entityRegistry);

    // Verify the built object
    assertEquals(patchItem.getUrn(), urn);
    assertEquals(patchItem.getAspectName(), GLOBAL_TAGS_ASPECT_NAME);
    assertEquals(patchItem.getAuditStamp(), auditStamp);
    assertNotNull(patchItem.getPatch(), "JsonPatch should be extracted from GenericJsonPatch");
    assertNotNull(patchItem.getGenericJsonPatch(), "GenericJsonPatch should be extracted from MCP");
    assertEquals(patchItem.getMetadataChangeProposal(), mcp);
  }

  @Test
  public void testGenericJsonPatchSurvivesMcpRoundTrip() {
    GenericJsonPatch.PatchOp patchOp = new GenericJsonPatch.PatchOp();
    patchOp.setOp("remove");
    patchOp.setPath("/tags/urn:li:tag:tag1");
    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder()
            .patch(List.of(patchOp))
            .arrayPrimaryKeys(Map.of("tags", List.of("tag")))
            .build();

    PatchItemImpl built =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
            .auditStamp(auditStamp)
            .patch(genericJsonPatch)
            .build(entityRegistry);

    PatchItemImpl roundTripped =
        PatchItemImpl.builder()
            .build(built.getMetadataChangeProposal(), auditStamp, entityRegistry);

    assertNotNull(roundTripped.getGenericJsonPatch());
    assertEquals(
        roundTripped.getGenericJsonPatch().getArrayPrimaryKeys(), Map.of("tags", List.of("tag")));
  }

  @Test
  public void testWithIfEntityExistsKeepsHeadersAndReplacesOtherCasing() {
    GenericJsonPatch.PatchOp patchOp = new GenericJsonPatch.PatchOp();
    patchOp.setOp("remove");
    patchOp.setPath("/tags/urn:li:tag:tag1");
    MetadataChangeProposal mcp =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
            .auditStamp(auditStamp)
            .patch(
                GenericJsonPatch.builder()
                    .patch(List.of(patchOp))
                    .arrayPrimaryKeys(Map.of("tags", List.of("tag")))
                    .build())
            .build(entityRegistry)
            .getMetadataChangeProposal();
    mcp.setHeaders(new StringMap(Map.of("X-Other-Header", "kept", "if-entity-exists", "false")));
    PatchItemImpl item = PatchItemImpl.builder().build(mcp, auditStamp, entityRegistry);

    PatchItemImpl guarded = PatchItemImpl.withIfEntityExists(item, entityRegistry);

    assertEquals(
        guarded.getHeaders(),
        Map.of("X-Other-Header", "kept", IF_ENTITY_EXISTS_HEADER_NAME, "true"));
    assertEquals(guarded.getHeader(IF_ENTITY_EXISTS_HEADER_NAME), Optional.of("true"));
    assertEquals(guarded.getPatch(), item.getPatch());
    assertEquals(
        guarded.getGenericJsonPatch().getArrayPrimaryKeys(), Map.of("tags", List.of("tag")));
  }

  @Test
  public void testWithIfEntityExistsSharesSystemMetadata() {
    PatchItemImpl item =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
            .auditStamp(auditStamp)
            .patch(Json.createPatchBuilder().remove("/tags/urn:li:tag:tag1").build())
            .build(entityRegistry);

    PatchItemImpl guarded = PatchItemImpl.withIfEntityExists(item, entityRegistry);

    assertEquals(guarded.getPatch(), item.getPatch());
    assertSame(guarded.getSystemMetadata(), item.getSystemMetadata());
    // Callers tag the system metadata after guarding (e.g. with a cascade id); the tag must reach
    // the proposal that is written.
    guarded.getSystemMetadata().setProperties(new StringMap(Map.of("tag", "value")));
    assertEquals(
        guarded.getMetadataChangeProposal().getSystemMetadata().getProperties().get("tag"),
        "value");
  }

  @Test
  public void testApplyPatchWithExistingRecord() throws Exception {
    // Create a JSON patch
    JsonPatch patch =
        Json.createPatch(
            Json.createReader(
                    new StringReader(
                        "[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"Test description\"}]"))
                .readArray());

    // Build a PatchItemImpl
    PatchItemImpl patchItem =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .auditStamp(auditStamp)
            .patch(patch)
            .build(entityRegistry);

    // Apply the patch
    ChangeItemImpl result = patchItem.applyPatch(new DatasetProperties(), aspectRetriever);

    // Verify the result
    assertNotNull(result);
    assertEquals(result.getUrn(), urn);
    assertEquals(result.getAspectName(), DATASET_PROPERTIES_ASPECT_NAME);
    assertEquals(
        result.getRecordTemplate(),
        new DatasetProperties().setDescription("Test description").setTags(new StringArray()));
  }

  @Test
  public void testApplyPatchWithDefaultTemplate() throws Exception {
    // Create a JSON patch
    JsonPatch patch =
        Json.createPatch(
            Json.createReader(
                    new StringReader(
                        "[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"Test description\"}]"))
                .readArray());

    // Build a PatchItemImpl
    PatchItemImpl patchItem =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .auditStamp(auditStamp)
            .patch(patch)
            .build(entityRegistry);

    // Apply the patch with no existing record
    ChangeItemImpl result = patchItem.applyPatch(null, aspectRetriever);

    // Verify the result
    assertNotNull(result);
    assertEquals(result.getUrn(), urn);
    assertEquals(result.getAspectName(), DATASET_PROPERTIES_ASPECT_NAME);
    assertEquals(
        result.getRecordTemplate(),
        new DatasetProperties()
            .setDescription("Test description")
            .setTags(new StringArray())
            .setCustomProperties(new StringMap()));
  }

  @Test(expectedExceptions = RuntimeException.class)
  public void testApplyPatchWithGenericJsonPatchAndNoExistingOrDefaultTemplate() {
    // Create a GenericJsonPatch that will force generic patching
    GenericJsonPatch.PatchOp patchOp = new GenericJsonPatch.PatchOp();
    patchOp.setOp("add");
    patchOp.setPath("/removed");
    patchOp.setValue(false);

    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder().patch(ImmutableList.of(patchOp)).forceGenericPatch(true).build();

    // Build a PatchItemImpl with GenericJsonPatch
    PatchItemImpl patchItem =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(STATUS_ASPECT_NAME)
            .auditStamp(auditStamp)
            .genericJsonPatch(genericJsonPatch)
            .build(entityRegistry);

    // This should throw RuntimeException when trying to apply patch
    // because there's no existing aspect and no default template
    patchItem.applyPatch(null, aspectRetriever);
  }

  @Test
  public void testGetMetadataChangeProposal() {
    // Create a JSON patch
    JsonPatch patch =
        Json.createPatch(
            Json.createReader(
                    new StringReader(
                        "[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"Test description\"}]"))
                .readArray());

    // Create SystemMetadata
    SystemMetadata systemMetadata = new SystemMetadata();
    systemMetadata.setRunId("test-run-id");

    // Build a PatchItemImpl
    PatchItemImpl patchItem =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .auditStamp(auditStamp)
            .systemMetadata(systemMetadata)
            .patch(patch)
            .build(entityRegistry);

    // Get the MCP
    MetadataChangeProposal mcp = patchItem.getMetadataChangeProposal();

    // Verify the MCP
    assertNotNull(mcp);
    assertEquals(mcp.getEntityUrn(), urn);
    assertEquals(mcp.getAspectName(), DATASET_PROPERTIES_ASPECT_NAME);
    assertEquals(mcp.getEntityType(), DATASET_ENTITY_NAME);
    assertEquals(mcp.getChangeType(), ChangeType.PATCH);
    assertNotNull(mcp.getAspect());
    assertEquals(mcp.getSystemMetadata(), systemMetadata);
    assertNotNull(mcp.getEntityKeyAspect());
  }

  @Test
  public void testApplyGenericPatch() throws Exception {
    // Create a GenericJsonPatch
    GenericJsonPatch.PatchOp patchOp = new GenericJsonPatch.PatchOp();
    patchOp.setOp("add");
    patchOp.setPath("/description");
    patchOp.setValue("Test description");

    List<GenericJsonPatch.PatchOp> patchOps = new ArrayList<>();
    patchOps.add(patchOp);

    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder()
            .patch(patchOps)
            .arrayPrimaryKeys(Map.of())
            .forceGenericPatch(true)
            .build();

    // Build PatchItemImpl with genericJsonPatch
    PatchItemImpl patchItem =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .auditStamp(auditStamp)
            .genericJsonPatch(genericJsonPatch)
            .patch(genericJsonPatch.getJsonPatch())
            .build(entityRegistry);

    assertNotNull(patchItem.getGenericJsonPatch());

    // Apply the generic patch
    ChangeItemImpl result = patchItem.applyPatch(new DatasetProperties(), aspectRetriever);

    // Verify the result
    assertTrue(
        DataTemplateUtil.areEqual(
            result.getRecordTemplate(),
            new DatasetProperties().setDescription("Test description")));
  }

  @Test
  public void testEqualsAndHashCode() {
    // Create two identical JSON patches
    JsonPatch patch1 =
        Json.createPatch(
            Json.createReader(
                    new StringReader(
                        "[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"Test description\"}]"))
                .readArray());
    JsonPatch patch2 =
        Json.createPatch(
            Json.createReader(
                    new StringReader(
                        "[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"Test description\"}]"))
                .readArray());

    // Create two identical system metadata objects
    SystemMetadata systemMetadata = new SystemMetadata();
    systemMetadata.setRunId("test-run-id");

    // Build two PatchItemImpl objects with the same values
    PatchItemImpl patchItem1 =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .auditStamp(auditStamp)
            .systemMetadata(systemMetadata)
            .patch(patch1)
            .build(entityRegistry);

    PatchItemImpl patchItem2 =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .auditStamp(auditStamp)
            .systemMetadata(systemMetadata)
            .patch(patch2)
            .build(entityRegistry);

    // Verify equals and hashCode
    assertTrue(patchItem1.equals(patchItem2));
    assertEquals(patchItem1.hashCode(), patchItem2.hashCode());

    // Create a different patch
    JsonPatch differentPatch =
        Json.createPatch(
            Json.createReader(
                    new StringReader(
                        "[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"Different description\"}]"))
                .readArray());

    // Build a PatchItemImpl with a different patch
    PatchItemImpl differentPatchItem =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .auditStamp(auditStamp)
            .systemMetadata(systemMetadata)
            .patch(differentPatch)
            .build(entityRegistry);

    // Verify not equal
    assertFalse(patchItem1.equals(differentPatchItem));
    assertNotEquals(patchItem1.hashCode(), differentPatchItem.hashCode());
  }

  @Test
  public void testBuildWithUnsupportedChangeType() {
    // Create a JSON patch
    JsonPatch patch =
        Json.createPatch(
            Json.createReader(
                    new StringReader(
                        "[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"Test description\"}]"))
                .readArray());

    // STATUS_ASPECT_NAME supports patch operations now
    PatchItemImpl patchItem =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(STATUS_ASPECT_NAME)
            .auditStamp(auditStamp)
            .patch(patch)
            .build(entityRegistry);

    assertNotNull(patchItem);
    assertEquals(patchItem.getAspectName(), STATUS_ASPECT_NAME);
  }

  @Test(expectedExceptions = IllegalArgumentException.class)
  public void testBuildWithNullPatch() {
    // This should throw IllegalArgumentException
    PatchItemImpl.builder()
        .urn(urn)
        .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
        .auditStamp(auditStamp)
        .patch((JsonPatch) null)
        .build(entityRegistry);
  }

  @Test
  public void testSetSystemMetadata() {
    // Create a JSON patch
    JsonPatch patch =
        Json.createPatch(
            Json.createReader(
                    new StringReader(
                        "[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"Test description\"}]"))
                .readArray());

    // Build a PatchItemImpl
    PatchItemImpl patchItem =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .auditStamp(auditStamp)
            .patch(patch)
            .build(entityRegistry);

    // Create a new SystemMetadata
    SystemMetadata newSystemMetadata = new SystemMetadata();
    newSystemMetadata.setRunId("new-run-id");

    // Set the new SystemMetadata
    patchItem.setSystemMetadata(newSystemMetadata);

    // Verify the SystemMetadata was set
    assertEquals(patchItem.getSystemMetadata(), newSystemMetadata);

    // Get the MCP and verify it has the new SystemMetadata
    MetadataChangeProposal mcp = patchItem.getMetadataChangeProposal();
    assertEquals(mcp.getSystemMetadata(), newSystemMetadata);
  }

  @Test
  public void testIsDatabaseDuplicateOf() {
    // Create two identical JSON patches
    JsonPatch patch1 =
        Json.createPatch(
            Json.createReader(
                    new StringReader(
                        "[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"Test description\"}]"))
                .readArray());
    JsonPatch patch2 =
        Json.createPatch(
            Json.createReader(
                    new StringReader(
                        "[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"Test description\"}]"))
                .readArray());
    SystemMetadata systemMetadata = SystemMetadataUtils.createDefaultSystemMetadata();

    // Build two PatchItemImpl objects with the same values
    PatchItemImpl patchItem1 =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .auditStamp(auditStamp)
            .patch(patch1)
            .systemMetadata(systemMetadata)
            .build(entityRegistry);

    PatchItemImpl patchItem2 =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .auditStamp(auditStamp)
            .patch(patch2)
            .systemMetadata(systemMetadata)
            .build(entityRegistry);

    // Verify isDatabaseDuplicateOf returns true for identical items
    assertTrue(patchItem1.isDatabaseDuplicateOf(patchItem2));

    // Create a different patch
    JsonPatch differentPatch =
        Json.createPatch(
            Json.createReader(
                    new StringReader(
                        "[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"Different description\"}]"))
                .readArray());

    // Build a PatchItemImpl with a different patch
    PatchItemImpl differentPatchItem =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .auditStamp(auditStamp)
            .patch(differentPatch)
            .build(entityRegistry);

    // Verify isDatabaseDuplicateOf returns false for different items
    assertFalse(patchItem1.isDatabaseDuplicateOf(differentPatchItem));
  }

  @Test
  public void testApplyGenericPatchWithForceFlag() throws Exception {
    // Create a GenericJsonPatch with force flag
    GenericJsonPatch.PatchOp patchOp = new GenericJsonPatch.PatchOp();
    patchOp.setOp("add");
    patchOp.setPath("/description");
    patchOp.setValue("Test description");

    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder()
            .patch(List.of(patchOp))
            .arrayPrimaryKeys(Map.of()) // Empty primary keys
            .forceGenericPatch(true) // Force generic patch
            .build();

    // Build PatchItemImpl with genericJsonPatch
    PatchItemImpl patchItem =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .auditStamp(auditStamp)
            .genericJsonPatch(genericJsonPatch)
            .patch(genericJsonPatch.getJsonPatch())
            .build(entityRegistry);

    // Apply the generic patch
    ChangeItemImpl result = patchItem.applyPatch(new DatasetProperties(), aspectRetriever);

    // Verify the result was processed by genericPatch method
    assertNotNull(result);
    assertEquals(
        "Test description", ((DatasetProperties) result.getRecordTemplate()).getDescription());
  }

  @Test
  public void testFallbackToTemplatePatchWhenGenericPatchConditionsNotMet() throws Exception {
    // Create a GenericJsonPatch with empty primary keys and force flag false
    GenericJsonPatch.PatchOp patchOp = new GenericJsonPatch.PatchOp();
    patchOp.setOp("add");
    patchOp.setPath("/description");
    patchOp.setValue("Test description");

    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder()
            .patch(List.of(patchOp))
            .arrayPrimaryKeys(Map.of()) // Empty primary keys
            .forceGenericPatch(false) // Don't force generic patch
            .build();

    // Build PatchItemImpl with genericJsonPatch
    PatchItemImpl patchItem =
        PatchItemImpl.builder()
            .urn(urn)
            .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .auditStamp(auditStamp)
            .genericJsonPatch(genericJsonPatch)
            .patch(genericJsonPatch.getJsonPatch())
            .build(entityRegistry);

    // Spies entity registry
    EntityRegistry mockRegistry = spy(entityRegistry);
    AspectTemplateEngine mockTemplateEngine = spy(entityRegistry.getAspectTemplateEngine());

    // Mock aspectRetriever to verify which method is called
    AspectRetriever mockAspectRetriever = mock(AspectRetriever.class);
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(mockRegistry);

    // Create a template engine that will return a default template
    when(mockRegistry.getAspectTemplateEngine()).thenReturn(mockTemplateEngine);

    // Apply the patch - should use template patch
    patchItem.applyPatch(new DatasetProperties(), mockAspectRetriever);

    // Verify the template engine was called (indicating template patch was used)
    verify(mockTemplateEngine).applyPatch(any(), any(), any());
  }

  /**
   * Regression test for the bug where {@code applyGenericPatch} used a bare constructor ({@code new
   * GlossaryTerms()}) as the default aspect instead of the registered template's default ({@code
   * GlossaryTermsTemplate.getDefault()}). The bare constructor produces an object without the
   * required {@code auditStamp} field, which causes validation to fail with:
   *
   * <pre>ERROR :: /auditStamp :: field is required but not found and has no default value</pre>
   *
   * <p>The scenario: a compound-key {@code GenericJsonPatch} arrives for {@code glossaryTerms} on
   * an entity that has no pre-existing aspect value (brand-new dataset).
   */
  @Test
  public void testGenericPatchForAspectWithRequiredFieldsUsesRegisteredDefault() throws Exception {
    // Build a compound-key GenericJsonPatch that adds a glossary term (no attribution source).
    GenericJsonPatch.PatchOp addOp = new GenericJsonPatch.PatchOp();
    addOp.setOp("add");
    addOp.setPath("/terms//urn:li:glossaryTerm:CustomerData");
    addOp.setValue(
        objectMapper.convertValue(
            Map.of("urn", "urn:li:glossaryTerm:CustomerData"), JsonNode.class));

    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder()
            .patch(ImmutableList.of(addOp))
            .arrayPrimaryKeys(Map.of("terms", ImmutableList.of("attribution\u241fsource", "urn")))
            .build();

    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(urn);
    mcp.setEntityType(DATASET_ENTITY_NAME);
    mcp.setAspectName(GLOSSARY_TERMS_ASPECT_NAME);
    mcp.setChangeType(ChangeType.PATCH);
    mcp.setAspect(GenericRecordUtils.serializePatch(genericJsonPatch, objectMapper));

    PatchItemImpl patchItem = PatchItemImpl.builder().build(mcp, auditStamp, entityRegistry);

    // Apply with null currentValue — simulates a brand-new entity with no existing aspect.
    // Before the fix this threw a ValidationException because auditStamp was missing.
    ChangeItemImpl result = patchItem.applyPatch(null, aspectRetriever);

    assertNotNull(result, "Patch should produce a result");
    GlossaryTerms patched = (GlossaryTerms) result.getRecordTemplate();
    assertNotNull(
        patched.getAuditStamp(),
        "auditStamp must be present — injected by the registered template default");
    assertFalse(patched.getTerms().isEmpty(), "The added term must be present");
    assertEquals(patched.getTerms().get(0).getUrn().toString(), "urn:li:glossaryTerm:CustomerData");
  }

  /**
   * A generic patch must keep the source MCP's headers and system metadata, as a template patch
   * does. Otherwise a conditional header such as If-Version-Match never reaches the pre-commit
   * validators and the write goes through unconditionally.
   */
  @Test
  public void testGenericPatchKeepsHeadersAndSystemMetadata() {
    GenericJsonPatch.PatchOp patchOp = new GenericJsonPatch.PatchOp();
    patchOp.setOp("add");
    patchOp.setPath("/description");
    patchOp.setValue("Test description");
    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder().patch(List.of(patchOp)).forceGenericPatch(true).build();

    MetadataChangeProposal mcp =
        conditionalPatchMcp(GenericRecordUtils.serializePatch(genericJsonPatch, objectMapper));
    PatchItemImpl patchItem = PatchItemImpl.builder().build(mcp, auditStamp, entityRegistry);
    assertNotNull(patchItem.getGenericJsonPatch());

    ChangeItemImpl result = patchItem.applyPatch(new DatasetProperties(), aspectRetriever);

    assertEquals(
        ((DatasetProperties) result.getRecordTemplate()).getDescription(), "Test description");
    assertEquals(result.getHeader(HTTP_HEADER_IF_VERSION_MATCH), Optional.of("999"));
    assertEquals(result.getSystemMetadata().getRunId(), "conditional-patch-run");
  }

  @Test
  public void testTemplatePatchKeepsHeadersAndSystemMetadata() {
    MetadataChangeProposal mcp =
        conditionalPatchMcp(
            GenericRecordUtils.serializePatch(
                patchOf(
                    "[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"Test description\"}]")));
    PatchItemImpl patchItem = PatchItemImpl.builder().build(mcp, auditStamp, entityRegistry);

    ChangeItemImpl result = patchItem.applyPatch(new DatasetProperties(), aspectRetriever);

    assertEquals(
        ((DatasetProperties) result.getRecordTemplate()).getDescription(), "Test description");
    assertEquals(result.getHeader(HTTP_HEADER_IF_VERSION_MATCH), Optional.of("999"));
    assertEquals(result.getSystemMetadata().getRunId(), "conditional-patch-run");
  }

  /**
   * An aspect without a registered template (a stock one here; every plugin-defined aspect is
   * another) applies plain RFC 6902 ops through the generic path.
   */
  @Test
  public void testPatchAspectWithoutTemplate() {
    assertFalse(entityRegistry.getAspectTemplateEngine().hasTemplate(SUB_TYPES_ASPECT_NAME));

    ChangeItemImpl created =
        patchFor(
                SUB_TYPES_ASPECT_NAME,
                "[{\"op\":\"add\",\"path\":\"/typeNames\",\"value\":[\"View\"]}]")
            .applyPatch(null, aspectRetriever);
    assertEquals(created.getRecordTemplate(), new SubTypes().setTypeNames(new StringArray("View")));

    // The first append to an array the aspect does not have yet creates it.
    ChangeItemImpl firstAppend =
        patchFor(
                SUB_TYPES_ASPECT_NAME,
                "[{\"op\":\"add\",\"path\":\"/typeNames/-\",\"value\":\"View\"}]")
            .applyPatch(null, aspectRetriever);
    assertEquals(firstAppend.getRecordTemplate(), created.getRecordTemplate());

    ChangeItemImpl appended =
        patchFor(
                SUB_TYPES_ASPECT_NAME,
                "[{\"op\":\"add\",\"path\":\"/typeNames/-\",\"value\":\"Table\"}]")
            .applyPatch(created.getRecordTemplate(), aspectRetriever);
    assertEquals(
        appended.getRecordTemplate(),
        new SubTypes().setTypeNames(new StringArray("View", "Table")));

    ChangeItemImpl removed =
        patchFor(SUB_TYPES_ASPECT_NAME, "[{\"op\":\"remove\",\"path\":\"/typeNames/0\"}]")
            .applyPatch(appended.getRecordTemplate(), aspectRetriever);
    assertEquals(
        removed.getRecordTemplate(), new SubTypes().setTypeNames(new StringArray("Table")));
  }

  @Test
  public void testMoveAndCopyOnAspectWithoutTemplate() {
    SubTypes stored = new SubTypes().setTypeNames(new StringArray("View", "Table"));
    assertEquals(
        patchFor(
                SUB_TYPES_ASPECT_NAME,
                "[{\"op\":\"move\",\"from\":\"/typeNames/0\",\"path\":\"/typeNames/-\"}]")
            .applyPatch(stored, aspectRetriever)
            .getRecordTemplate(),
        new SubTypes().setTypeNames(new StringArray("Table", "View")));
    assertEquals(
        patchFor(
                SUB_TYPES_ASPECT_NAME,
                "[{\"op\":\"copy\",\"from\":\"/typeNames/1\",\"path\":\"/typeNames/0\"}]")
            .applyPatch(stored, aspectRetriever)
            .getRecordTemplate(),
        new SubTypes().setTypeNames(new StringArray("Table", "View", "Table")));
    // A source path the aspect does not have is rejected like an unknown target path.
    assertThrows(
        ValidationException.class,
        () ->
            patchFor(
                    SUB_TYPES_ASPECT_NAME,
                    "[{\"op\":\"copy\",\"from\":\"/noSuchField\",\"path\":\"/typeNames/0\"}]")
                .applyPatch(stored, aspectRetriever));
  }

  /**
   * A patch to a path the aspect does not have is rejected rather than trimmed away. This is the
   * path a field-level tag on the non-editable schema produces ({@code schemaFieldInfo} only exists
   * in the editable schema); before, the write succeeded and the tag was dropped.
   */
  @Test
  public void testPatchToUnknownPathOnAspectWithoutTemplateIsRejected() {
    PatchItemImpl patchItem =
        patchFor(
            SCHEMA_METADATA_ASPECT_NAME,
            "[{\"op\":\"add\",\"path\":\"/schemaFieldInfo/col_a/globalTags/tags/urn:li:tag:my_tag\","
                + "\"value\":{\"tag\":\"urn:li:tag:my_tag\"}}]");
    ValidationException e =
        expectThrows(ValidationException.class, () -> patchItem.applyPatch(null, aspectRetriever));
    assertTrue(e.getMessage().contains("/schemaFieldInfo/col_a"), e.getMessage());
  }

  /**
   * Invalid patches on aspects without a template must surface as client errors (the API layers map
   * ValidationException and IllegalArgumentException to 4xx), not as wrapped server errors.
   */
  @Test
  public void testInvalidPatchOnAspectWithoutTemplateIsClientError() {
    assertThrows(
        ValidationException.class,
        () ->
            patchFor(
                    CONTAINER_ASPECT_NAME,
                    "[{\"op\":\"add\",\"path\":\"/container\",\"value\":\"urn:li:corpuser:not_a_container\"}]")
                .applyPatch(null, aspectRetriever));
    // A missing array is created empty, so removing an element of it is out of range.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            patchFor(SUB_TYPES_ASPECT_NAME, "[{\"op\":\"remove\",\"path\":\"/typeNames/0\"}]")
                .applyPatch(null, aspectRetriever));
    // An op the JSON patch library rejects (index out of range). The message must not quote the
    // stored aspect.
    IllegalArgumentException e =
        expectThrows(
            IllegalArgumentException.class,
            () ->
                patchFor(SUB_TYPES_ASPECT_NAME, "[{\"op\":\"remove\",\"path\":\"/typeNames/5\"}]")
                    .applyPatch(
                        new SubTypes().setTypeNames(new StringArray("storedValue")),
                        aspectRetriever));
    assertFalse(e.getMessage().contains("storedValue"), e.getMessage());
  }

  /**
   * A prompt patched under a form the asset does not have leaves that form without its urn. Record
   * validation rejects that patch.
   */
  @Test
  public void testCompletePromptUnderFormNotOnAssetIsRejected() {
    Urn formOnAsset = UrnUtils.getUrn("urn:li:form:onAsset");
    Urn formNotOnAsset = UrnUtils.getUrn("urn:li:form:notOnAsset");
    Forms stored =
        new Forms()
            .setIncompleteForms(
                new FormAssociationArray(
                    new FormAssociation()
                        .setUrn(formOnAsset)
                        .setIncompletePrompts(new FormPromptAssociationArray())
                        .setCompletedPrompts(new FormPromptAssociationArray())))
            .setCompletedForms(new FormAssociationArray());
    FormPromptAssociation prompt =
        new FormPromptAssociation().setId("prompt-1").setLastModified(auditStamp);

    PatchItemImpl underAbsentForm = completePromptPatch(formNotOnAsset, prompt);
    assertThrows(
        ValidationException.class, () -> underAbsentForm.applyPatch(stored, aspectRetriever));

    // The same prompt under the form the asset has is written.
    Forms written =
        completePromptPatch(formOnAsset, prompt)
            .applyPatch(stored, aspectRetriever)
            .getAspect(Forms.class);
    assertEquals(written.getIncompleteForms().size(), 1);
    FormAssociation form = written.getIncompleteForms().get(0);
    assertEquals(form.getUrn(), formOnAsset);
    assertEquals(form.getCompletedPrompts().size(), 1);
    assertEquals(form.getCompletedPrompts().get(0).getId(), "prompt-1");
  }

  /** forceGenericPatch skips the forms template, so an index path into the arrays still applies. */
  @Test
  public void testForcedGenericFormsPatchAppliesIndexPath() {
    Urn storedForm = UrnUtils.getUrn("urn:li:form:stored");
    Urn addedForm = UrnUtils.getUrn("urn:li:form:added");
    Forms stored =
        new Forms()
            .setIncompleteForms(new FormAssociationArray(new FormAssociation().setUrn(storedForm)))
            .setCompletedForms(new FormAssociationArray());

    GenericJsonPatch.PatchOp patchOp = new GenericJsonPatch.PatchOp();
    patchOp.setOp("add");
    patchOp.setPath("/incompleteForms/0");
    patchOp.setValue(
        objectMapper.convertValue(Map.of("urn", addedForm.toString()), JsonNode.class));
    GenericJsonPatch genericJsonPatch =
        GenericJsonPatch.builder().patch(List.of(patchOp)).forceGenericPatch(true).build();

    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(urn);
    mcp.setEntityType(DATASET_ENTITY_NAME);
    mcp.setAspectName(FORMS_ASPECT_NAME);
    mcp.setChangeType(ChangeType.PATCH);
    mcp.setAspect(GenericRecordUtils.serializePatch(genericJsonPatch, objectMapper));

    Forms written =
        PatchItemImpl.builder()
            .build(mcp, auditStamp, entityRegistry)
            .applyPatch(stored, aspectRetriever)
            .getAspect(Forms.class);

    assertEquals(written.getIncompleteForms().size(), 2);
    assertEquals(written.getIncompleteForms().get(0).getUrn(), addedForm);
    assertEquals(written.getIncompleteForms().get(1).getUrn(), storedForm);
  }

  private PatchItemImpl completePromptPatch(Urn formUrn, FormPromptAssociation prompt) {
    return PatchItemImpl.builder()
        .build(
            new FormsPatchBuilder().urn(urn).completePrompt(formUrn, prompt).build(),
            auditStamp,
            entityRegistry);
  }

  private PatchItemImpl patchFor(String aspectName, String ops) {
    return PatchItemImpl.builder().build(patchMcp(aspectName, ops), auditStamp, entityRegistry);
  }

  private MetadataChangeProposal patchMcp(String aspectName, String ops) {
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(urn);
    mcp.setEntityType(DATASET_ENTITY_NAME);
    mcp.setAspectName(aspectName);
    mcp.setChangeType(ChangeType.PATCH);
    mcp.setAspect(GenericRecordUtils.serializePatch(patchOf(ops)));
    return mcp;
  }

  private MetadataChangeProposal conditionalPatchMcp(GenericAspect patchAspect) {
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(urn);
    mcp.setEntityType(DATASET_ENTITY_NAME);
    mcp.setAspectName(DATASET_PROPERTIES_ASPECT_NAME);
    mcp.setChangeType(ChangeType.PATCH);
    mcp.setAspect(patchAspect);
    mcp.setHeaders(new StringMap(Map.of(HTTP_HEADER_IF_VERSION_MATCH, "999")));
    mcp.setSystemMetadata(new SystemMetadata().setRunId("conditional-patch-run"));
    return mcp;
  }

  // ---------------------------------------------------------------------------
  // findOversizedContent: diagnostic scan for over-long JSON names / string values.
  // Uses small thresholds + tiny inputs so the cases are fast and explicit.
  // ---------------------------------------------------------------------------

  private static JsonPatch patchOf(String json) {
    return Json.createPatch(Json.createReader(new StringReader(json)).readArray());
  }

  @Test
  public void testFindOversizedContent_normalPatch_noFindings() {
    List<PatchItemImpl.OversizedContent> found =
        PatchItemImpl.findOversizedContent(
            patchOf("[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"short\"}]"), 100, 100);
    assertTrue(found.isEmpty(), "Short keys and values must not be flagged");
  }

  @Test
  public void testFindOversizedContent_oversizedKey() {
    String longKey = "k".repeat(60);
    List<PatchItemImpl.OversizedContent> found =
        PatchItemImpl.findOversizedContent(
            patchOf(
                "[{\"op\":\"add\",\"path\":\"/customProperties/"
                    + longKey
                    + "\",\"value\":\"v\"}]"),
            50,
            50);
    assertEquals(found.size(), 1);
    assertEquals(found.get(0).kind(), PatchItemImpl.OversizedContent.Kind.NAME);
    assertEquals(found.get(0).length(), 60);
  }

  @Test
  public void testFindOversizedContent_oversizedTopLevelStringValue() {
    String longVal = "v".repeat(60);
    List<PatchItemImpl.OversizedContent> found =
        PatchItemImpl.findOversizedContent(
            patchOf("[{\"op\":\"add\",\"path\":\"/description\",\"value\":\"" + longVal + "\"}]"),
            100,
            50);
    assertEquals(found.size(), 1);
    assertEquals(found.get(0).kind(), PatchItemImpl.OversizedContent.Kind.VALUE);
    assertEquals(found.get(0).length(), 60);
    assertEquals(found.get(0).path(), "/description");
  }

  @Test
  public void testFindOversizedContent_oversizedValueNestedInObject() {
    // Recurse into an object value (e.g. queryProperties statement: { value, language }).
    String longVal = "v".repeat(60);
    List<PatchItemImpl.OversizedContent> found =
        PatchItemImpl.findOversizedContent(
            patchOf(
                "[{\"op\":\"add\",\"path\":\"/statement\",\"value\":{\"value\":\""
                    + longVal
                    + "\",\"language\":\"SQL\"}}]"),
            100,
            50);
    assertEquals(found.size(), 1);
    assertEquals(found.get(0).kind(), PatchItemImpl.OversizedContent.Kind.VALUE);
  }

  @Test
  public void testFindOversizedContent_oversizedValueNestedInArray() {
    // Recurse into an array value; only the long element is flagged.
    String longVal = "v".repeat(60);
    List<PatchItemImpl.OversizedContent> found =
        PatchItemImpl.findOversizedContent(
            patchOf("[{\"op\":\"add\",\"path\":\"/tags\",\"value\":[\"ok\",\"" + longVal + "\"]}]"),
            100,
            50);
    assertEquals(found.size(), 1);
    assertEquals(found.get(0).kind(), PatchItemImpl.OversizedContent.Kind.VALUE);
  }

  @Test
  public void testFindOversizedContent_nonStringValueIgnored() {
    // Only string values are length-checked; a large number must not be flagged.
    List<PatchItemImpl.OversizedContent> found =
        PatchItemImpl.findOversizedContent(
            patchOf("[{\"op\":\"add\",\"path\":\"/count\",\"value\":123456789012345}]"), 100, 1);
    assertTrue(found.isEmpty());
  }

  @Test
  public void testFindOversizedContent_opWithoutValueDoesNotThrow() {
    // A remove op carries no "value" — must not NPE or produce a value finding.
    List<PatchItemImpl.OversizedContent> found =
        PatchItemImpl.findOversizedContent(
            patchOf("[{\"op\":\"remove\",\"path\":\"/description\"}]"), 100, 1);
    assertTrue(found.isEmpty());
  }

  @Test
  public void testFindOversizedContent_multipleOpsMixed() {
    String longKey = "k".repeat(60);
    String longVal = "v".repeat(60);
    List<PatchItemImpl.OversizedContent> found =
        PatchItemImpl.findOversizedContent(
            patchOf(
                "[{\"op\":\"add\",\"path\":\"/a/"
                    + longKey
                    + "\",\"value\":\"v\"},"
                    + "{\"op\":\"add\",\"path\":\"/b\",\"value\":\""
                    + longVal
                    + "\"}]"),
            50,
            50);
    assertEquals(found.size(), 2);
    assertTrue(found.stream().anyMatch(c -> c.kind() == PatchItemImpl.OversizedContent.Kind.NAME));
    assertTrue(found.stream().anyMatch(c -> c.kind() == PatchItemImpl.OversizedContent.Kind.VALUE));
  }

  @Test
  public void testFindOversizedContent_keyAtThresholdNotFlagged() {
    // Boundary: a key exactly at the threshold is not flagged (the check is strictly greater-than).
    String key = "k".repeat(50);
    List<PatchItemImpl.OversizedContent> found =
        PatchItemImpl.findOversizedContent(
            patchOf(
                "[{\"op\":\"add\",\"path\":\"/customProperties/" + key + "\",\"value\":\"v\"}]"),
            50,
            50);
    assertTrue(found.isEmpty(), "A key exactly at the threshold must not be flagged");
  }

  @Test
  public void testFindOversizedContent_jsonPointerEscapedKeyDecodedInSample() {
    // JSON-Pointer escapes (~1 => '/', ~0 => '~') are decoded in the reported sample. The raw
    // segment "a~1b" x20 = 80 chars contains no real '/', so it stays one segment over the limit.
    String key = "a~1b".repeat(20);
    List<PatchItemImpl.OversizedContent> found =
        PatchItemImpl.findOversizedContent(
            patchOf(
                "[{\"op\":\"add\",\"path\":\"/customProperties/" + key + "\",\"value\":\"v\"}]"),
            50,
            50);
    assertEquals(found.size(), 1);
    assertEquals(found.get(0).kind(), PatchItemImpl.OversizedContent.Kind.NAME);
    assertTrue(
        found.get(0).sample().contains("/"), "~1 should be decoded to '/' in the reported sample");
  }

  @Test
  public void testFindOversizedContent_deeplyNestedValueFound() {
    // A string buried in object -> array -> object is still found by the recursive value scan.
    String longVal = "v".repeat(60);
    List<PatchItemImpl.OversizedContent> found =
        PatchItemImpl.findOversizedContent(
            patchOf(
                "[{\"op\":\"add\",\"path\":\"/a\",\"value\":{\"b\":[{\"c\":\""
                    + longVal
                    + "\"}]}}]"),
            100,
            50);
    assertEquals(found.size(), 1);
    assertEquals(found.get(0).kind(), PatchItemImpl.OversizedContent.Kind.VALUE);
  }

  private static final Urn RETENTION = UrnUtils.getUrn("urn:li:structuredProperty:retention");
  private static final Urn AUTOMATION = UrnUtils.getUrn("urn:li:dataHubAction:automation");

  private StructuredProperties applyStructuredPropertiesPatch(
      StructuredProperties stored, GenericJsonPatch genericJsonPatch) {
    MetadataChangeProposal mcp =
        patchMcp(STRUCTURED_PROPERTIES_ASPECT_NAME, "[]")
            .setAspect(GenericRecordUtils.serializePatch(genericJsonPatch, objectMapper));
    return PatchItemImpl.builder()
        .build(mcp, auditStamp, entityRegistry)
        .applyPatch(stored, aspectRetriever)
        .getAspect(StructuredProperties.class);
  }

  private static StructuredProperties storedRetention() {
    return new StructuredProperties()
        .setProperties(
            new StructuredPropertyValueAssignmentArray(
                new StructuredPropertyValueAssignment()
                    .setPropertyUrn(RETENTION)
                    .setValues(
                        new PrimitivePropertyValueArray(
                            PrimitivePropertyValue.create("30 days")))));
  }

  @Test
  public void testStructuredPropertiesTemplateAppliesTheKeysItClaims() {
    for (List<String> keys :
        List.of(List.of("propertyUrn"), List.of("propertyUrn", "attribution\u241fsource"))) {
      GenericJsonPatch.PatchOp op = new GenericJsonPatch.PatchOp();
      op.setOp("add");
      op.setPath("/properties/" + RETENTION + "/" + AUTOMATION);
      op.setValue(
          Map.of(
              "values",
              List.of(Map.of("string", "90 days")),
              "attribution",
              Map.of("source", AUTOMATION.toString(), "actor", "urn:li:corpuser:bot", "time", 7)));
      GenericJsonPatch patch =
          GenericJsonPatch.builder()
              .patch(List.of(op))
              .arrayPrimaryKeys(Map.of("properties", keys))
              .build();

      StructuredPropertyValueAssignment entry =
          applyStructuredPropertiesPatch(storedRetention(), patch).getProperties().get(0);

      assertEquals(entry.getValues().get(0).getString(), "30 days", keys.toString());
      assertEquals(entry.getAllAttributedValues().size(), 2, keys.toString());
    }
  }

  @Test
  public void testAttributionWithoutActorOrTimeIsRejected() {
    for (Map<String, Object> attribution :
        List.<Map<String, Object>>of(
            Map.of("source", AUTOMATION.toString(), "time", 7),
            Map.of("source", AUTOMATION.toString(), "actor", "urn:li:corpuser:bot"),
            Map.of("actor", "urn:li:corpuser:bot"))) {
      GenericJsonPatch.PatchOp op = new GenericJsonPatch.PatchOp();
      op.setOp("add");
      op.setPath("/properties/" + RETENTION);
      op.setValue(
          Map.of("values", List.of(Map.of("string", "90 days")), "attribution", attribution));
      GenericJsonPatch patch = GenericJsonPatch.builder().patch(List.of(op)).build();

      ValidationException e =
          expectThrows(
              ValidationException.class,
              () -> applyStructuredPropertiesPatch(storedRetention(), patch));

      assertTrue(e.getMessage().contains("attribution"), e.getMessage());
    }
  }

  @Test
  public void testForcedGenericPatchSkipsTheStructuredPropertiesTemplate() {
    GenericJsonPatch.PatchOp op = new GenericJsonPatch.PatchOp();
    op.setOp("add");
    op.setPath("/properties/" + RETENTION);
    op.setValue(
        Map.of(
            "propertyUrn", RETENTION.toString(), "values", List.of(Map.of("string", "60 days"))));
    GenericJsonPatch patch =
        GenericJsonPatch.builder()
            .patch(List.of(op))
            .arrayPrimaryKeys(Map.of("properties", List.of("propertyUrn")))
            .forceGenericPatch(true)
            .build();
    StructuredProperties stored = storedRetention();
    stored
        .getProperties()
        .get(0)
        .setAllAttributedValues(
            new AttributedPropertyValueArray(
                new AttributedPropertyValue().setValue(PrimitivePropertyValue.create("30 days"))));

    StructuredPropertyValueAssignment entry =
        applyStructuredPropertiesPatch(stored, patch).getProperties().get(0);

    assertEquals(entry.getValues().get(0).getString(), "60 days");
    assertFalse(entry.hasAllAttributedValues(), "the generic patch replaces the whole entry");
  }
}
