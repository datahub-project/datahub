package com.linkedin.metadata.entity.validation;

import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.linkedin.common.FabricType;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.ByteString;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.dataset.UpstreamLineage;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.key.DatasetKey;
import com.linkedin.metadata.key.SchemaFieldKey;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.schema.SchemaMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.nio.charset.StandardCharsets;
import org.testng.annotations.Test;

public class ValidationApiUtilsTest {
  private final OperationContext opContext =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private final EntityRegistry entityRegistry = opContext.getEntityRegistry();
  private final Urn validUrn =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mongodb,adoption.pet_profiles,PROD)");

  @Test
  public void testValidateOrThrow_ValidRecord() {
    // No validation exception should be thrown
    ValidationApiUtils.validateOrThrow(new DatasetProperties());
  }

  @Test(expectedExceptions = ValidationException.class)
  public void testValidateOrThrow_InvalidRecord() {
    RecordTemplate recordTemplate = new DatasetProperties();
    // Set up the invalid record
    recordTemplate.data().put("INVALID", "foobar");

    ValidationApiUtils.validateOrThrow(recordTemplate);
  }

  /** A value of the wrong shape (an object where an array is declared) is a client error. */
  @Test(expectedExceptions = ValidationException.class)
  public void testValidateTrimOrThrow_WrongShape() {
    DataMap data = new DataMap();
    data.put("tags", new DataMap());
    ValidationApiUtils.validateTrimOrThrow(new DatasetProperties(data));
  }

  @Test
  public void testValidateTrimOrThrow_InvalidRecord() {
    RecordTemplate recordTemplate = new DatasetProperties();
    // Set up the invalid record
    recordTemplate.data().put("INVALID", "foobar");

    ValidationApiUtils.validateTrimOrThrow(recordTemplate);
    assertFalse(recordTemplate.data().containsKey("INVALID"));
  }

  @Test
  public void testValidateUrn_ValidUrn() {
    Urn result = ValidationApiUtils.validateUrn(entityRegistry, validUrn);
    assertEquals(result, validUrn);
  }

  @Test(expectedExceptions = ValidationException.class)
  public void testValidateUrn_NullUrn() {
    ValidationApiUtils.validateUrn(entityRegistry, null);
  }

  @Test
  public void testValidateEntity_ValidEntityType() {
    EntitySpec result = ValidationApiUtils.validateEntity(entityRegistry, "dataset");
    assertEquals(result, entityRegistry.getEntitySpec("dataset"));
  }

  @Test(expectedExceptions = ValidationException.class)
  public void testValidateEntity_InvalidEntityType() {
    ValidationApiUtils.validateEntity(entityRegistry, "invalidEntity");
  }

  @Test
  public void testValidateAspect_ValidAspect() {
    EntitySpec entitySpec = entityRegistry.getEntitySpec("dataset");
    AspectSpec result = ValidationApiUtils.validateAspect(entitySpec, "datasetProperties");
    assertEquals(result, entitySpec.getAspectSpec("datasetProperties"));
  }

  @Test(expectedExceptions = ValidationException.class)
  public void testValidateAspect_InvalidAspect() {
    EntitySpec entitySpec = entityRegistry.getEntitySpec("dataset");
    ValidationApiUtils.validateAspect(entitySpec, "invalidAspect");
  }

  @Test(expectedExceptions = UnsupportedOperationException.class)
  public void testValidateAspect_NullAspectName() {
    EntitySpec entitySpec = entityRegistry.getEntitySpec("dataset");
    ValidationApiUtils.validateAspect(entitySpec, null);
  }

  @Test(expectedExceptions = UnsupportedOperationException.class)
  public void testValidateAspect_EmptyAspectName() {
    EntitySpec entitySpec = entityRegistry.getEntitySpec("dataset");
    ValidationApiUtils.validateAspect(entitySpec, "");
  }

  @Test(expectedExceptions = UnsupportedOperationException.class)
  public void testValidateMCP_NullMCP() {
    ValidationApiUtils.validateMCP(entityRegistry, null);
  }

  @Test
  public void testValidateMCP_WithEntityUrn() {
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(validUrn);
    mcp.setEntityType("dataset");
    mcp.setAspectName("datasetProperties");

    EntityRegistry mockEntityRegistry = spy(entityRegistry);
    MetadataChangeProposal result = ValidationApiUtils.validateMCP(mockEntityRegistry, mcp);

    verify(mockEntityRegistry, times(3)).getEntitySpec("dataset");
    assertEquals(result, mcp);
  }

  @Test
  public void testValidateMCP_WithoutEntityUrn() {
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityType("dataset");
    mcp.setAspectName("datasetProperties");
    mcp.setEntityKeyAspect(
        GenericRecordUtils.serializeAspect(
            new DatasetKey()
                .setPlatform(UrnUtils.getUrn("urn:li:dataPlatform:mongodb"))
                .setName("adoption.pet_profiles")
                .setOrigin(FabricType.PROD)));

    EntityRegistry mockEntityRegistry = spy(entityRegistry);
    MetadataChangeProposal result = ValidationApiUtils.validateMCP(mockEntityRegistry, mcp);

    verify(mockEntityRegistry, times(3)).getEntitySpec("dataset");
    assertEquals(result.getEntityUrn(), validUrn);
  }

  @Test
  public void testValidateMCP_EntityTypesCaseInsensitiveMatch() {
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(validUrn);
    mcp.setEntityType("DATASET");
    mcp.setAspectName("datasetProperties");

    MetadataChangeProposal result = ValidationApiUtils.validateMCP(entityRegistry, mcp);

    // Verify the MCP's entity type was corrected
    assertEquals(result.getEntityType(), "dataset");
  }

  @Test
  public void testValidateMCP_SuccessfulValidation() {
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(validUrn);
    mcp.setEntityType("dataset");
    mcp.setAspectName("datasetProperties");

    MetadataChangeProposal result = ValidationApiUtils.validateMCP(entityRegistry, mcp);

    assertEquals(result, mcp);
  }

  @Test
  public void testNormalizedEqual_IgnoresIntegerLongMismatchForAuditStampTimeDefaults() {
    SchemaMetadata oldAspect = createSchemaMetadataWithAuditStampDefaults();
    SchemaMetadata newAspect = createSchemaMetadataWithAuditStampDefaults();

    ((DataMap) oldAspect.data().get("created")).put("time", Integer.valueOf(0));
    ((DataMap) oldAspect.data().get("lastModified")).put("time", Integer.valueOf(0));
    newAspect.getCreated().setTime(0L);
    newAspect.getLastModified().setTime(0L);

    assertTrue(ValidationApiUtils.normalizedEqual(oldAspect, newAspect));
  }

  /** A mocked registry returns null from getRetiredNames(): it retires nothing. */
  @Test
  public void testFindRetired_RegistryWithoutAListRetiresNothing() {
    EntityRegistry mocked = mock(EntityRegistry.class);

    assertTrue(
        ValidationApiUtils.findRetired(mocked, RetiredNamesForTests.RETIRED_ENTITY_TYPE, null)
            .isEmpty());
  }

  @Test
  public void testFindRetired_UrnWhoseKeyHoldsARetiredType() {
    EntityRegistry retiring = spy(entityRegistry);
    doReturn(RetiredNamesForTests.TOMBSTONE).when(retiring).getRetiredNames();
    Urn fieldOfRetired =
        UrnUtils.getUrn(
            "urn:li:schemaField:(" + RetiredNamesForTests.RETIRED_ENTITY_URN + ",col_a)");
    Urn fieldOfDataset = UrnUtils.getUrn("urn:li:schemaField:(" + validUrn + ",col_a)");

    assertEquals(
        ValidationApiUtils.findRetiredInKey(retiring, fieldOfRetired)
            .map(RetiredNameException::getRetiredName),
        java.util.Optional.of(RetiredNamesForTests.RETIRED_ENTITY_TYPE));
    assertTrue(ValidationApiUtils.findRetiredInKey(retiring, fieldOfDataset).isEmpty());

    MetadataChangeProposal proposal = new MetadataChangeProposal();
    proposal.setEntityUrn(fieldOfRetired);
    proposal.setEntityType("schemaField");
    proposal.setAspectName("documentation");
    assertTrue(ValidationApiUtils.findRetired(retiring, proposal).isPresent());
    assertThrows(
        RetiredNameException.class,
        () -> ValidationApiUtils.validateNotRetired(retiring, fieldOfRetired, "documentation"));
    ValidationApiUtils.validateNotRetired(retiring, fieldOfDataset, "documentation");
  }

  /**
   * A proposal that names its urn only through its key aspect gets the answer its urn would get,
   * and the lookup neither changes the proposal nor throws on a key it can't read.
   */
  @Test
  public void testFindRetired_ProposalNamingItsUrnOnlyThroughItsKey() {
    EntityRegistry retiring = spy(entityRegistry);
    doReturn(RetiredNamesForTests.TOMBSTONE).when(retiring).getRetiredNames();

    MetadataChangeProposal fieldOfRetired =
        keyOnlySchemaFieldDelete(UrnUtils.getUrn(RetiredNamesForTests.RETIRED_ENTITY_URN));
    assertEquals(
        ValidationApiUtils.findRetired(retiring, fieldOfRetired)
            .map(RetiredNameException::getRetiredName),
        java.util.Optional.of(RetiredNamesForTests.RETIRED_ENTITY_TYPE));
    assertFalse(fieldOfRetired.hasEntityUrn());

    assertTrue(
        ValidationApiUtils.findRetired(retiring, keyOnlySchemaFieldDelete(validUrn)).isEmpty());

    MetadataChangeProposal unreadableKey =
        keyOnlySchemaFieldDelete(validUrn)
            .setEntityKeyAspect(
                new GenericAspect()
                    .setValue(ByteString.copyString("{not json", StandardCharsets.UTF_8))
                    .setContentType("application/json"));
    assertTrue(ValidationApiUtils.findRetired(retiring, unreadableKey).isEmpty());
  }

  private static MetadataChangeProposal keyOnlySchemaFieldDelete(Urn parent) {
    return new MetadataChangeProposal()
        .setEntityType("schemaField")
        .setEntityKeyAspect(
            GenericRecordUtils.serializeAspect(
                new SchemaFieldKey().setParent(parent).setFieldPath("col_a")))
        .setAspectName("status")
        .setChangeType(ChangeType.DELETE);
  }

  /** The delete message names the tombstone as the immediate-delete setting lists it. */
  @Test
  public void testDeleteMessage_NamesTheTombstoneKey() {
    assertTrue(
        new RetiredNameException("constraint", null)
            .getDeleteMessage()
            .contains("constraint is in SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_IMMEDIATE_DELETE"));
    assertTrue(
        new RetiredNameException("dataset", "oldAspect")
            .getDeleteMessage()
            .contains("dataset.oldAspect is in"));
  }

  @Test
  public void testNormalizedEqual_IgnoresIntegerLongMismatchForNestedUpstreamAuditStampDefaults() {
    UpstreamLineage oldAspect = createUpstreamLineageWithAuditStampDefaults();
    UpstreamLineage newAspect = createUpstreamLineageWithAuditStampDefaults();

    setUpstreamAuditStampTimes(oldAspect.data(), Integer.valueOf(0));
    setUpstreamAuditStampTimes(newAspect.data(), Long.valueOf(0));

    assertTrue(ValidationApiUtils.normalizedEqual(oldAspect, newAspect));
  }

  @Test
  public void testNormalizedEqual_IgnoresIntegerLongMismatchForSchemaMetadataVersion() {
    SchemaMetadata oldAspect = createSchemaMetadataWithAuditStampDefaults();
    SchemaMetadata newAspect = createSchemaMetadataWithAuditStampDefaults();

    oldAspect.data().put("version", Integer.valueOf(0));
    newAspect.data().put("version", Long.valueOf(0));

    assertTrue(ValidationApiUtils.normalizedEqual(oldAspect, newAspect));
  }

  private static SchemaMetadata createSchemaMetadataWithAuditStampDefaults() {
    String rawSchemaMetadataString =
        "{\"platformSchema\":{\"com.linkedin.schema.KafkaSchema\":{\"documentSchemaType\":\"AVRO\",\"documentSchema\":\"{\\\"type\\\":\\\"record\\\",\\\"name\\\":\\\"SampleHiveSchema\\\",\\\"namespace\\\":\\\"com.linkedin.dataset\\\",\\\"doc\\\":\\\"Sample Hive dataset\\\",\\\"fields\\\":[{\\\"name\\\":\\\"field_foo\\\",\\\"type\\\":[\\\"string\\\"]}]\"}},\"created\":{\"actor\":\"urn:li:corpuser:jdoe\",\"time\":0},\"lastModified\":{\"actor\":\"urn:li:corpuser:jdoe\",\"time\":0},\"fields\":[{\"nullable\":false,\"fieldPath\":\"user_id\",\"description\":\"Id of the user created\",\"isPartOfKey\":false,\"type\":{\"type\":{\"com.linkedin.schema.BooleanType\":{}}},\"recursive\":false,\"nativeDataType\":\"varchar(100)\"}],\"schemaName\":\"SampleHiveSchema\",\"version\":0,\"hash\":\"\",\"platform\":\"urn:li:dataPlatform:hive\"}";
    return GenericRecordUtils.deserializeAspect(
        ByteString.copyString(rawSchemaMetadataString, StandardCharsets.UTF_8),
        "application/json",
        SchemaMetadata.class);
  }

  private static UpstreamLineage createUpstreamLineageWithAuditStampDefaults() {
    String rawUpstreamLineageString =
        "{\"upstreams\":[{\"type\":\"TRANSFORMED\",\"auditStamp\":{\"actor\":\"urn:li:corpuser:unknown\",\"time\":0},\"dataset\":\"urn:li:dataset:(urn:li:dataPlatform:test,example.upstream_one,PROD)\"},{\"type\":\"TRANSFORMED\",\"auditStamp\":{\"actor\":\"urn:li:corpuser:unknown\",\"time\":0},\"dataset\":\"urn:li:dataset:(urn:li:dataPlatform:test,example.upstream_two,PROD)\"}]}";
    return GenericRecordUtils.deserializeAspect(
        ByteString.copyString(rawUpstreamLineageString, StandardCharsets.UTF_8),
        "application/json",
        UpstreamLineage.class);
  }

  private static void setUpstreamAuditStampTimes(DataMap aspectData, Number timeValue) {
    DataList upstreams = (DataList) aspectData.get("upstreams");
    for (Object upstream : upstreams) {
      DataMap upstreamMap = (DataMap) upstream;
      DataMap auditStamp = (DataMap) upstreamMap.get("auditStamp");
      auditStamp.put("time", timeValue);
    }
  }
}
