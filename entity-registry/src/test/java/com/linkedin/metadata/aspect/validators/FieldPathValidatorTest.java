package com.linkedin.metadata.aspect.validators;

import static com.linkedin.metadata.Constants.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.validation.CreateIfNotExistsValidator;
import com.linkedin.metadata.aspect.validation.FieldPathValidator;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.schema.EditableSchemaFieldInfo;
import com.linkedin.schema.EditableSchemaFieldInfoArray;
import com.linkedin.schema.EditableSchemaMetadata;
import com.linkedin.schema.SchemaField;
import com.linkedin.schema.SchemaFieldArray;
import com.linkedin.schema.SchemaFieldDataType;
import com.linkedin.schema.SchemaMetadata;
import com.linkedin.schema.StringType;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import com.linkedin.test.metadata.aspect.batch.TestPatchMCP;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.testng.annotations.BeforeTest;
import org.testng.annotations.Test;

public class FieldPathValidatorTest {

  private static final AspectPluginConfig validatorConfig =
      AspectPluginConfig.builder()
          .supportedOperations(
              Arrays.stream(ChangeType.values())
                  .map(Objects::toString)
                  .collect(Collectors.toList()))
          .className(CreateIfNotExistsValidator.class.getName())
          .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
          .enabled(true)
          .build();
  private EntityRegistry entityRegistry;
  private RetrieverContext mockRetrieverContext;
  private static final DatasetUrn TEST_DATASET_URN;
  private final FieldPathValidator test = new FieldPathValidator().setConfig(validatorConfig);

  static {
    try {
      TEST_DATASET_URN =
          DatasetUrn.createFromUrn(
              UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)"));
    } catch (URISyntaxException e) {
      throw new RuntimeException(e);
    }
  }

  @BeforeTest
  public void init() {
    entityRegistry = new TestEntityRegistry();
    AspectRetriever mockAspectRetriever = mock(AspectRetriever.class);
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(entityRegistry);
    GraphRetriever mockGraphRetriever = mock(GraphRetriever.class);
    mockRetrieverContext = mock(RetrieverContext.class);
    when(mockRetrieverContext.getAspectRetriever()).thenReturn(mockAspectRetriever);
    when(mockRetrieverContext.getGraphRetriever()).thenReturn(mockGraphRetriever);
  }

  @Test
  public void testValidateNonDuplicatedSchemaFieldPath() {
    final SchemaMetadata schema = getMockSchemaMetadataAspect(false);
    assertEquals(
        test.validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_DATASET_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_DATASET_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_DATASET_URN.getEntityType())
                                .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
                        .recordTemplate(schema)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        0);
  }

  @Test
  public void testValidateDuplicatedSchemaFieldPath() {
    final SchemaMetadata schema = getMockSchemaMetadataAspect(true);

    assertEquals(
        test.validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_DATASET_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_DATASET_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_DATASET_URN.getEntityType())
                                .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
                        .recordTemplate(schema)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1);
  }

  @Test
  public void testValidateNonDuplicatedEditableSchemaFieldPath() {
    final EditableSchemaMetadata schema = getMockEditableSchemaMetadataAspect(false);
    assertEquals(
        test.validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_DATASET_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_DATASET_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_DATASET_URN.getEntityType())
                                .getAspectSpec(EDITABLE_SCHEMA_METADATA_ASPECT_NAME))
                        .recordTemplate(schema)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        0);
  }

  @Test
  public void testValidateDuplicatedEditableSchemaFieldPath() {
    final EditableSchemaMetadata schema = getMockEditableSchemaMetadataAspect(true);

    assertEquals(
        test.validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCP.builder()
                        .changeType(ChangeType.UPSERT)
                        .urn(TEST_DATASET_URN)
                        .entitySpec(entityRegistry.getEntitySpec(TEST_DATASET_URN.getEntityType()))
                        .aspectSpec(
                            entityRegistry
                                .getEntitySpec(TEST_DATASET_URN.getEntityType())
                                .getAspectSpec(EDITABLE_SCHEMA_METADATA_ASPECT_NAME))
                        .recordTemplate(schema)
                        .build()),
                mockRetrieverContext,
                null)
            .count(),
        1);
  }

  @Test
  public void testEmptySchemaFieldPath() {
    final SchemaMetadata schema = getMockSchemaMetadataAspect(false, "");
    TestMCP testItem =
        TestMCP.builder()
            .changeType(ChangeType.UPSERT)
            .urn(TEST_DATASET_URN)
            .entitySpec(entityRegistry.getEntitySpec(TEST_DATASET_URN.getEntityType()))
            .aspectSpec(
                entityRegistry
                    .getEntitySpec(TEST_DATASET_URN.getEntityType())
                    .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
            .recordTemplate(schema)
            .build();

    Set<AspectValidationException> exceptions =
        test.validateProposed(
                OperationFingerprint.EMPTY, Set.of(testItem), mockRetrieverContext, null)
            .collect(Collectors.toSet());

    assertEquals(
        exceptions,
        Set.of(
            AspectValidationException.forItem(
                testItem, "SchemaMetadata aspect has empty field path.")));
  }

  /** A patch item is validated from its own add/replace values at the request stage. */
  @Test
  public void testValidatePatchAddEmptyFieldPathRejected() {
    String ops =
        "[{\"op\":\"add\",\"path\":\"/editableSchemaFieldInfo/col_a\",\"value\":{\"fieldPath\":\"\"}}]";
    assertEquals(
        test.validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestPatchMCP.of(TEST_DATASET_URN, EDITABLE_SCHEMA_METADATA_ASPECT_NAME, ops)),
                mockRetrieverContext,
                null)
            .count(),
        1);
  }

  @Test
  public void testValidatePatchWholeAspectDuplicatesRejected() {
    String ops =
        "[{\"op\":\"add\",\"path\":\"\",\"value\":"
            + "{\"fields\":[{\"fieldPath\":\"col_a\"},{\"fieldPath\":\"col_a\"}]}}]";
    assertEquals(
        test.validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(TestPatchMCP.of(TEST_DATASET_URN, SCHEMA_METADATA_ASPECT_NAME, ops)),
                mockRetrieverContext,
                null)
            .count(),
        1);
  }

  /**
   * With alternate MCP validation (the quickstart/docker default) a patch reaches the proposed hook
   * as a raw proposal item, not a PatchMCP — the serialized patch must be read from the MCP payload
   * itself.
   */
  @Test
  public void testValidatePatchViaProposedItemShape() {
    String serialized =
        "{\"arrayPrimaryKeys\":{\"editableSchemaFieldInfo\":[\"fieldPath\"]},\"patch\":"
            + "[{\"op\":\"add\",\"path\":\"/editableSchemaFieldInfo/col_a\","
            + "\"value\":{\"fieldPath\":\"\"}}]}";
    assertEquals(
        test.validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestPatchMCP.ofProposed(
                        TEST_DATASET_URN, EDITABLE_SCHEMA_METADATA_ASPECT_NAME, serialized)),
                mockRetrieverContext,
                null)
            .count(),
        1);
  }

  /** Sub-field ops (e.g. a tag under an existing field) and removes carry no field path. */
  @Test
  public void testValidatePatchSubFieldAndRemoveOpsIgnored() {
    String ops =
        "[{\"op\":\"add\",\"path\":\"/editableSchemaFieldInfo/col_a/globalTags\","
            + "\"value\":{\"tags\":[]}},"
            + "{\"op\":\"remove\",\"path\":\"/editableSchemaFieldInfo/col_b\"}]";
    assertEquals(
        test.validateProposed(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestPatchMCP.of(TEST_DATASET_URN, EDITABLE_SCHEMA_METADATA_ASPECT_NAME, ops)),
                mockRetrieverContext,
                null)
            .count(),
        0);
  }

  /**
   * A template-less schemaMetadata PATCH can append or rewrite a single field by array index, which
   * the proposal-time check cannot see. The patched result is checked at pre-commit.
   */
  @Test
  public void testAppliedPatchIntroducingDuplicateFieldPathRejected() {
    assertEquals(
        preCommitCount(
            appliedPatch(schemaWithPaths("col_a", "col_b"), schemaWithPaths("col_a", "col_a"))),
        1);
  }

  @Test
  public void testAppliedPatchIntroducingEmptyFieldPathRejected() {
    assertEquals(
        preCommitCount(appliedPatch(schemaWithPaths("col_a"), schemaWithPaths("col_a", ""))), 1);
    assertEquals(preCommitCount(appliedPatch(null, schemaWithPaths(""))), 1);
  }

  /** Bad data already stored must not block an unrelated patch to the same aspect. */
  @Test
  public void testAppliedPatchKeepingExistingViolationsAllowed() {
    assertEquals(
        preCommitCount(
            appliedPatch(
                schemaWithPaths("col_a", "col_a", ""),
                schemaWithPaths("col_a", "col_a", "", "col_b"))),
        0);
  }

  /** Another copy of an already duplicated or empty path is a new violation. */
  @Test
  public void testAppliedPatchRepeatingExistingViolationRejected() {
    assertEquals(
        preCommitCount(
            appliedPatch(
                schemaWithPaths("col_a", "col_a"), schemaWithPaths("col_a", "col_a", "col_a"))),
        1);
    assertEquals(
        preCommitCount(
            appliedPatch(schemaWithPaths("col_a", ""), schemaWithPaths("col_a", "", ""))),
        1);
  }

  /** Non-patch writes are checked once, as proposals. */
  @Test
  public void testPreCommitIgnoresNonPatchWrites() {
    TestMCP upsert = appliedPatch(schemaWithPaths("col_a"), schemaWithPaths("col_a", "col_a"));
    assertEquals(preCommitCount(upsert.toBuilder().metadataChangeProposal(null).build()), 0);
  }

  private long preCommitCount(TestMCP item) {
    return test.validatePreCommit(
            OperationFingerprint.EMPTY, List.<ChangeMCP>of(item), mockRetrieverContext)
        .count();
  }

  private TestMCP appliedPatch(@Nullable SchemaMetadata previous, SchemaMetadata patched) {
    SystemAspect previousSystemAspect = null;
    if (previous != null) {
      previousSystemAspect = mock(SystemAspect.class);
      when(previousSystemAspect.getRecordTemplate()).thenReturn(previous);
    }
    return TestMCP.builder()
        .changeType(ChangeType.UPSERT)
        .urn(TEST_DATASET_URN)
        .entitySpec(entityRegistry.getEntitySpec(TEST_DATASET_URN.getEntityType()))
        .aspectSpec(
            entityRegistry
                .getEntitySpec(TEST_DATASET_URN.getEntityType())
                .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME))
        .recordTemplate(patched)
        .previousSystemAspect(previousSystemAspect)
        .metadataChangeProposal(new MetadataChangeProposal().setChangeType(ChangeType.PATCH))
        .build();
  }

  private static SchemaMetadata schemaWithPaths(String... fieldPaths) {
    List<SchemaField> fields = new ArrayList<>();
    for (String fieldPath : fieldPaths) {
      fields.add(
          new SchemaField()
              .setType(
                  new SchemaFieldDataType()
                      .setType(SchemaFieldDataType.Type.create(new StringType())))
              .setNullable(false)
              .setNativeDataType("string")
              .setFieldPath(fieldPath));
    }
    return new SchemaMetadata()
        .setPlatform(TEST_DATASET_URN.getPlatformEntity())
        .setFields(new SchemaFieldArray(fields));
  }

  private static SchemaMetadata getMockSchemaMetadataAspect(boolean duplicateFields) {
    return getMockSchemaMetadataAspect(duplicateFields, null);
  }

  private static SchemaMetadata getMockSchemaMetadataAspect(
      boolean duplicateFields, @Nullable String fieldPath) {
    List<SchemaField> fields = new ArrayList<>();
    fields.add(
        new SchemaField()
            .setType(
                new SchemaFieldDataType()
                    .setType(SchemaFieldDataType.Type.create(new StringType())))
            .setNullable(false)
            .setNativeDataType("string")
            .setFieldPath(fieldPath == null ? "test" : fieldPath));

    if (duplicateFields) {
      fields.add(
          new SchemaField()
              .setType(
                  new SchemaFieldDataType()
                      .setType(SchemaFieldDataType.Type.create(new StringType())))
              .setNullable(false)
              .setNativeDataType("string")
              .setFieldPath(fieldPath == null ? "test" : fieldPath));
    }

    return new SchemaMetadata()
        .setPlatform(TEST_DATASET_URN.getPlatformEntity())
        .setFields(new SchemaFieldArray(fields));
  }

  private static EditableSchemaMetadata getMockEditableSchemaMetadataAspect(
      boolean duplicateFields) {

    List<EditableSchemaFieldInfo> fields = new ArrayList<>();
    fields.add(new EditableSchemaFieldInfo().setFieldPath("test"));

    if (duplicateFields) {
      fields.add(new EditableSchemaFieldInfo().setFieldPath("test"));
    }

    return new EditableSchemaMetadata()
        .setEditableSchemaFieldInfo(new EditableSchemaFieldInfoArray(fields));
  }
}
