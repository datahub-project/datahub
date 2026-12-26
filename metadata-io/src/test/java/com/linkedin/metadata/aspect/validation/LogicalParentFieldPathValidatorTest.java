package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.LOGICAL_PARENT_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SCHEMA_METADATA_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.Mockito.eq;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Edge;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.Aspect;
import com.linkedin.logical.LogicalParent;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.SchemaFieldUtils;
import com.linkedin.schema.SchemaField;
import com.linkedin.schema.SchemaFieldArray;
import com.linkedin.schema.SchemaMetadata;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import com.linkedin.test.metadata.aspect.batch.TestPatchMCP;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class LogicalParentFieldPathValidatorTest {

  private static final Urn PARENT_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:logical,model,PROD)");
  private static final Urn CHILD_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:snowflake,db.t,PROD)");

  private final EntityRegistry registry =
      TestOperationContexts.systemContextNoSearchAuthorization().getEntityRegistry();

  private LogicalParentFieldPathValidator validator;
  private CachingAspectRetriever mockAspectRetriever;
  private RetrieverContext retrieverContext;

  private final Map<Urn, Aspect> schemaAspects = new HashMap<>();

  @BeforeMethod
  public void setup() {
    validator = LogicalParentFieldPathValidator.create();
    mockAspectRetriever = Mockito.mock(CachingAspectRetriever.class);
    schemaAspects.clear();
    Mockito.doAnswer(
            invocation -> {
              Set<Urn> requested = invocation.getArgument(1);
              Map<Urn, Map<String, Aspect>> result = new HashMap<>();
              requested.stream()
                  .filter(schemaAspects::containsKey)
                  .forEach(
                      urn ->
                          result.put(
                              urn, Map.of(SCHEMA_METADATA_ASPECT_NAME, schemaAspects.get(urn))));
              return result;
            })
        .when(mockAspectRetriever)
        .getLatestAspectObjects(
            any(OperationFingerprint.class), anySet(), eq(Set.of(SCHEMA_METADATA_ASPECT_NAME)));
    retrieverContext =
        io.datahubproject.metadata.context.RetrieverContext.builder()
            .searchRetriever(Mockito.mock(SearchRetriever.class))
            .graphRetriever(Mockito.mock(GraphRetriever.class))
            .cachingAspectRetriever(mockAspectRetriever)
            .build();
  }

  private SchemaMetadata schema(String... fieldPaths) {
    SchemaFieldArray fields = new SchemaFieldArray();
    for (String path : fieldPaths) {
      fields.add(new SchemaField().setFieldPath(path));
    }
    return new SchemaMetadata().setFields(fields);
  }

  private void stubSchema(Urn datasetUrn, String... fieldPaths) {
    schemaAspects.put(datasetUrn, new Aspect(schema(fieldPaths).data()));
  }

  private BatchItem proposedSchema(Urn dataset, String... fields) {
    return TestMCP.ofOneUpsertItem(dataset, schema(fields), registry).iterator().next();
  }

  private List<AspectValidationException> validateBatch(BatchItem... items) {
    return validator
        .validateProposed(OperationFingerprint.EMPTY, List.of(items), retrieverContext, null)
        .toList();
  }

  private BatchItem columnLink(String childField, String parentField) {
    Urn childFieldUrn = SchemaFieldUtils.generateSchemaFieldUrn(CHILD_DATASET, childField);
    Urn parentFieldUrn = SchemaFieldUtils.generateSchemaFieldUrn(PARENT_DATASET, parentField);
    LogicalParent aspect =
        new LogicalParent().setParent(new Edge().setDestinationUrn(parentFieldUrn));
    return TestMCP.ofOneUpsertItem(childFieldUrn, aspect, registry).stream().findFirst().get();
  }

  @Test
  public void testProposedSchemasAreVisibleInEitherOrder() {
    BatchItem parent = proposedSchema(PARENT_DATASET, "key");
    BatchItem child = proposedSchema(CHILD_DATASET, "id");
    BatchItem link = columnLink("id", "key");

    Assert.assertTrue(validateBatch(parent, child, link).isEmpty());
    Assert.assertTrue(validateBatch(link, child, parent).isEmpty());
    Mockito.verifyNoInteractions(mockAspectRetriever);
  }

  @Test
  public void testOnlyMissingSchemaIsRead() {
    stubSchema(PARENT_DATASET, "key");
    stubSchema(CHILD_DATASET, "old");
    Assert.assertTrue(
        validateBatch(columnLink("id", "key"), proposedSchema(CHILD_DATASET, "id")).isEmpty());
    Mockito.verify(mockAspectRetriever)
        .getLatestAspectObjects(
            any(OperationFingerprint.class),
            eq(Set.of(PARENT_DATASET)),
            eq(Set.of(SCHEMA_METADATA_ASPECT_NAME)));
  }

  @Test
  public void testProposedSchemaDoesNotRetainRemovedFields() {
    stubSchema(PARENT_DATASET, "removed");
    List<AspectValidationException> errors =
        validateBatch(
            proposedSchema(CHILD_DATASET, "id"),
            columnLink("id", "removed"),
            proposedSchema(PARENT_DATASET, "replacement"));
    Assert.assertEquals(errors.size(), 1);
    Assert.assertTrue(
        errors.get(0).getMessage().contains("Field path 'removed' not found on parent"));
    Mockito.verifyNoInteractions(mockAspectRetriever);
  }

  @Test
  public void testEmptyProposedSchemaDoesNotFallBackToStoredFields() {
    stubSchema(CHILD_DATASET, "id");
    List<AspectValidationException> errors =
        validateBatch(
            proposedSchema(CHILD_DATASET),
            columnLink("id", "key"),
            proposedSchema(PARENT_DATASET, "key"));
    Assert.assertEquals(errors.size(), 1);
    Assert.assertTrue(errors.get(0).getMessage().contains("Field path 'id' not found on child"));
    Mockito.verifyNoInteractions(mockAspectRetriever);
  }

  @Test
  public void testSchemaPatchIsNotACompleteSchema() {
    stubSchema(CHILD_DATASET, "id");
    BatchItem patch =
        TestPatchMCP.of(
            CHILD_DATASET,
            SCHEMA_METADATA_ASPECT_NAME,
            "[{\"op\":\"replace\",\"path\":\"/version\",\"value\":1}]");
    Assert.assertTrue(
        validateBatch(patch, proposedSchema(PARENT_DATASET, "key"), columnLink("id", "key"))
            .isEmpty());
    Mockito.verify(mockAspectRetriever)
        .getLatestAspectObjects(
            any(OperationFingerprint.class),
            eq(Set.of(CHILD_DATASET)),
            eq(Set.of(SCHEMA_METADATA_ASPECT_NAME)));
  }

  @Test
  public void testSchemaWithoutLinkNeedsNoReads() {
    Assert.assertTrue(validateBatch(proposedSchema(CHILD_DATASET, "id")).isEmpty());
    Mockito.verifyNoInteractions(mockAspectRetriever);
  }

  @Test
  public void testValidWhenBothFieldPathsExist() {
    stubSchema(CHILD_DATASET, "id");
    stubSchema(PARENT_DATASET, "id");

    List<AspectValidationException> exceptions =
        validator
            .validateProposedAspects(
                OperationFingerprint.EMPTY, List.of(columnLink("id", "id")), retrieverContext)
            .toList();

    Assert.assertTrue(exceptions.isEmpty());
  }

  @Test
  public void testRejectsWhenParentFieldMissing() {
    stubSchema(CHILD_DATASET, "id");
    stubSchema(PARENT_DATASET, "other");

    List<AspectValidationException> exceptions =
        validator
            .validateProposedAspects(
                OperationFingerprint.EMPTY, List.of(columnLink("id", "id")), retrieverContext)
            .toList();

    Assert.assertFalse(exceptions.isEmpty());
  }

  @Test
  public void testRejectsWhenChildFieldMissing() {
    stubSchema(CHILD_DATASET, "other");
    stubSchema(PARENT_DATASET, "id");

    List<AspectValidationException> exceptions =
        validator
            .validateProposedAspects(
                OperationFingerprint.EMPTY, List.of(columnLink("id", "id")), retrieverContext)
            .toList();

    Assert.assertFalse(exceptions.isEmpty());
  }

  @Test
  public void testIgnoresUnlink() {
    // An unlink writes a LogicalParent with no parent edge; it must not be validated (and must not
    // read any schema).
    LogicalParent unlink = new LogicalParent();
    Urn childFieldUrn = SchemaFieldUtils.generateSchemaFieldUrn(CHILD_DATASET, "id");
    BatchItem item =
        TestMCP.ofOneUpsertItem(childFieldUrn, unlink, registry).stream().findFirst().get();

    List<AspectValidationException> exceptions =
        validator
            .validateProposedAspects(OperationFingerprint.EMPTY, List.of(item), retrieverContext)
            .toList();

    Assert.assertTrue(exceptions.isEmpty());
    Mockito.verifyNoInteractions(mockAspectRetriever);
  }

  /** A parent edge set via patch is validated from the patch's own value at the request stage. */
  @Test
  public void testPatchParentEdgeValidated() {
    stubSchema(CHILD_DATASET, "id");
    stubSchema(PARENT_DATASET, "other");

    Urn childFieldUrn = SchemaFieldUtils.generateSchemaFieldUrn(CHILD_DATASET, "id");
    Urn parentFieldUrn = SchemaFieldUtils.generateSchemaFieldUrn(PARENT_DATASET, "id");
    String ops =
        "[{\"op\":\"add\",\"path\":\"/parent\",\"value\":{\"destinationUrn\":\""
            + parentFieldUrn
            + "\"}}]";

    List<AspectValidationException> exceptions =
        validator
            .validateProposedAspects(
                OperationFingerprint.EMPTY,
                List.of(TestPatchMCP.of(childFieldUrn, LOGICAL_PARENT_ASPECT_NAME, ops)),
                retrieverContext)
            .toList();

    // parent field "id" does not exist on the parent schema
    Assert.assertFalse(exceptions.isEmpty());
  }

  @Test
  public void testBatchReadsEachSchemaOnce() {
    stubSchema(CHILD_DATASET, "id", "name");
    stubSchema(PARENT_DATASET, "id", "name");

    List<AspectValidationException> exceptions =
        validator
            .validateProposedAspects(
                OperationFingerprint.EMPTY,
                List.of(columnLink("id", "id"), columnLink("name", "name")),
                retrieverContext)
            .toList();

    Assert.assertTrue(exceptions.isEmpty());
    Mockito.verify(mockAspectRetriever, Mockito.times(1))
        .getLatestAspectObjects(
            any(OperationFingerprint.class), anySet(), eq(Set.of(SCHEMA_METADATA_ASPECT_NAME)));
  }

  @Test
  public void testPatchRemoveIgnored() {
    String ops = "[{\"op\":\"remove\",\"path\":\"/parent\"}]";
    Urn childFieldUrn = SchemaFieldUtils.generateSchemaFieldUrn(CHILD_DATASET, "id");

    List<AspectValidationException> exceptions =
        validator
            .validateProposedAspects(
                OperationFingerprint.EMPTY,
                List.of(TestPatchMCP.of(childFieldUrn, LOGICAL_PARENT_ASPECT_NAME, ops)),
                retrieverContext)
            .toList();

    Assert.assertTrue(exceptions.isEmpty());
    Mockito.verifyNoInteractions(mockAspectRetriever);
  }
}
