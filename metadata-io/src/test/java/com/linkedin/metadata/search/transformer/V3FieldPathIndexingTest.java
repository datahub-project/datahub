package com.linkedin.metadata.search.transformer;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linkedin.api.ApiSignature;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.InputField;
import com.linkedin.common.InputFieldArray;
import com.linkedin.common.InputFields;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.PathSpec;
import com.linkedin.data.schema.StringDataSchema;
import com.linkedin.data.template.StringArray;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.SearchableFieldSpec;
import com.linkedin.metadata.models.annotation.SearchableAnnotation;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.search.elasticsearch.index.entity.v2.V2MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.AspectMappingBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MappingConstants;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MultiEntityMappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MultiEntityMappingsUtils;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.SearchFieldResolver;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchDocumentProjector;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3SearchFields;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateFields;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateLight;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.schema.SchemaField;
import com.linkedin.schema.SchemaFieldArray;
import com.linkedin.schema.SchemaFieldDataType;
import com.linkedin.schema.SchemaMetadata;
import com.linkedin.schema.StringType;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.opensearch.index.query.QueryBuilder;
import org.testng.annotations.Test;

public class V3FieldPathIndexingTest {

  private static final AuditStamp AUDIT =
      new AuditStamp().setTime(1L).setActor(UrnUtils.getUrn("urn:li:corpuser:datahub"));

  private final OperationContext opContext =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private final EntityRegistry registry = opContext.getEntityRegistry();

  private static SchemaField field(String path) {
    return new SchemaField()
        .setFieldPath(path)
        .setNativeDataType("STRING")
        .setType(
            new SchemaFieldDataType().setType(SchemaFieldDataType.Type.create(new StringType())));
  }

  private static SchemaField fieldWithLabel(String path, String label) {
    return field(path).setLabel(label);
  }

  private static SchemaMetadata schema(SchemaField... schemaFields) {
    return new SchemaMetadata()
        .setSchemaName("orders")
        .setPlatform(new DataPlatformUrn("hive"))
        .setVersion(0L)
        .setHash("")
        .setPlatformSchema(
            SchemaMetadata.PlatformSchema.create(
                new com.linkedin.schema.OtherSchema().setRawSchema("")))
        .setFields(new SchemaFieldArray(List.of(schemaFields)));
  }

  private List<String> transformSchemaPaths(
      SearchDocumentTransformer transformer, boolean v3, List<String> rawPaths) throws Exception {
    Urn urn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD)");
    EntitySpec entitySpec = registry.getEntitySpec(Constants.DATASET_ENTITY_NAME);
    AspectSpec aspectSpec = entitySpec.getAspectSpec(Constants.SCHEMA_METADATA_ASPECT_NAME);
    SchemaFieldArray fields = new SchemaFieldArray();
    for (String p : rawPaths) {
      fields.add(field(p));
    }
    SchemaMetadata schema =
        new SchemaMetadata()
            .setSchemaName("orders")
            .setPlatform(new DataPlatformUrn("hive"))
            .setVersion(0L)
            .setHash("")
            .setPlatformSchema(
                SchemaMetadata.PlatformSchema.create(
                    new com.linkedin.schema.OtherSchema().setRawSchema("")))
            .setFields(fields);

    Optional<ObjectNode> doc;
    if (v3) {
      SearchDocumentTransformer.beginV3Projection();
      try {
        doc = transformer.transformAspect(opContext, urn, schema, aspectSpec, false, AUDIT);
      } finally {
        SearchDocumentTransformer.endV3Projection();
      }
    } else {
      doc = transformer.transformAspect(opContext, urn, schema, aspectSpec, false, AUDIT);
    }
    assertTrue(doc.isPresent());
    return arrayTexts(doc.get().get("fieldPaths"));
  }

  private static List<String> arrayTexts(JsonNode node) {
    List<String> result = new ArrayList<>();
    if (node != null && node.isArray()) {
      node.forEach(item -> result.add(item.asText()));
    }
    return result;
  }

  private static EntityIndexConfiguration v3EntityIndexConfig() {
    EntityIndexVersionConfiguration v2 = new EntityIndexVersionConfiguration();
    v2.setEnabled(false);
    EntityIndexVersionConfiguration v3 = new EntityIndexVersionConfiguration();
    v3.setEnabled(true);
    EntityIndexConfiguration config = new EntityIndexConfiguration();
    config.setV2(v2);
    config.setV3(v3);
    return config;
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> asMap(Object obj) {
    assertNotNull(obj);
    assertTrue(obj instanceof Map<?, ?>, "Expected Map but got " + obj.getClass());
    return (Map<String, Object>) obj;
  }

  @SuppressWarnings("unchecked")
  private static List<String> copyToList(Map<String, Object> fieldMapping) {
    Object copyTo = fieldMapping.get(ESUtils.COPY_TO);
    assertNotNull(copyTo, "Expected copy_to in " + fieldMapping);
    if (copyTo instanceof String s) {
      return List.of(s);
    }
    return ((Collection<Object>) copyTo).stream().map(String::valueOf).toList();
  }

  private MCLItem mclItem(
      Urn urn, String aspectName, com.linkedin.data.template.RecordTemplate aspect) {
    MetadataChangeLog mcl =
        new MetadataChangeLog()
            .setEntityUrn(urn)
            .setEntityType(urn.getEntityType())
            .setAspectName(aspectName)
            .setChangeType(ChangeType.UPSERT)
            .setAspect(GenericRecordUtils.serializeAspect(aspect))
            .setCreated(AUDIT);
    return com.linkedin.metadata.entity.ebean.batch.MCLItemImpl.builder()
        .build(mcl, opContext.getAspectRetriever());
  }

  @Test
  public void testV3MappingSplitsQualifiedName1AndName1WithCopyTo() throws Exception {
    MultiEntityMappingsBuilder builder =
        new MultiEntityMappingsBuilder(v3EntityIndexConfig(), null, 0, List.of(), false);
    Map<String, Map<String, Object>> byIndexName =
        builder.getIndexMappings(opContext).stream()
            .collect(
                java.util.stream.Collectors.toMap(
                    com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder.IndexMapping
                        ::getIndexName,
                    com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder.IndexMapping
                        ::getMappings));

    for (Map.Entry<String, String> target :
        Map.of(
                Constants.DATASET_ENTITY_NAME,
                Constants.SCHEMA_METADATA_ASPECT_NAME,
                "api",
                "apiSignature",
                Constants.CHART_ENTITY_NAME,
                Constants.INPUT_FIELDS_ASPECT_NAME,
                Constants.DASHBOARD_ENTITY_NAME,
                Constants.INPUT_FIELDS_ASPECT_NAME)
            .entrySet()) {
      EntitySpec spec = registry.getEntitySpec(target.getKey());
      String indexName =
          opContext
              .getSearchContext()
              .getIndexConvention()
              .getEntityIndexNameV3(
                  opContext,
                  com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys.resolve(
                      spec));
      Map<String, Object> mapping = byIndexName.get(indexName);
      assertNotNull(mapping, "Missing V3 index mapping for " + indexName);
      Map<String, Object> rootProps = asMap(mapping.get(ESUtils.PROPERTIES));
      assertTrue(rootProps.containsKey("qualifiedName_1"), target + " missing qualifiedName_1");
      assertTrue(rootProps.containsKey("name_1"), target + " missing name_1");

      Map<String, Object> aspectsProps =
          asMap(asMap(rootProps.get(MappingConstants.ASPECTS_FIELD_NAME)).get(ESUtils.PROPERTIES));
      Map<String, Object> aspectProps =
          asMap(asMap(aspectsProps.get(target.getValue())).get(ESUtils.PROPERTIES));

      Map<String, Object> fieldPathsMapping = asMap(aspectProps.get("fieldPaths"));
      List<String> fieldPathsCopyTo = copyToList(fieldPathsMapping);
      assertTrue(
          fieldPathsCopyTo.contains("qualifiedName_1"),
          target + " fieldPaths copy_to: " + fieldPathsCopyTo);
      assertFalse(
          fieldPathsCopyTo.contains("name_1"),
          target + " fieldPaths must not copy_to name_1: " + fieldPathsCopyTo);

      Map<String, Object> leafMapping =
          asMap(aspectProps.get(V3SearchFields.fieldPathLeafField("fieldPaths")));
      assertEquals(leafMapping.get(ESUtils.TYPE), ESUtils.KEYWORD);
      assertEquals(leafMapping.get("index"), Boolean.FALSE);
      assertEquals(leafMapping.get("doc_values"), Boolean.FALSE);
      assertEquals(copyToList(leafMapping), List.of("name_1"));

      if (Constants.SCHEMA_METADATA_ASPECT_NAME.equals(target.getValue())) {
        Map<String, Object> fieldLabelsMapping = asMap(aspectProps.get("fieldLabels"));
        assertTrue(copyToList(fieldLabelsMapping).contains("name_1"));
      }
    }
  }

  @Test
  public void testFieldPathWithoutLeafSearchLabelIndexesNoLeafNames() {
    EntitySpec entitySpec = entityWithFieldPath(null);

    assertFalse(aspectFields(entitySpec).containsKey(V3SearchFields.fieldPathLeafField("paths")));
    Map<String, Object> roots =
        asMap(
            asMap(
                    MultiEntityMappingsUtils.buildSearchSection(
                        List.of(entitySpec), Map.of(), Map.of()))
                .get(ESUtils.PROPERTIES));
    assertTrue(roots.containsKey("qualifiedName_1"), roots.keySet().toString());
    assertFalse(roots.containsKey("name_1"), roots.keySet().toString());
  }

  @Test
  public void testLeafSearchLabelNamesTheLeafDestination() {
    EntitySpec entitySpec = entityWithFieldPath("columnName");

    Map<String, Object> leafMapping =
        asMap(aspectFields(entitySpec).get(V3SearchFields.fieldPathLeafField("paths")));
    assertEquals(copyToList(leafMapping), List.of("columnName_1"));
    Map<String, Object> roots =
        asMap(
            asMap(
                    MultiEntityMappingsUtils.buildSearchSection(
                        List.of(entitySpec), Map.of(), Map.of()))
                .get(ESUtils.PROPERTIES));
    assertTrue(roots.containsKey("qualifiedName_1"), roots.keySet().toString());
    assertTrue(roots.containsKey("columnName_1"), roots.keySet().toString());
  }

  private static Map<String, Object> aspectFields(EntitySpec entitySpec) {
    Map<String, Object> aspects = AspectMappingBuilder.createAspectMappings(entitySpec, null, null);
    Map<String, Object> aspect = asMap(aspects.get("testAspect"));
    return asMap(aspect.get(ESUtils.PROPERTIES));
  }

  private static EntitySpec entityWithFieldPath(String leafSearchLabel) {
    DataMap v3 = new DataMap();
    v3.put("searchLabel", "qualifiedName");
    v3.put("degree", 1);
    if (leafSearchLabel != null) {
      v3.put("leafSearchLabel", leafSearchLabel);
    }
    DataMap annotation = new DataMap();
    annotation.put("fieldName", "paths");
    annotation.put("fieldType", "TEXT");
    annotation.put("v3", v3);
    SearchableFieldSpec fieldSpec =
        new SearchableFieldSpec(
            new PathSpec("path"),
            SearchableAnnotation.fromPegasusAnnotationObject(
                annotation, "path", DataSchema.Type.STRING, "test", true),
            new StringDataSchema());
    AspectSpec aspectSpec = mock(AspectSpec.class);
    when(aspectSpec.getName()).thenReturn("testAspect");
    when(aspectSpec.getSearchableFieldSpecs()).thenReturn(List.of(fieldSpec));
    EntitySpec entitySpec = mock(EntitySpec.class);
    when(entitySpec.getName()).thenReturn("testEntity");
    when(entitySpec.getSearchGroup()).thenReturn("test");
    when(entitySpec.getAspectSpecs()).thenReturn(List.of(aspectSpec));
    when(entitySpec.getSearchableFieldSpecs()).thenReturn(List.of(fieldSpec));
    return entitySpec;
  }

  @Test
  public void testV3CleansPathsWithoutMixingLeavesWhileV2IsUnchanged() throws Exception {
    SearchDocumentTransformer transformer = new SearchDocumentTransformer(1000, 1000, 4096);
    List<String> inputs =
        List.of(
            "loan_id",
            "address.city",
            "[version=2.0].[type=string].customer.email",
            "[version=2.0].[key=True].[type=int].id",
            "[version=2.0].[type=union].[type=A].[type=string].f",
            "[version=2.0].[type=union].[type=B].[type=string].f",
            "[version=2.0].[type=R].[type=array].[type=Foo].ar.[type=long].a",
            "[version=2.0].[type=com.acme.Type].dotted_type_col",
            "v1_brackets[0]",
            "[version=2.0].[type=string]");

    List<String> v3Out = transformSchemaPaths(transformer, true, inputs);
    assertEquals(
        v3Out,
        List.of(
            "loan_id",
            "address.city",
            "customer.email",
            "id",
            "f",
            "ar.a",
            "dotted_type_col",
            "v1_brackets[0]"));

    List<String> v2Out = transformSchemaPaths(transformer, false, inputs);
    assertEquals(v2Out, inputs);
  }

  @Test
  public void testV3ProjectionWritesSiblingLeavesLabelsCapAndClearsOnUpdateOrDelete()
      throws Exception {
    SearchDocumentTransformer transformer = new SearchDocumentTransformer(1000, 1000, 4096);
    V3SearchDocumentProjector projector = new V3SearchDocumentProjector(transformer);
    Urn urn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD)");
    EntitySpec entitySpec = registry.getEntitySpec(Constants.DATASET_ENTITY_NAME);
    AspectSpec aspectSpec = entitySpec.getAspectSpec(Constants.SCHEMA_METADATA_ASPECT_NAME);

    SchemaMetadata initial =
        schema(
            fieldWithLabel("loan_id", "Loan Identifier"),
            field("address.city"),
            field("[version=2.0].[type=string].billing.city"),
            field("[version=2.0].[type=string].customer.email"),
            field("[version=2.0].[key=True].[type=int].id"),
            field("[version=2.0].[type=union].[type=A].[type=string].union_col"),
            field("[version=2.0].[type=union].[type=B].[type=string].union_col"));

    // Live projection
    V3SearchDocumentProjector.ProjectedAspect projected =
        projector
            .projectAspect(opContext, mclItem(urn, Constants.SCHEMA_METADATA_ASPECT_NAME, initial))
            .orElseThrow();
    assertNull(projected.rootFields().get("name_1"), "Must not write name_1 at document root");
    assertNull(
        projected.rootFields().get("qualifiedName_1"),
        "Must not write qualifiedName_1 at document root");
    assertEquals(
        arrayTexts(projected.aspectFields().get("fieldPaths")),
        List.of("loan_id", "address.city", "billing.city", "customer.email", "id", "union_col"));
    assertEquals(
        arrayTexts(projected.aspectFields().get(V3SearchFields.fieldPathLeafField("fieldPaths"))),
        List.of("loan_id", "city", "email", "id", "union_col"));
    assertEquals(
        arrayTexts(projected.aspectFields().get("fieldLabels")), List.of("Loan Identifier"));

    // Stored/backfill projection matches live projection
    V3SearchDocumentProjector.ProjectedAspect stored =
        projector
            .projectStoredAspect(opContext, urn, entitySpec, aspectSpec, initial, null)
            .orElseThrow();
    assertEquals(
        arrayTexts(stored.aspectFields().get("fieldPaths")),
        arrayTexts(projected.aspectFields().get("fieldPaths")));
    assertEquals(
        arrayTexts(stored.aspectFields().get(V3SearchFields.fieldPathLeafField("fieldPaths"))),
        arrayTexts(projected.aspectFields().get(V3SearchFields.fieldPathLeafField("fieldPaths"))));

    // Column removal clears stale leaf values
    SchemaMetadata removedCity = schema(field("loan_id"));
    V3SearchDocumentProjector.ProjectedAspect afterRemove =
        projector
            .projectAspect(
                opContext, mclItem(urn, Constants.SCHEMA_METADATA_ASPECT_NAME, removedCity))
            .orElseThrow();
    assertEquals(arrayTexts(afterRemove.aspectFields().get("fieldPaths")), List.of("loan_id"));
    assertEquals(
        arrayTexts(afterRemove.aspectFields().get(V3SearchFields.fieldPathLeafField("fieldPaths"))),
        List.of("loan_id"));

    // Empty schema writes empty arrays so partial doc updates clear previous leaves
    SchemaMetadata empty = schema();
    V3SearchDocumentProjector.ProjectedAspect afterEmpty =
        projector
            .projectAspect(opContext, mclItem(urn, Constants.SCHEMA_METADATA_ASPECT_NAME, empty))
            .orElseThrow();
    assertNotNull(afterEmpty.aspectFields().get("fieldPaths"));
    assertTrue(afterEmpty.aspectFields().get("fieldPaths").isEmpty());
    JsonNode emptyLeaves =
        afterEmpty.aspectFields().get(V3SearchFields.fieldPathLeafField("fieldPaths"));
    assertNotNull(emptyLeaves);
    assertTrue(emptyLeaves.isEmpty());
  }

  @Test
  public void testV3FieldPathCapCountsDistinctCleanPathsAndDedupesLeavesSeparately()
      throws Exception {
    SearchDocumentTransformer transformer = new SearchDocumentTransformer(2, 1000, 4096);
    V3SearchDocumentProjector projector = new V3SearchDocumentProjector(transformer);
    Urn urn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD)");
    SchemaMetadata input =
        schema(
            field("[version=2.0].[type=union].[type=A].[type=string].a.city"),
            field("[version=2.0].[type=union].[type=B].[type=string].a.city"),
            field("[version=2.0].[type=string].b.city"),
            field("[version=2.0].[type=string].c.zip"));

    // Cap = 2 distinct clean paths -> a.city, b.city; leaves deduped separately -> [city]
    V3SearchDocumentProjector.ProjectedAspect capped =
        projector
            .projectAspect(opContext, mclItem(urn, Constants.SCHEMA_METADATA_ASPECT_NAME, input))
            .orElseThrow();
    assertEquals(arrayTexts(capped.aspectFields().get("fieldPaths")), List.of("a.city", "b.city"));
    assertEquals(
        arrayTexts(capped.aspectFields().get(V3SearchFields.fieldPathLeafField("fieldPaths"))),
        List.of("city"));

    // Raising maxColumns overrides maxArrayLength for fieldPaths only
    transformer.setMaxColumns(3);
    V3SearchDocumentProjector.ProjectedAspect raised =
        projector
            .projectAspect(opContext, mclItem(urn, Constants.SCHEMA_METADATA_ASPECT_NAME, input))
            .orElseThrow();
    assertEquals(
        arrayTexts(raised.aspectFields().get("fieldPaths")), List.of("a.city", "b.city", "c.zip"));
    assertEquals(
        arrayTexts(raised.aspectFields().get(V3SearchFields.fieldPathLeafField("fieldPaths"))),
        List.of("city", "zip"));
  }

  @Test
  public void testApiSignatureAndInputFieldsProjectCleanPathsAndLeaves() throws Exception {
    SearchDocumentTransformer transformer = new SearchDocumentTransformer(1000, 1000, 4096);
    V3SearchDocumentProjector projector = new V3SearchDocumentProjector(transformer);

    Urn apiUrn = UrnUtils.getUrn("urn:li:api:orders_get");
    ApiSignature sig =
        new ApiSignature()
            .setInputFields(
                new SchemaFieldArray(List.of(field("[version=2.0].[type=string].req.order_id"))))
            .setOutputFields(
                new SchemaFieldArray(List.of(field("[version=2.0].[type=string].resp.total"))));
    V3SearchDocumentProjector.ProjectedAspect apiProjected =
        projector.projectAspect(opContext, mclItem(apiUrn, "apiSignature", sig)).orElseThrow();
    assertEquals(
        arrayTexts(apiProjected.aspectFields().get("fieldPaths")),
        List.of("req.order_id", "resp.total"));
    assertEquals(
        arrayTexts(
            apiProjected.aspectFields().get(V3SearchFields.fieldPathLeafField("fieldPaths"))),
        List.of("order_id", "total"));

    Urn chartUrn = UrnUtils.getUrn("urn:li:chart:(looker,chart_1)");
    InputFields inputFields =
        new InputFields()
            .setFields(
                new InputFieldArray(
                    List.of(
                        new InputField()
                            .setSchemaFieldUrn(
                                UrnUtils.getUrn(
                                    "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD),address.city)"))
                            .setSchemaField(field("[version=2.0].[type=string].address.city")))));
    V3SearchDocumentProjector.ProjectedAspect chartProjected =
        projector
            .projectAspect(
                opContext, mclItem(chartUrn, Constants.INPUT_FIELDS_ASPECT_NAME, inputFields))
            .orElseThrow();
    assertEquals(
        arrayTexts(chartProjected.aspectFields().get("fieldPaths")), List.of("address.city"));
    assertEquals(
        arrayTexts(
            chartProjected.aspectFields().get(V3SearchFields.fieldPathLeafField("fieldPaths"))),
        List.of("city"));
  }

  @Test
  public void testV2ApiSignatureStillIndexesOnlyInputColumns() throws Exception {
    Urn apiUrn = UrnUtils.getUrn("urn:li:api:orders_get");
    ApiSignature signature =
        new ApiSignature()
            .setInputFields(new SchemaFieldArray(List.of(field("order_id"))))
            .setOutputFields(new SchemaFieldArray(List.of(field("total"))));
    ObjectNode document =
        new SearchDocumentTransformer(1000, 1000, 4096)
            .transformAspect(
                opContext,
                apiUrn,
                signature,
                registry.getEntitySpec("api").getAspectSpec("apiSignature"),
                false,
                AUDIT)
            .orElseThrow();
    assertEquals(arrayTexts(document.get("fieldPaths")), List.of("order_id"));
  }

  @Test
  public void testApiSignatureInputsAndOutputsShareOneCap() throws Exception {
    SearchDocumentTransformer transformer = new SearchDocumentTransformer(1000, 1000, 4096);
    transformer.setMaxColumns(3);
    V3SearchDocumentProjector projector = new V3SearchDocumentProjector(transformer);
    Urn apiUrn = UrnUtils.getUrn("urn:li:api:orders_get");

    // A path on both sides counts once, and inputs are kept before outputs
    ApiSignature both =
        new ApiSignature()
            .setInputFields(new SchemaFieldArray(List.of(field("order_id"), field("region"))))
            .setOutputFields(
                new SchemaFieldArray(List.of(field("order_id"), field("total"), field("tax"))));
    assertEquals(
        arrayTexts(
            projector
                .projectAspect(opContext, mclItem(apiUrn, "apiSignature", both))
                .orElseThrow()
                .aspectFields()
                .get("fieldPaths")),
        List.of("order_id", "region", "total"));

    // An empty side does not clear the other
    ApiSignature outputOnly =
        new ApiSignature()
            .setInputFields(new SchemaFieldArray())
            .setOutputFields(new SchemaFieldArray(List.of(field("total"))));
    ApiSignature inputOnly =
        new ApiSignature()
            .setInputFields(new SchemaFieldArray(List.of(field("order_id"))))
            .setOutputFields(new SchemaFieldArray());
    assertEquals(
        arrayTexts(
            projector
                .projectAspect(opContext, mclItem(apiUrn, "apiSignature", outputOnly))
                .orElseThrow()
                .aspectFields()
                .get("fieldPaths")),
        List.of("total"));
    assertEquals(
        arrayTexts(
            projector
                .projectAspect(opContext, mclItem(apiUrn, "apiSignature", inputOnly))
                .orElseThrow()
                .aspectFields()
                .get("fieldPaths")),
        List.of("order_id"));
  }

  @Test
  public void testV3FieldPathsResolvesToQualifiedName1AndExpandsRawV2() {
    EntitySpec datasetSpec = registry.getEntitySpec(Constants.DATASET_ENTITY_NAME);
    SearchFieldResolver resolver = new SearchFieldResolver(List.of(datasetSpec));
    assertEquals(
        resolver.resolve("fieldPaths", SearchFieldResolver.Intent.EXACT).getPath(),
        "qualifiedName_1");
    assertEquals(resolver.resolve("name_1", SearchFieldResolver.Intent.EXACT).getPath(), "name_1");
    assertTrue(resolver.isFieldPathField("fieldPaths"));
    assertFalse(resolver.isFieldPathField("name_1"));

    // qualifiedName_1 must stay out of degree-0 qualifiedNameFields
    List<String> degree0QualifiedNameFields =
        SearchTemplateFields.labelAnalyzedFields(
            List.of(
                com.linkedin.metadata.search.elasticsearch.query.request.SearchFieldConfig
                    .detectSubFieldType(
                        "qualifiedName",
                        10.0f,
                        com.linkedin.metadata.models.annotation.SearchableAnnotation.FieldType.TEXT,
                        true),
                com.linkedin.metadata.search.elasticsearch.query.request.SearchFieldConfig
                    .detectSubFieldType(
                        "qualifiedName_1",
                        1.0f,
                        com.linkedin.metadata.models.annotation.SearchableAnnotation.FieldType.TEXT,
                        true)),
            "qualifiedName");
    assertTrue(
        degree0QualifiedNameFields.stream().noneMatch(f -> f.startsWith("qualifiedName_1")),
        "qualifiedName_1 leaked into degree-0 qualifiedNameFields: " + degree0QualifiedNameFields);

    // SearchTemplateLight.isColumnField recognizes qualifiedName_1
    assertTrue(SearchTemplateLight.isColumnField("qualifiedName_1"));
    assertTrue(SearchTemplateLight.isColumnField("qualifiedName_1.lowercase"));
    assertTrue(SearchTemplateLight.isColumnField("qualifiedName_1.keyword"));
    assertTrue(SearchTemplateLight.isColumnField("name_1"));
    assertTrue(SearchTemplateLight.isColumnField("description_1"));
    assertFalse(SearchTemplateLight.isColumnField("qualifiedName"));
    assertFalse(SearchTemplateLight.isColumnField("name"));

    String rawV2 = "[version=2.0].[type=string].address.city";
    for (Condition condition : List.of(Condition.EQUAL, Condition.IEQUAL, Condition.IN)) {
      Criterion criterion =
          CriterionUtils.buildCriterion("fieldPaths", condition, false, new StringArray(rawV2));
      QueryBuilder query =
          ESUtils.getQueryBuilderFromCriterion(
              criterion, false, Map.of(), opContext, QueryFilterRewriteChain.EMPTY, resolver);
      String json = query.toString();
      assertTrue(json.contains("qualifiedName_1"), condition + " -> " + json);
      assertFalse(json.contains("name_1"), condition + " -> " + json);
      assertTrue(json.contains(rawV2), condition + " -> " + json);
      assertTrue(json.contains("address.city"), condition + " -> " + json);
    }

    // Filtering fieldPaths on leaf "city" targets qualifiedName_1 with only "city"
    Criterion leafOnly =
        CriterionUtils.buildCriterion(
            "fieldPaths", Condition.EQUAL, false, new StringArray("city"));
    QueryBuilder leafQuery =
        ESUtils.getQueryBuilderFromCriterion(
            leafOnly, false, Map.of(), opContext, QueryFilterRewriteChain.EMPTY, resolver);
    String leafJson = leafQuery.toString();
    assertTrue(leafJson.contains("qualifiedName_1"), leafJson);
    assertFalse(leafJson.contains("name_1"), leafJson);
    assertTrue(leafJson.contains("\"city\""), leafJson);
  }

  @Test
  public void testV2MappingDocumentAndQueryUnchanged() throws Exception {
    EntitySpec datasetSpec = registry.getEntitySpec(Constants.DATASET_ENTITY_NAME);

    // V2 mapping unchanged: fieldPaths at root, no qualifiedName_1 / name_1 / __leaf_name
    EntityIndexVersionConfiguration v2 = new EntityIndexVersionConfiguration();
    v2.setEnabled(true);
    EntityIndexVersionConfiguration v3 = new EntityIndexVersionConfiguration();
    v3.setEnabled(false);
    EntityIndexConfiguration config = new EntityIndexConfiguration();
    config.setV2(v2);
    config.setV3(v3);
    V2MappingsBuilder v2Builder = new V2MappingsBuilder(config, Map.of(), 0);
    Map<String, Object> v2Mapping = v2Builder.getIndexMappings(registry, datasetSpec, Set.of());
    Map<String, Object> v2Props = asMap(v2Mapping.get(ESUtils.PROPERTIES));
    assertTrue(v2Props.containsKey("fieldPaths"));
    assertFalse(v2Props.containsKey("qualifiedName_1"));
    assertFalse(v2Props.containsKey("name_1"));
    assertFalse(v2Props.containsKey(V3SearchFields.fieldPathLeafField("fieldPaths")));

    // V2 document unchanged: raw v2 paths preserved verbatim, no leaf field
    String rawV2 = "[version=2.0].[type=string].address.city";
    SearchDocumentTransformer transformer = new SearchDocumentTransformer(1000, 1000, 4096);
    Urn urn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,sales.orders,PROD)");
    AspectSpec schemaSpec = datasetSpec.getAspectSpec(Constants.SCHEMA_METADATA_ASPECT_NAME);
    ObjectNode v2Doc =
        transformer
            .transformAspect(opContext, urn, schema(field(rawV2)), schemaSpec, false, AUDIT)
            .orElseThrow();
    assertEquals(arrayTexts(v2Doc.get("fieldPaths")), List.of(rawV2));
    assertNull(v2Doc.get(V3SearchFields.fieldPathLeafField("fieldPaths")));

    // V2 query unchanged (v3FieldResolver == null): targets fieldPaths with raw v2 only
    Criterion rawCriterion =
        CriterionUtils.buildCriterion("fieldPaths", Condition.EQUAL, false, new StringArray(rawV2));
    QueryBuilder v2Query =
        ESUtils.getQueryBuilderFromCriterion(
            rawCriterion, false, Map.of(), opContext, QueryFilterRewriteChain.EMPTY, null);
    String v2QueryJson = v2Query.toString();
    assertTrue(v2QueryJson.contains("\"fieldPaths\""), v2QueryJson);
    assertTrue(v2QueryJson.contains(rawV2), v2QueryJson);
    assertFalse(v2QueryJson.contains("\"address.city\""), v2QueryJson);
    assertFalse(v2QueryJson.contains("qualifiedName_1"), v2QueryJson);
  }
}
