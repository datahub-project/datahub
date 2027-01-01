package com.linkedin.datahub.graphql.types.dataset.mappers;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.generated.Schema;
import com.linkedin.datahub.graphql.generated.SchemaField;
import com.linkedin.schema.SchemaFieldArray;
import com.linkedin.schema.SchemaFieldDataType;
import com.linkedin.schema.SchemaMetadata;
import com.linkedin.schema.Schemaless;
import com.linkedin.schema.StringType;
import java.util.Arrays;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.testng.annotations.Test;

public class SchemaMetadataMapperTest {

  private static final Urn DATASET_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,my_db.events,PROD)");
  private static final String V2 = "[version=2.0].[type=struct].";
  private static final String TOTALS = V2 + "[type=struct].totals";
  private static final String VISITS = TOTALS + ".[type=long].visits";
  private static final String VISIT_ID = V2 + "[type=long].visitid";

  private static com.linkedin.schema.SchemaField field(String fieldPath) {
    return new com.linkedin.schema.SchemaField()
        .setFieldPath(fieldPath)
        .setNativeDataType("string")
        .setType(
            new SchemaFieldDataType().setType(SchemaFieldDataType.Type.create(new StringType())));
  }

  private static SchemaMetadata schema(String... fieldPaths) throws Exception {
    return new SchemaMetadata()
        .setSchemaName("events")
        .setPlatform(DataPlatformUrn.createFromString("urn:li:dataPlatform:hive"))
        .setVersion(0)
        .setHash("")
        .setPlatformSchema(SchemaMetadata.PlatformSchema.create(new Schemaless()))
        .setFields(
            new SchemaFieldArray(
                Arrays.stream(fieldPaths)
                    .map(SchemaMetadataMapperTest::field)
                    .collect(Collectors.toList())));
  }

  private static Map<String, SchemaField> byPath(java.util.List<SchemaField> fields) {
    return fields.stream()
        .collect(Collectors.toMap(SchemaField::getFieldPath, Function.identity()));
  }

  @Test
  public void testSchemaMetadataExposesHierarchyAndTopLevelCount() throws Exception {
    com.linkedin.datahub.graphql.generated.SchemaMetadata result =
        SchemaMetadataMapper.INSTANCE.apply(
            null, schema(TOTALS, VISITS, VISIT_ID), DATASET_URN, 0L);

    assertEquals(result.getTopLevelFieldCount(), 2);
    Map<String, SchemaField> fields = byPath(result.getFields());
    assertEquals(fields.get(VISITS).getParentFieldPath(), TOTALS);
    assertEquals(fields.get(VISITS).getDepth(), 1);
    assertEquals(fields.get(VISITS).getName(), "visits");
    assertNull(fields.get(TOTALS).getParentFieldPath());
    assertEquals(fields.get(TOTALS).getDepth(), 0);
    assertEquals(fields.get(TOTALS).getChildFieldPaths(), java.util.List.of(VISITS));
    assertEquals(fields.get(VISITS).getChildFieldPaths(), java.util.List.of());
  }

  @Test
  public void testFieldWithEmptyPathIsDroppedAndNotCounted() throws Exception {
    com.linkedin.datahub.graphql.generated.SchemaMetadata result =
        SchemaMetadataMapper.INSTANCE.apply(null, schema(TOTALS, ""), DATASET_URN, 0L);

    assertEquals(result.getFields().size(), 1);
    assertEquals(result.getTopLevelFieldCount(), 1);
  }

  @Test
  public void testSchemaHasTheSameTopLevelCount() throws Exception {
    Schema result = SchemaMapper.map(null, schema(TOTALS, VISITS, VISIT_ID), DATASET_URN);

    assertEquals(result.getTopLevelFieldCount(), 2);
    assertEquals(byPath(result.getFields()).get(VISITS).getParentFieldPath(), TOTALS);
  }

  @Test
  public void testFieldMappedOnItsOwnHasNoHierarchy() {
    SchemaField result = SchemaFieldMapper.map(null, field(VISITS), DATASET_URN);

    assertNull(result.getParentFieldPath());
    assertNull(result.getDepth());
    assertNull(result.getName());
    assertNull(result.getChildFieldPaths());
  }
}
