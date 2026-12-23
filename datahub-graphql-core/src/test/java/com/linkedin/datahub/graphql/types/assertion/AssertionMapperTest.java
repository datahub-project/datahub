package com.linkedin.datahub.graphql.types.assertion;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.google.common.collect.ImmutableList;
import com.linkedin.assertion.AssertionAction;
import com.linkedin.assertion.AssertionActionArray;
import com.linkedin.assertion.AssertionActionType;
import com.linkedin.assertion.AssertionActions;
import com.linkedin.assertion.AssertionInfo;
import com.linkedin.assertion.AssertionNote;
import com.linkedin.assertion.AssertionSource;
import com.linkedin.assertion.AssertionSourceType;
import com.linkedin.assertion.AssertionStdAggregation;
import com.linkedin.assertion.AssertionStdOperator;
import com.linkedin.assertion.AssertionStdParameter;
import com.linkedin.assertion.AssertionStdParameterType;
import com.linkedin.assertion.AssertionStdParameters;
import com.linkedin.assertion.AssertionType;
import com.linkedin.assertion.AssertionValueChangeType;
import com.linkedin.assertion.CustomAssertionInfo;
import com.linkedin.assertion.DatasetAssertionInfo;
import com.linkedin.assertion.DatasetAssertionScope;
import com.linkedin.assertion.FreshnessAssertionInfo;
import com.linkedin.assertion.FreshnessAssertionSchedule;
import com.linkedin.assertion.FreshnessAssertionScheduleType;
import com.linkedin.assertion.FreshnessAssertionType;
import com.linkedin.assertion.FreshnessCronSchedule;
import com.linkedin.assertion.RowCountTotal;
import com.linkedin.assertion.SchemaAssertionCompatibility;
import com.linkedin.assertion.SchemaAssertionInfo;
import com.linkedin.assertion.SqlAssertionInfo;
import com.linkedin.assertion.SqlAssertionType;
import com.linkedin.assertion.VolumeAssertionInfo;
import com.linkedin.assertion.VolumeAssertionType;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.TagAssociationArray;
import com.linkedin.common.UrnArray;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.url.Url;
import com.linkedin.common.urn.TagUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.StringMap;
import com.linkedin.datahub.graphql.generated.Assertion;
import com.linkedin.datahub.graphql.generated.FixedIntervalSchedule;
import com.linkedin.datahub.graphql.generated.StringValue;
import com.linkedin.datahub.graphql.generated.StructuredPropertiesEntry;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.schema.MySqlDDL;
import com.linkedin.schema.SchemaField;
import com.linkedin.schema.SchemaFieldArray;
import com.linkedin.schema.SchemaFieldDataType;
import com.linkedin.schema.SchemaMetadata;
import com.linkedin.schema.StringType;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.testng.Assert;
import org.testng.annotations.Test;

public class AssertionMapperTest {

  @Test
  public void testMapDatasetAssertion() {
    // Case 1: Without nullable fields
    AssertionInfo input = createFreshnessAssertionInfoWithoutNullableFields();
    EntityResponse datasetAssertionEntityResponse = createAssertionInfoEntityResponse(input);
    Assertion output = AssertionMapper.map(null, datasetAssertionEntityResponse);
    verifyAssertionInfo(input, output);

    // Case 2: With nullable fields
    input = createFreshnessAssertionInfoWithNullableFields();
    EntityResponse datasetAssertionEntityResponseWithNullables =
        createAssertionInfoEntityResponse(input);
    output = AssertionMapper.map(null, datasetAssertionEntityResponseWithNullables);
    verifyAssertionInfo(input, output);
  }

  @Test
  public void testMapTags() throws Exception {
    HashMap<String, EnvelopedAspect> aspects = new HashMap<>();
    AssertionInfo info = createFreshnessAssertionInfoWithoutNullableFields();

    EnvelopedAspect envelopedTagsAspect = new EnvelopedAspect();
    GlobalTags tags = new GlobalTags();
    tags.setTags(
        new TagAssociationArray(
            new TagAssociationArray(
                Collections.singletonList(
                    new com.linkedin.common.TagAssociation()
                        .setTag(TagUrn.createFromString("urn:li:tag:test"))))));
    envelopedTagsAspect.setValue(new Aspect(tags.data()));

    aspects.put(Constants.ASSERTION_INFO_ASPECT_NAME, createEnvelopedAspect(info.data()));
    aspects.put(Constants.GLOBAL_TAGS_ASPECT_NAME, createEnvelopedAspect(tags.data()));
    EntityResponse response = createEntityResponse(aspects);

    Assertion assertion = AssertionMapper.map(null, response);
    assertEquals(assertion.getTags().getTags().size(), 1);
    assertEquals(
        assertion.getTags().getTags().get(0).getTag().getUrn().toString(), "urn:li:tag:test");
  }

  @Test
  public void testMapVersionPropertiesOfSnapshot() {
    VersionProperties versionProperties =
        new VersionProperties()
            .setVersionSet(UrnUtils.getUrn("urn:li:versionSet:(set,assertion)"))
            .setVersion(new VersionTag().setVersionTag("1.0.0"))
            .setSortId("001")
            .setIsSnapshot(true);
    HashMap<String, EnvelopedAspect> aspects = new HashMap<>();
    aspects.put(
        Constants.ASSERTION_INFO_ASPECT_NAME,
        createEnvelopedAspect(createFreshnessAssertionInfoWithoutNullableFields().data()));
    aspects.put(
        Constants.VERSION_PROPERTIES_ASPECT_NAME, createEnvelopedAspect(versionProperties.data()));

    Assertion assertion = AssertionMapper.map(null, createEntityResponse(aspects));

    assertTrue(assertion.getVersionProperties().getIsSnapshot());
    assertEquals(assertion.getVersionProperties().getVersion().getVersionTag(), "1.0.0");
  }

  @Test
  public void testMapStructuredProperties() {
    HashMap<String, EnvelopedAspect> aspects = new HashMap<>();
    aspects.put(
        Constants.ASSERTION_INFO_ASPECT_NAME,
        createEnvelopedAspect(createFreshnessAssertionInfoWithoutNullableFields().data()));
    StructuredProperties structuredProperties =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    new StructuredPropertyValueAssignment()
                        .setPropertyUrn(UrnUtils.getUrn("urn:li:structuredProperty:io.test.tier"))
                        .setValues(
                            new PrimitivePropertyValueArray(
                                PrimitivePropertyValue.create("gold")))));
    aspects.put(
        Constants.STRUCTURED_PROPERTIES_ASPECT_NAME,
        createEnvelopedAspect(structuredProperties.data()));

    Assertion assertion = AssertionMapper.map(null, createEntityResponse(aspects));

    assertEquals(assertion.getStructuredProperties().getProperties().size(), 1);
    StructuredPropertiesEntry entry = assertion.getStructuredProperties().getProperties().get(0);
    assertEquals(entry.getStructuredProperty().getUrn(), "urn:li:structuredProperty:io.test.tier");
    assertEquals(((StringValue) entry.getValues().get(0)).getStringValue(), "gold");
    assertEquals(entry.getAssociatedUrn(), "urn:li:assertion:1");
  }

  @Test
  public void testMapAssertionNoteFromDedicatedAspect() {
    HashMap<String, EnvelopedAspect> aspects = new HashMap<>();
    AssertionInfo info = createFreshnessAssertionInfoWithoutNullableFields();
    AssertionNote note =
        new AssertionNote()
            .setContent("note from aspect")
            .setLastModified(
                new AuditStamp()
                    .setTime(0L)
                    .setActor(UrnUtils.getUrn("urn:li:corpuser:test_user")));
    aspects.put(Constants.ASSERTION_INFO_ASPECT_NAME, createEnvelopedAspect(info.data()));
    aspects.put(Constants.ASSERTION_NOTE_ASPECT_NAME, createEnvelopedAspect(note.data()));

    Assertion assertion = AssertionMapper.map(null, createEntityResponse(aspects));

    assertEquals(assertion.getInfo().getNote(), "note from aspect");
  }

  @Test
  public void testMapAssertionNoteFallsBackToDeprecatedField() {
    AssertionInfo info =
        createFreshnessAssertionInfoWithoutNullableFields()
            .setNote(
                new AssertionNote()
                    .setContent("legacy note")
                    .setLastModified(
                        new AuditStamp()
                            .setTime(0L)
                            .setActor(UrnUtils.getUrn("urn:li:corpuser:test_user"))));

    Assertion assertion = AssertionMapper.map(null, createAssertionInfoEntityResponse(info));

    assertEquals(assertion.getInfo().getNote(), "legacy note");
  }

  @Test
  public void testDedicatedAssertionNoteTakesPrecedence() {
    HashMap<String, EnvelopedAspect> aspects = new HashMap<>();
    AssertionInfo info =
        createFreshnessAssertionInfoWithoutNullableFields()
            .setNote(
                new AssertionNote()
                    .setContent("legacy note")
                    .setLastModified(
                        new AuditStamp()
                            .setTime(0L)
                            .setActor(UrnUtils.getUrn("urn:li:corpuser:test_user"))));
    AssertionNote note =
        new AssertionNote()
            .setContent("note from aspect")
            .setLastModified(
                new AuditStamp()
                    .setTime(0L)
                    .setActor(UrnUtils.getUrn("urn:li:corpuser:test_user")));
    aspects.put(Constants.ASSERTION_INFO_ASPECT_NAME, createEnvelopedAspect(info.data()));
    aspects.put(Constants.ASSERTION_NOTE_ASPECT_NAME, createEnvelopedAspect(note.data()));

    Assertion assertion = AssertionMapper.map(null, createEntityResponse(aspects));

    assertEquals(assertion.getInfo().getNote(), "note from aspect");
  }

  @Test
  public void testMapFreshnessAssertion() {
    // Case 1: Without nullable fields
    AssertionInfo inputInfo = createFreshnessAssertionInfoWithoutNullableFields();

    EntityResponse freshnessAssertionEntityResponse = createAssertionInfoEntityResponse(inputInfo);
    Assertion output = AssertionMapper.map(null, freshnessAssertionEntityResponse);
    verifyAssertionInfo(inputInfo, output);

    // Case 2: With nullable fields
    inputInfo = createDatasetAssertionInfoWithNullableFields();
    EntityResponse freshnessAssertionEntityResponseWithNullables =
        createAssertionInfoEntityResponse(inputInfo);
    output = AssertionMapper.map(null, freshnessAssertionEntityResponseWithNullables);
    verifyAssertionInfo(inputInfo, output);
  }

  @Test
  public void testMapDataSchemaAssertion() {
    AssertionInfo input = createSchemaAssertion();
    EntityResponse schemaAssertionEntityResponse = createAssertionInfoEntityResponse(input);
    Assertion output = AssertionMapper.map(null, schemaAssertionEntityResponse);
    verifyAssertionInfo(input, output);
  }

  @Test
  public void testMapCustomAssertion() {
    // Case 1: Without nullable fields
    AssertionInfo input = createCustomAssertionInfoWithoutNullableFields();
    EntityResponse customAssertionEntityResponse = createAssertionInfoEntityResponse(input);
    Assertion output = AssertionMapper.map(null, customAssertionEntityResponse);
    verifyAssertionInfo(input, output);

    // Case 2: With nullable fields
    input = createCustomAssertionInfoWithNullableFields();
    EntityResponse customAssertionEntityResponseWithNullables =
        createAssertionInfoEntityResponse(input);
    output = AssertionMapper.map(null, customAssertionEntityResponseWithNullables);
    verifyAssertionInfo(input, output);
  }

  @Test
  public void testMapMalformedAssertionEntityUrn() {
    AssertionInfo input = new AssertionInfo().setType(AssertionType.CUSTOM);
    input.data().put("entityUrn", "invalid-urn");

    Assertion output = AssertionMapper.map(null, createAssertionInfoEntityResponse(input));

    Assert.assertNotNull(output);
    Assert.assertNotNull(output.getInfo());
    Assert.assertNull(output.getDataset());
  }

  @Test
  public void testValuesFromNewerVersionLeaveOutTheirParent() {
    // Read after a rollback: a required value only a newer version defines leaves out the nearest
    // optional object holding it, an optional one maps to null, and the assertion is still
    // returned.
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    try {
      AssertionInfo newerType = createDatasetAssertionInfoWithoutNullableFields();
      newerType.data().put("type", "ASSERTION_TYPE_FROM_NEWER_BUILD");
      Assertion assertion = AssertionMapper.map(null, createAssertionInfoEntityResponse(newerType));
      assertNotNull(assertion);
      assertNull(assertion.getInfo());

      AssertionInfo newerOperator = createDatasetAssertionInfoWithNullableFields();
      newerOperator.getDatasetAssertion().data().put("operator", "OPERATOR_FROM_NEWER_BUILD");
      assertion = AssertionMapper.map(null, createAssertionInfoEntityResponse(newerOperator));
      assertNull(assertion.getInfo().getDatasetAssertion());
      assertNotNull(assertion.getInfo().getSource());

      AssertionInfo newerScope = createDatasetAssertionInfoWithoutNullableFields();
      newerScope.getDatasetAssertion().data().put("scope", "SCOPE_FROM_NEWER_BUILD");
      assertion = AssertionMapper.map(null, createAssertionInfoEntityResponse(newerScope));
      assertEquals(
          assertion.getInfo().getDatasetAssertion().getScope(),
          com.linkedin.datahub.graphql.generated.DatasetAssertionScope.UNKNOWN);

      AssertionInfo volume = createVolumeAssertionInfo();
      volume.getVolumeAssertion().getRowCountTotal().data().put("operator", "OPERATOR_FROM_NEWER");
      assertion = AssertionMapper.map(null, createAssertionInfoEntityResponse(volume));
      assertNotNull(assertion.getInfo().getVolumeAssertion());
      assertNull(assertion.getInfo().getVolumeAssertion().getRowCountTotal());

      AssertionInfo newerFilter = createVolumeAssertionInfo();
      newerFilter
          .getVolumeAssertion()
          .setFilter(
              new com.linkedin.dataset.DatasetFilter()
                  .setType(com.linkedin.dataset.DatasetFilterType.SQL)
                  .setSql("x > 0"));
      newerFilter.getVolumeAssertion().getFilter().data().put("type", "FILTER_FROM_NEWER_BUILD");
      // Without its filter the assertion would read as a check of the full table, so the whole
      // volume assertion is left out.
      assertion = AssertionMapper.map(null, createAssertionInfoEntityResponse(newerFilter));
      assertNotNull(assertion.getInfo());
      assertNull(assertion.getInfo().getVolumeAssertion());

      // Without its transformer the segment would read as the raw field, so the segment's row
      // count total is left out.
      com.linkedin.assertion.IncrementingSegmentFieldTransformer transformer =
          new com.linkedin.assertion.IncrementingSegmentFieldTransformer()
              .setType(
                  com.linkedin.assertion.IncrementingSegmentFieldTransformerType
                      .TIMESTAMP_MS_TO_DATE);
      transformer.data().put("type", "TRANSFORMER_FROM_NEWER_BUILD");
      AssertionInfo newerTransformer = createVolumeAssertionInfo();
      newerTransformer
          .getVolumeAssertion()
          .setType(VolumeAssertionType.INCREMENTING_SEGMENT_ROW_COUNT_TOTAL)
          .setIncrementingSegmentRowCountTotal(
              new com.linkedin.assertion.IncrementingSegmentRowCountTotal()
                  .setSegment(
                      new com.linkedin.assertion.IncrementingSegmentSpec()
                          .setField(
                              new com.linkedin.schema.SchemaFieldSpec()
                                  .setPath("event_ts")
                                  .setType("NUMBER")
                                  .setNativeType("BIGINT"))
                          .setTransformer(transformer))
                  .setOperator(AssertionStdOperator.GREATER_THAN)
                  .setParameters(createAssertionStdParameters()));
      assertion = AssertionMapper.map(null, createAssertionInfoEntityResponse(newerTransformer));
      assertNotNull(assertion.getInfo().getVolumeAssertion());
      assertNull(assertion.getInfo().getVolumeAssertion().getIncrementingSegmentRowCountTotal());

      // The freshness schedule is required in GraphQL: a schedule type only a newer version
      // defines leaves out the freshness assertion rather than returning a null schedule.
      AssertionInfo newerSchedule = createFreshnessAssertionInfoWithNullableFields();
      newerSchedule
          .getFreshnessAssertion()
          .getSchedule()
          .data()
          .put("type", "SCHEDULE_TYPE_FROM_NEWER_BUILD");
      assertion = AssertionMapper.map(null, createAssertionInfoEntityResponse(newerSchedule));
      assertNotNull(assertion.getInfo());
      assertNull(assertion.getInfo().getFreshnessAssertion());
      assertNotNull(assertion.getInfo().getSource());

      // A METRIC_CHANGE SQL assertion needs its change type, so one only a newer version defines
      // leaves out the SQL assertion rather than showing it without one.
      SqlAssertionInfo newerChange =
          new SqlAssertionInfo()
              .setEntity(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:foo,bar,baz)"))
              .setType(SqlAssertionType.METRIC_CHANGE)
              .setStatement("SELECT COUNT(*) FROM t")
              .setChangeType(AssertionValueChangeType.ABSOLUTE)
              .setOperator(AssertionStdOperator.GREATER_THAN)
              .setParameters(
                  new AssertionStdParameters()
                      .setValue(
                          new AssertionStdParameter()
                              .setType(AssertionStdParameterType.NUMBER)
                              .setValue("5")));
      newerChange.data().put("changeType", "CHANGE_TYPE_FROM_NEWER_BUILD");
      AssertionInfo sqlInfo =
          new AssertionInfo().setType(AssertionType.SQL).setSqlAssertion(newerChange);
      assertion = AssertionMapper.map(null, createAssertionInfoEntityResponse(sqlInfo));
      assertNotNull(assertion.getInfo());
      assertNull(assertion.getInfo().getSqlAssertion());

      AssertionAction newerAction =
          new AssertionAction().setType(AssertionActionType.RAISE_INCIDENT);
      newerAction.data().put("type", "ACTION_FROM_NEWER_BUILD");
      AssertionActions actions =
          new AssertionActions()
              .setOnFailure(
                  new AssertionActionArray(
                      new AssertionAction().setType(AssertionActionType.RESOLVE_INCIDENT),
                      newerAction))
              .setOnSuccess(new AssertionActionArray());
      Map<String, EnvelopedAspect> aspects = new HashMap<>();
      aspects.put(
          Constants.ASSERTION_INFO_ASPECT_NAME,
          createEnvelopedAspect(createDatasetAssertionInfoWithoutNullableFields().data()));
      aspects.put(Constants.ASSERTION_ACTIONS_ASPECT_NAME, createEnvelopedAspect(actions.data()));
      assertion = AssertionMapper.map(null, createEntityResponse(aspects));
      assertEquals(assertion.getActions().getOnFailure().size(), 1);
      assertEquals(
          assertion.getActions().getOnFailure().get(0).getType(),
          com.linkedin.datahub.graphql.generated.AssertionActionType.RESOLVE_INCIDENT);
    } finally {
      UnknownDataHandlingsForTests.reset();
    }
  }

  @Test
  public void testValuesFromNewerVersionStrictHandlingFails() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    try {
      AssertionInfo newerType = createDatasetAssertionInfoWithoutNullableFields();
      newerType.data().put("type", "ASSERTION_TYPE_FROM_NEWER_BUILD");
      EntityResponse typeResponse = createAssertionInfoEntityResponse(newerType);
      assertThrows(IllegalArgumentException.class, () -> AssertionMapper.map(null, typeResponse));

      AssertionInfo volume = createVolumeAssertionInfo();
      volume.getVolumeAssertion().getRowCountTotal().data().put("operator", "OPERATOR_FROM_NEWER");
      EntityResponse volumeResponse = createAssertionInfoEntityResponse(volume);
      assertThrows(IllegalArgumentException.class, () -> AssertionMapper.map(null, volumeResponse));
    } finally {
      UnknownDataHandlingsForTests.reset();
    }
  }

  @Test
  public void testFilterFromNewerVersionLeavesOutTheWholeAssertion() {
    // Without its filter an assertion reads as a check of the full table, so a filter type only a
    // newer version defines leaves out the whole volume, field or freshness assertion.
    AssertionInfo volume = createVolumeAssertionInfo();
    volume.getVolumeAssertion().setFilter(newerFilter());
    AssertionInfo field = createFieldAssertionInfo();
    field.getFieldAssertion().setFilter(newerFilter());
    AssertionInfo freshness = createFreshnessAssertionInfoWithNullableFields();
    freshness.getFreshnessAssertion().setFilter(newerFilter());

    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    try {
      Assertion assertion = AssertionMapper.map(null, createAssertionInfoEntityResponse(volume));
      assertNotNull(assertion.getInfo());
      assertNull(assertion.getInfo().getVolumeAssertion());

      assertion = AssertionMapper.map(null, createAssertionInfoEntityResponse(field));
      assertNotNull(assertion.getInfo());
      assertNull(assertion.getInfo().getFieldAssertion());

      assertion = AssertionMapper.map(null, createAssertionInfoEntityResponse(freshness));
      assertNotNull(assertion.getInfo());
      assertNull(assertion.getInfo().getFreshnessAssertion());
    } finally {
      UnknownDataHandlingsForTests.reset();
    }

    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    try {
      for (AssertionInfo info : java.util.List.of(volume, field, freshness)) {
        EntityResponse response = createAssertionInfoEntityResponse(info);
        assertThrows(IllegalArgumentException.class, () -> AssertionMapper.map(null, response));
      }
    } finally {
      UnknownDataHandlingsForTests.reset();
    }
  }

  private static com.linkedin.dataset.DatasetFilter newerFilter() {
    com.linkedin.dataset.DatasetFilter filter =
        new com.linkedin.dataset.DatasetFilter()
            .setType(com.linkedin.dataset.DatasetFilterType.SQL)
            .setSql("x > 0");
    filter.data().put("type", "FILTER_FROM_NEWER_BUILD");
    return filter;
  }

  private AssertionInfo createFieldAssertionInfo() {
    return new AssertionInfo()
        .setType(AssertionType.FIELD)
        .setFieldAssertion(
            new com.linkedin.assertion.FieldAssertionInfo()
                .setEntity(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,name,PROD)"))
                .setType(com.linkedin.assertion.FieldAssertionType.FIELD_VALUES)
                .setFieldValuesAssertion(
                    new com.linkedin.assertion.FieldValuesAssertion()
                        .setField(
                            new com.linkedin.schema.SchemaFieldSpec()
                                .setPath("amount")
                                .setType("NUMBER")
                                .setNativeType("NUMBER"))
                        .setOperator(AssertionStdOperator.IS_TRUE)
                        .setFailThreshold(
                            new com.linkedin.assertion.FieldValuesFailThreshold()
                                .setType(com.linkedin.assertion.FieldValuesFailThresholdType.COUNT)
                                .setValue(0L))
                        .setExcludeNulls(true)));
  }

  private AssertionInfo createVolumeAssertionInfo() {
    AssertionInfo info = new AssertionInfo();
    info.setType(AssertionType.VOLUME);
    info.setVolumeAssertion(
        new VolumeAssertionInfo()
            .setType(VolumeAssertionType.ROW_COUNT_TOTAL)
            .setEntity(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,name,PROD)"))
            .setRowCountTotal(
                new RowCountTotal()
                    .setOperator(AssertionStdOperator.GREATER_THAN)
                    .setParameters(createAssertionStdParameters())));
    return info;
  }

  private void verifyAssertionInfo(AssertionInfo input, Assertion output) {
    Assert.assertNotNull(output);
    Assert.assertNotNull(output.getInfo());
    Assert.assertEquals(
        output.getInfo().getType().toString(), output.getInfo().getType().toString());

    if (input.hasDatasetAssertion()) {
      verifyDatasetAssertion(input.getDatasetAssertion(), output.getInfo().getDatasetAssertion());
    }

    if (input.hasExternalUrl()) {
      Assert.assertEquals(input.getExternalUrl().toString(), output.getInfo().getExternalUrl());
    }

    if (input.hasFreshnessAssertion()) {
      verifyFreshnessAssertion(
          input.getFreshnessAssertion(), output.getInfo().getFreshnessAssertion());
    }

    if (input.hasSchemaAssertion()) {
      verifySchemaAssertion(input.getSchemaAssertion(), output.getInfo().getSchemaAssertion());
    }

    if (input.hasSource()) {
      verifySource(input.getSource(), output.getInfo().getSource());
    }

    if (input.hasCustomAssertion()) {
      verifyCustomAssertion(input.getCustomAssertion(), output.getInfo().getCustomAssertion());
    }

    if (input.hasCustomProperties()) {
      Assert.assertNotNull(output.getInfo().getCustomProperties());
      Assert.assertEquals(
          output.getInfo().getCustomProperties().size(), input.getCustomProperties().size());
      Assert.assertEquals(
          output.getInfo().getCustomProperties().get(0).getKey(),
          input.getCustomProperties().keySet().iterator().next());
      Assert.assertEquals(
          output.getInfo().getCustomProperties().get(0).getValue(),
          input.getCustomProperties().values().iterator().next());
    }
  }

  private void verifyDatasetAssertion(
      DatasetAssertionInfo input,
      com.linkedin.datahub.graphql.generated.DatasetAssertionInfo output) {
    Assert.assertEquals(output.getOperator().toString(), input.getOperator().toString());
    Assert.assertEquals(output.getOperator().toString(), input.getOperator().toString());
    Assert.assertEquals(output.getScope().toString(), input.getScope().toString());
    Assert.assertEquals(output.getDatasetUrn(), input.getDataset().toString());
    if (input.hasAggregation()) {
      Assert.assertEquals(output.getAggregation().toString(), input.getAggregation().toString());
    }
    if (input.hasNativeType()) {
      Assert.assertEquals(output.getNativeType(), input.getNativeType().toString());
    }
    if (input.hasLogic()) {
      Assert.assertEquals(output.getLogic(), input.getLogic());
    }
    if (input.hasFields()) {
      Assert.assertTrue(
          input.getFields().stream()
              .allMatch(
                  field ->
                      output.getFields().stream()
                          .anyMatch(outField -> field.toString().equals(outField.getUrn()))));
    }
  }

  private void verifyFreshnessAssertion(
      FreshnessAssertionInfo input,
      com.linkedin.datahub.graphql.generated.FreshnessAssertionInfo output) {
    Assert.assertEquals(output.getType().toString(), input.getType().toString());
    Assert.assertEquals(output.getEntityUrn(), input.getEntity().toString());
    if (input.hasSchedule()) {
      verifyFreshnessSchedule(input.getSchedule(), output.getSchedule());
    }
  }

  private void verifySchemaAssertion(
      SchemaAssertionInfo input,
      com.linkedin.datahub.graphql.generated.SchemaAssertionInfo output) {
    Assert.assertEquals(output.getEntityUrn(), input.getEntity().toString());
    Assert.assertEquals(output.getCompatibility().toString(), input.getCompatibility().toString());
    Assert.assertEquals(
        output.getSchema().getFields().size(), input.getSchema().getFields().size());
  }

  private void verifyCustomAssertion(
      CustomAssertionInfo input,
      com.linkedin.datahub.graphql.generated.CustomAssertionInfo output) {
    Assert.assertEquals(output.getEntityUrn(), input.getEntity().toString());
    Assert.assertEquals(output.getType(), input.getType());
    if (input.hasLogic()) {
      Assert.assertEquals(output.getLogic(), input.getLogic());
    }
    if (input.hasField()) {
      Assert.assertEquals(output.getField().getPath(), input.getField().getEntityKey().get(1));
    }
    if (input.hasFields()) {
      Assert.assertEquals(output.getFields().size(), input.getFields().size());
    }
    if (input.hasScope()) {
      Assert.assertEquals(output.getScope().toString(), input.getScope().toString());
    }
    if (input.hasAggregation()) {
      Assert.assertEquals(output.getAggregation().toString(), input.getAggregation().toString());
    }
    if (input.hasOperator()) {
      Assert.assertEquals(output.getOperator().toString(), input.getOperator().toString());
    }
    if (input.hasNativeType()) {
      Assert.assertEquals(output.getNativeType(), input.getNativeType());
    }
  }

  private void verifyCronSchedule(
      FreshnessCronSchedule input,
      com.linkedin.datahub.graphql.generated.FreshnessCronSchedule output) {
    Assert.assertEquals(output.getCron(), input.getCron());
    Assert.assertEquals(output.getTimezone(), input.getTimezone());
    if (input.hasWindowStartOffsetMs()) {
      Assert.assertEquals(output.getWindowStartOffsetMs(), input.getWindowStartOffsetMs());
    }
  }

  private void verifyFreshnessSchedule(
      FreshnessAssertionSchedule input,
      com.linkedin.datahub.graphql.generated.FreshnessAssertionSchedule output) {
    Assert.assertEquals(output.getType().toString(), input.getType().toString());
    if (input.hasCron()) {
      verifyCronSchedule(input.getCron(), output.getCron());
    }
    if (input.hasFixedInterval()) {
      verifyFixedIntervalSchedule(input.getFixedInterval(), output.getFixedInterval());
    }
  }

  private void verifyFixedIntervalSchedule(
      com.linkedin.assertion.FixedIntervalSchedule input, FixedIntervalSchedule output) {
    Assert.assertEquals(output.getMultiple(), (int) input.getMultiple());
    Assert.assertEquals(output.getUnit().toString(), input.getUnit().toString());
  }

  private void verifySource(
      AssertionSource input, com.linkedin.datahub.graphql.generated.AssertionSource output) {
    Assert.assertEquals(output.getType().toString(), input.getType().toString());
  }

  private EntityResponse createAssertionInfoEntityResponse(final AssertionInfo info) {
    HashMap<String, EnvelopedAspect> aspects = new HashMap<>();
    aspects.put(Constants.ASSERTION_INFO_ASPECT_NAME, createEnvelopedAspect(info.data()));

    return createEntityResponse(aspects);
  }

  private EntityResponse createEntityResponse(Map<String, EnvelopedAspect> aspects) {
    EntityResponse entityResponse = new EntityResponse();
    entityResponse.setUrn(UrnUtils.getUrn("urn:li:assertion:1"));
    entityResponse.setAspects(new EnvelopedAspectMap(new HashMap<>()));
    aspects.forEach(
        (aspectName, envelopedAspect) -> {
          entityResponse.getAspects().put(aspectName, envelopedAspect);
        });

    return entityResponse;
  }

  private EnvelopedAspect createEnvelopedAspect(DataMap dataMap) {
    EnvelopedAspect envelopedAspect = new EnvelopedAspect();
    envelopedAspect.setValue(new Aspect(dataMap));
    return envelopedAspect;
  }

  private AssertionInfo createDatasetAssertionInfoWithoutNullableFields() {
    AssertionInfo info = new AssertionInfo();
    info.setType(com.linkedin.assertion.AssertionType.DATASET);
    DatasetAssertionInfo datasetAssertionInfo = new DatasetAssertionInfo();
    datasetAssertionInfo.setDataset(UrnUtils.getUrn("urn:li:dataset:1"));
    datasetAssertionInfo.setScope(DatasetAssertionScope.DATASET_COLUMN);
    datasetAssertionInfo.setOperator(AssertionStdOperator.GREATER_THAN);
    info.setDatasetAssertion(datasetAssertionInfo);
    return info;
  }

  private AssertionInfo createDatasetAssertionInfoWithNullableFields() {
    AssertionInfo infoWithoutNullables = createDatasetAssertionInfoWithoutNullableFields();
    DatasetAssertionInfo baseInfo = infoWithoutNullables.getDatasetAssertion();
    baseInfo.setFields(
        new UrnArray(
            Arrays.asList(
                UrnUtils.getUrn(
                    "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,name,PROD),field)"))));
    baseInfo.setAggregation(AssertionStdAggregation.SUM);
    baseInfo.setParameters(createAssertionStdParameters());
    baseInfo.setNativeType("native_type");
    baseInfo.setNativeParameters(new StringMap(Collections.singletonMap("key", "value")));
    baseInfo.setLogic("sample_logic");
    infoWithoutNullables.setSource(
        new AssertionSource().setType(com.linkedin.assertion.AssertionSourceType.INFERRED));
    return infoWithoutNullables;
  }

  private AssertionInfo createFreshnessAssertionInfoWithoutNullableFields() {
    AssertionInfo info = new AssertionInfo();
    info.setType(AssertionType.FRESHNESS);
    FreshnessAssertionInfo freshnessAssertionInfo = new FreshnessAssertionInfo();
    freshnessAssertionInfo.setEntity(
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,name,PROD)"));
    freshnessAssertionInfo.setType(FreshnessAssertionType.DATASET_CHANGE);
    info.setFreshnessAssertion(freshnessAssertionInfo);
    return info;
  }

  private AssertionInfo createFreshnessAssertionInfoWithNullableFields() {
    AssertionInfo infoWithoutNullables = createFreshnessAssertionInfoWithoutNullableFields();
    FreshnessAssertionInfo baseInfo = infoWithoutNullables.getFreshnessAssertion();
    baseInfo.setSchedule(createFreshnessAssertionSchedule());
    infoWithoutNullables.setSource(
        new AssertionSource().setType(com.linkedin.assertion.AssertionSourceType.INFERRED));
    return infoWithoutNullables;
  }

  private AssertionInfo createSchemaAssertion() {
    AssertionInfo info = new AssertionInfo();
    info.setType(AssertionType.DATA_SCHEMA);
    SchemaAssertionInfo schemaAssertionInfo = new SchemaAssertionInfo();
    schemaAssertionInfo.setEntity(UrnUtils.getUrn("urn:li:dataset:1"));
    schemaAssertionInfo.setCompatibility(SchemaAssertionCompatibility.SUPERSET);
    schemaAssertionInfo.setSchema(
        new SchemaMetadata()
            .setCluster("Test")
            .setHash("Test")
            .setPlatformSchema(SchemaMetadata.PlatformSchema.create(new MySqlDDL()))
            .setFields(
                new SchemaFieldArray(
                    ImmutableList.of(
                        new SchemaField()
                            .setType(
                                new SchemaFieldDataType()
                                    .setType(SchemaFieldDataType.Type.create(new StringType())))
                            .setNullable(false)
                            .setNativeDataType("string")
                            .setFieldPath("test")))));
    return info;
  }

  private AssertionInfo createCustomAssertionInfoWithoutNullableFields() {
    AssertionInfo info = new AssertionInfo();
    info.setType(AssertionType.CUSTOM);
    CustomAssertionInfo customAssertionInfo = new CustomAssertionInfo();
    customAssertionInfo.setType("Custom Type 1");
    customAssertionInfo.setEntity(UrnUtils.getUrn("urn:li:dataset:1"));
    info.setCustomAssertion(customAssertionInfo);
    return info;
  }

  private AssertionInfo createCustomAssertionInfoWithNullableFields() {
    AssertionInfo info = new AssertionInfo();
    info.setType(AssertionType.CUSTOM);
    info.setExternalUrl(new Url("https://xyz.com"));
    info.setDescription("Description of custom assertion");
    CustomAssertionInfo customAssertionInfo = new CustomAssertionInfo();
    customAssertionInfo.setType("Custom Type 1");
    customAssertionInfo.setEntity(
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,name,PROD)"));
    Urn fieldUrn =
        UrnUtils.getUrn(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,name,PROD),field)");
    customAssertionInfo.setField(fieldUrn);
    customAssertionInfo.setFields(new UrnArray(fieldUrn));
    customAssertionInfo.setScope(DatasetAssertionScope.DATASET_COLUMN);
    customAssertionInfo.setAggregation(AssertionStdAggregation.IDENTITY);
    customAssertionInfo.setOperator(AssertionStdOperator.GREATER_THAN);
    customAssertionInfo.setParameters(createAssertionStdParameters());
    customAssertionInfo.setNativeType("native_type");
    customAssertionInfo.setNativeParameters(
        new StringMap(Collections.singletonMap("key", "value")));
    customAssertionInfo.setLogic("custom logic");
    info.setCustomAssertion(customAssertionInfo);
    info.setCustomProperties(new StringMap(Collections.singletonMap("suite_name", "demo_suite")));
    info.setSource(new AssertionSource().setType(AssertionSourceType.EXTERNAL));

    return info;
  }

  private AssertionStdParameters createAssertionStdParameters() {
    AssertionStdParameters parameters = new AssertionStdParameters();
    parameters.setValue(createAssertionStdParameter());
    parameters.setMinValue(createAssertionStdParameter());
    parameters.setMaxValue(createAssertionStdParameter());
    return parameters;
  }

  private AssertionStdParameter createAssertionStdParameter() {
    AssertionStdParameter parameter = new AssertionStdParameter();
    parameter.setType(AssertionStdParameterType.NUMBER);
    parameter.setValue("100");
    return parameter;
  }

  private FreshnessAssertionSchedule createFreshnessAssertionSchedule() {
    FreshnessAssertionSchedule schedule = new FreshnessAssertionSchedule();
    schedule.setType(FreshnessAssertionScheduleType.CRON);
    schedule.setCron(createCronSchedule());
    return schedule;
  }

  private FreshnessCronSchedule createCronSchedule() {
    FreshnessCronSchedule cronSchedule = new FreshnessCronSchedule();
    cronSchedule.setCron("0 0 * * *");
    cronSchedule.setTimezone("UTC");
    return cronSchedule;
  }
}
