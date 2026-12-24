package com.linkedin.metadata.entity;

import com.datahub.util.RecordUtils;
import com.google.common.collect.ImmutableList;
import com.linkedin.common.FormAssociationArray;
import com.linkedin.common.FormVerificationAssociation;
import com.linkedin.common.FormVerificationAssociationArray;
import com.linkedin.common.Forms;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.PathSpec;
import com.linkedin.data.schema.grammar.PdlSchemaParser;
import com.linkedin.data.schema.resolver.DefaultDataSchemaResolver;
import com.linkedin.data.template.StringArray;
import com.linkedin.entity.Aspect;
import com.linkedin.form.FormInfo;
import com.linkedin.form.FormPrompt;
import com.linkedin.form.FormPromptArray;
import com.linkedin.form.StructuredPropertyParams;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.schema.SchemaMetadata;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;
import junit.framework.TestCase;
import org.testng.annotations.Test;

public class DeleteEntityUtilsTest extends TestCase {

  /** Tests that Aspect Processor deletes the entire struct if it no longer has any fields */
  @Test
  public void testEmptyStructRemoval() {
    final String value = "{\"key_a\": \"hello\"}";
    final Aspect aspect = RecordUtils.toRecordTemplate(Aspect.class, value);

    final PdlSchemaParser pdlSchemaParser = new PdlSchemaParser(new DefaultDataSchemaResolver());
    pdlSchemaParser.parse("record simple_record {\n" + "key_a: optional string\n" + "}");

    final DataSchema schema = pdlSchemaParser.lookupName("simple_record");
    final Aspect updatedAspect =
        DeleteEntityUtils.getAspectWithReferenceRemoved(
            "hello", aspect, schema, new PathSpec("key_a"));

    assertFalse(updatedAspect.data().containsKey("key_a"));
    assertTrue(updatedAspect.data().isEmpty());
  }

  /** Tests that Aspect Processor deletes & removes optional values from a struct. */
  @Test
  public void testOptionalFieldRemoval() {
    final String value = "{\"key_a\": \"hello\", \"key_b\": \"world\"}";
    final Aspect aspect = RecordUtils.toRecordTemplate(Aspect.class, value);

    final PdlSchemaParser pdlSchemaParser = new PdlSchemaParser(new DefaultDataSchemaResolver());
    pdlSchemaParser.parse(
        "record simple_record {\n" + "key_a: optional string\n" + "key_b: string\n" + "}");

    final DataSchema schema = pdlSchemaParser.lookupName("simple_record");
    final Aspect updatedAspect =
        DeleteEntityUtils.getAspectWithReferenceRemoved(
            "hello", aspect, schema, new PathSpec("key_a"));

    assertFalse(updatedAspect.data().containsKey("key_a"));
    assertTrue(updatedAspect.data().containsKey("key_b"));
    assertEquals("world", updatedAspect.data().get("key_b"));
  }

  /** Tests that Aspect Processor does not delete a non-optional value from a struct. */
  @Test
  public void testNonOptionalFieldRemoval() {
    final String value = "{\"key_a\": \"hello\", \"key_b\": \"world\"}";
    final Aspect aspect = RecordUtils.toRecordTemplate(Aspect.class, value);

    final PdlSchemaParser pdlSchemaParser = new PdlSchemaParser(new DefaultDataSchemaResolver());
    pdlSchemaParser.parse("record simple_record {\n" + "key_a: string\n" + "key_b: string\n" + "}");

    final DataSchema schema = pdlSchemaParser.lookupName("simple_record");
    assertNull(
        DeleteEntityUtils.getAspectWithReferenceRemoved(
            "hello", aspect, schema, new PathSpec("key_a")));
  }

  /**
   * Tests that Aspect Processor deletes a required value from a record referenced by another
   * record.
   */
  @Test
  public void testNestedFieldRemoval() {
    final String value = "{\"key_c\": {\"key_a\": \"hello\", \"key_b\": \"world\"}}";
    final Aspect aspect = RecordUtils.toRecordTemplate(Aspect.class, value);

    final PdlSchemaParser pdlSchemaParser = new PdlSchemaParser(new DefaultDataSchemaResolver());
    pdlSchemaParser.parse("record simple_record {\n" + "key_a: string\n" + "key_b: string\n" + "}");

    pdlSchemaParser.parse("record complex_record {\n" + "key_c: optional simple_record\n" + "}");

    final DataSchema schema = pdlSchemaParser.lookupName("complex_record");
    final Aspect updatedAspect =
        DeleteEntityUtils.getAspectWithReferenceRemoved(
            "hello", aspect, schema, new PathSpec("key_c", "key_a"));

    assertFalse(updatedAspect.data().containsKey("key_c"));
  }

  /**
   * Tests that Aspect Processor is able to delete an optional sub-field while preserving nested
   * structs.
   */
  @Test
  public void testOptionalNestedFieldRemoval() {
    final String value = "{\"key_c\": {\"key_a\": \"hello\", \"key_b\": \"world\"}}";
    final Aspect aspect = RecordUtils.toRecordTemplate(Aspect.class, value);

    final PdlSchemaParser pdlSchemaParser = new PdlSchemaParser(new DefaultDataSchemaResolver());
    pdlSchemaParser.parse(
        "record simple_record {\n" + "key_a: optional string\n" + "key_b: string\n" + "}");

    pdlSchemaParser.parse("record complex_record {\n" + "key_c: simple_record\n" + "}");

    final DataSchema schema = pdlSchemaParser.lookupName("complex_record");
    final Aspect updatedAspect =
        DeleteEntityUtils.getAspectWithReferenceRemoved(
            "hello", aspect, schema, new PathSpec("key_c", "key_a"));

    assertTrue(updatedAspect.data().containsKey("key_c"));
    assertNotSame(aspect.data().get("key_c"), updatedAspect.data().get("key_c"));

    // key_a should have been removed but not key_b
    assertFalse(((DataMap) updatedAspect.data().get("key_c")).containsKey("key_a"));
    assertTrue(((DataMap) updatedAspect.data().get("key_c")).containsKey("key_b"));
  }

  /**
   * Tests that the Aspect Processor will delete an entire struct if after removal of a field, it
   * becomes empty & is optional at some higher level.
   */
  @Test
  public void testRemovalOptionalFieldWithNonOptionalSubfield() {
    final String value = "{\"key_c\": {\"key_b\": \"world\"}}";
    final Aspect aspect = RecordUtils.toRecordTemplate(Aspect.class, value);

    final PdlSchemaParser pdlSchemaParser = new PdlSchemaParser(new DefaultDataSchemaResolver());
    pdlSchemaParser.parse(
        "record simple_record {\n" + "key_a: optional string\n" + "key_b: string\n" + "}");

    pdlSchemaParser.parse("record complex_record {\n" + "key_c: optional simple_record\n" + "}");

    final DataSchema schema = pdlSchemaParser.lookupName("complex_record");
    final Aspect updatedAspect =
        DeleteEntityUtils.getAspectWithReferenceRemoved(
            "world", aspect, schema, new PathSpec("key_c", "key_b"));

    assertFalse(updatedAspect.data().containsKey("key_c"));
  }

  @Test
  public void testRemovalFromSingleArray() {
    final String value = "{\"key_a\": [\"hello\"]}";
    final Aspect aspect = RecordUtils.toRecordTemplate(Aspect.class, value);

    final PdlSchemaParser pdlSchemaParser = new PdlSchemaParser(new DefaultDataSchemaResolver());
    pdlSchemaParser.parse("record simple_record {\n" + "key_a: array[string]\n" + "}");

    assertEquals(1, ((DataList) aspect.data().get("key_a")).size());

    final DataSchema schema = pdlSchemaParser.lookupName("simple_record");
    final Aspect updatedAspect =
        DeleteEntityUtils.getAspectWithReferenceRemoved(
            "hello", aspect, schema, new PathSpec("key_a", "*"));

    assertTrue(updatedAspect.data().containsKey("key_a"));
    assertTrue(((DataList) updatedAspect.data().get("key_a")).isEmpty());
  }

  @Test
  public void testRemovalFromMultipleArray() {
    final String value = "{\"key_a\": [\"hello\", \"world\"]}";
    final Aspect aspect = RecordUtils.toRecordTemplate(Aspect.class, value);

    final PdlSchemaParser pdlSchemaParser = new PdlSchemaParser(new DefaultDataSchemaResolver());
    pdlSchemaParser.parse("record simple_record {\n" + "key_a: array[string]\n" + "}");

    assertEquals(2, ((DataList) aspect.data().get("key_a")).size());

    final DataSchema schema = pdlSchemaParser.lookupName("simple_record");
    final Aspect updatedAspect =
        DeleteEntityUtils.getAspectWithReferenceRemoved(
            "hello", aspect, schema, new PathSpec("key_a", "*"));

    assertTrue(updatedAspect.data().containsKey("key_a"));
    assertEquals(1, ((DataList) updatedAspect.data().get("key_a")).size());
    assertEquals("world", ((DataList) updatedAspect.data().get("key_a")).get(0));
  }

  /**
   * Tests that Aspect Processor is able to remove sub-field from array field while preserving
   * nested structs.
   */
  @Test
  public void testRemovalNestedFieldFromArray() {
    final String value =
        "{\"key_c\": [{\"key_a\": \"hello\", \"key_b\": \"world\"}, {\"key_b\": \"extra info\"}]}";
    final Aspect aspect = RecordUtils.toRecordTemplate(Aspect.class, value);

    final PdlSchemaParser pdlSchemaParser = new PdlSchemaParser(new DefaultDataSchemaResolver());
    pdlSchemaParser.parse(
        "record simple_record {\n" + "key_a: optional string\n" + "key_b: string\n" + "}");

    pdlSchemaParser.parse("record complex_record {\n" + "key_c: array[simple_record]\n" + "}");

    assertEquals(2, ((DataList) aspect.data().get("key_c")).size());

    final DataSchema schema = pdlSchemaParser.lookupName("complex_record");
    final Aspect updatedAspect =
        DeleteEntityUtils.getAspectWithReferenceRemoved(
            "hello", aspect, schema, new PathSpec("key_c", "*", "key_a"));

    assertTrue(updatedAspect.data().containsKey("key_c"));
    assertEquals(2, ((DataList) updatedAspect.data().get("key_c")).size());

    assertNotSame(aspect.data().get("key_c"), updatedAspect.data().get("key_c"));

    // key_a field from first element from key_c should have been removed
    assertFalse(
        ((DataMap) ((DataList) updatedAspect.data().get("key_c")).get(0)).containsKey("key_a"));
    assertTrue(
        ((DataMap) ((DataList) updatedAspect.data().get("key_c")).get(0)).containsKey("key_b"));
    assertTrue(
        ((DataMap) ((DataList) updatedAspect.data().get("key_c")).get(1)).containsKey("key_b"));
    assertEquals(
        "world", ((DataMap) ((DataList) updatedAspect.data().get("key_c")).get(0)).get("key_b"));
    assertEquals(
        "extra info",
        ((DataMap) ((DataList) updatedAspect.data().get("key_c")).get(1)).get("key_b"));
  }

  /** Tests that Aspect Processor is able to remove element from array field. */
  @Test
  public void testRemovalElementFromArray() {
    final String value = "{\"key_c\": [{\"key_a\": \"hello\"}, {\"key_b\": \"extra info\"}]}";
    final Aspect aspect = RecordUtils.toRecordTemplate(Aspect.class, value);

    final PdlSchemaParser pdlSchemaParser = new PdlSchemaParser(new DefaultDataSchemaResolver());
    pdlSchemaParser.parse(
        "record simple_record {\n" + "key_a: optional string\n" + "key_b: optional string\n" + "}");

    pdlSchemaParser.parse("record complex_record {\n" + "key_c: array[simple_record]\n" + "}");

    assertEquals(2, ((DataList) aspect.data().get("key_c")).size());

    final DataSchema schema = pdlSchemaParser.lookupName("complex_record");
    final Aspect updatedAspect =
        DeleteEntityUtils.getAspectWithReferenceRemoved(
            "hello", aspect, schema, new PathSpec("key_c", "*", "key_a"));

    assertTrue(updatedAspect.data().containsKey("key_c"));
    assertEquals(2, ((DataList) updatedAspect.data().get("key_c")).size());

    // First element from key_c should have been emptied
    assertFalse(
        ((DataMap) ((DataList) updatedAspect.data().get("key_c")).get(0)).containsKey("key_a"));
    assertTrue(((DataMap) ((DataList) updatedAspect.data().get("key_c")).get(0)).isEmpty());
    assertTrue(
        ((DataMap) ((DataList) updatedAspect.data().get("key_c")).get(1)).containsKey("key_b"));
    assertEquals(
        "extra info",
        ((DataMap) ((DataList) updatedAspect.data().get("key_c")).get(1)).get("key_b"));
  }

  /** Tests that Aspect Processor removes array if empty when removing underlying structs */
  @Test
  public void testRemovalEmptyArray() {
    final String value = "{\"key_c\": [{\"key_a\": \"hello\"}]}";
    final Aspect aspect = RecordUtils.toRecordTemplate(Aspect.class, value);

    final PdlSchemaParser pdlSchemaParser = new PdlSchemaParser(new DefaultDataSchemaResolver());
    pdlSchemaParser.parse(
        "record simple_record {\n" + "key_a: optional string\n" + "key_b: optional string\n" + "}");

    pdlSchemaParser.parse("record complex_record {\n" + "key_c: array[simple_record]\n" + "}");

    assertEquals(1, ((DataList) aspect.data().get("key_c")).size());

    final DataSchema schema = pdlSchemaParser.lookupName("complex_record");
    final Aspect updatedAspect =
        DeleteEntityUtils.getAspectWithReferenceRemoved(
            "hello", aspect, schema, new PathSpec("key_c", "*", "key_a"));

    assertTrue(updatedAspect.data().containsKey("key_c"));
    assertEquals(1, ((DataList) updatedAspect.data().get("key_c")).size());
    assertTrue(((DataMap) ((DataList) updatedAspect.data().get("key_c")).get(0)).isEmpty());
  }

  /** Tests that Aspect Processor removes optional array field from struct when it is empty */
  @Test
  public void testRemovalOptionalEmptyArray() {
    final String value = "{\"key_c\": [{\"key_a\": \"hello\"}]}";
    final Aspect aspect = RecordUtils.toRecordTemplate(Aspect.class, value);

    final PdlSchemaParser pdlSchemaParser = new PdlSchemaParser(new DefaultDataSchemaResolver());
    pdlSchemaParser.parse(
        "record simple_record {\n" + "key_a: string\n" + "key_b: optional string\n" + "}");

    pdlSchemaParser.parse(
        "record complex_record {\n" + "key_c: optional array[simple_record]\n" + "}");

    assertEquals(1, ((DataList) aspect.data().get("key_c")).size());

    final DataSchema schema = pdlSchemaParser.lookupName("complex_record");
    final Aspect updatedAspect =
        DeleteEntityUtils.getAspectWithReferenceRemoved(
            "hello", aspect, schema, new PathSpec("key_c", "*", "key_a"));

    // contains an empty key_c
    assertTrue(updatedAspect.data().containsKey("key_c"));
    assertTrue(((DataList) updatedAspect.data().get("key_c")).isEmpty());
  }

  /**
   * Tests that Aspect Processor removes nested structs more than 1 level deep from an optional
   * field.
   */
  @Test
  public void testNestedNonOptionalSubFieldsOnOptionalField() {
    final String value = "{\"key_c\": {\"key_b\": {\"key_a\": \"hello\"}}}";
    final Aspect aspect = RecordUtils.toRecordTemplate(Aspect.class, value);

    final PdlSchemaParser pdlSchemaParser = new PdlSchemaParser(new DefaultDataSchemaResolver());
    pdlSchemaParser.parse("record simple_record_1 {\n" + "key_a: string\n" + "}");

    pdlSchemaParser.parse("record simple_record_2 {\n" + "key_b: simple_record_1\n" + "}");

    pdlSchemaParser.parse("record complex_record {\n" + "key_c: optional simple_record_2\n" + "}");

    assertTrue(aspect.data().containsKey("key_c"));

    final DataSchema schema = pdlSchemaParser.lookupName("complex_record");
    final Aspect updatedAspect =
        DeleteEntityUtils.getAspectWithReferenceRemoved(
            "hello", aspect, schema, new PathSpec("key_c", "key_b", "key_a"));

    assertFalse(updatedAspect.data().containsKey("key_c"));
  }

  /**
   * Tests that the aspect processor is able to remove fields that are deeply nested where the
   * top-level field is optional. This example is based on the SchemaMetadata object.
   */
  @Test
  public void testSchemaMetadataDelete() {
    final String value =
        "{\"fields\": [{\"globalTags\": {\"tags\": [{\"tag\": \"urn:li:tag:Dimension\"}]}}]}";
    final Aspect aspect = RecordUtils.toRecordTemplate(Aspect.class, value);

    final Aspect updatedAspect =
        DeleteEntityUtils.getAspectWithReferenceRemoved(
            "urn:li:tag:Dimension",
            aspect,
            SchemaMetadata.dataSchema(),
            new PathSpec("fields", "*", "globalTags", "tags", "*", "tag"));

    assertFalse(updatedAspect.data().toString().contains("urn:li:tag:Dimension"));
    assertTrue(updatedAspect.data().containsKey("fields"));
    // tags must be empty, not field
    assertEquals(1, ((DataList) updatedAspect.data().get("fields")).size());
    assertEquals(
        0,
        ((DataList)
                ((DataMap)
                        ((DataMap) ((DataList) updatedAspect.data().get("fields")).get(0))
                            .get("globalTags"))
                    .get("tags"))
            .size());
  }

  @Test
  public void testRemovePromptsFromFormInfo() {
    Urn deletedPropertyUrn = UrnUtils.getUrn("urn:li:structuredProperty:1");
    Urn existingPropertyUrn = UrnUtils.getUrn("urn:li:structuredProperty:2");
    List<FormPrompt> prompts = new ArrayList<>();
    prompts.add(
        new FormPrompt()
            .setId("1")
            .setStructuredPropertyParams(
                new StructuredPropertyParams().setUrn(deletedPropertyUrn)));
    prompts.add(
        new FormPrompt()
            .setId("2")
            .setStructuredPropertyParams(
                new StructuredPropertyParams().setUrn(existingPropertyUrn)));
    FormInfo formInfo = new FormInfo().setPrompts(new FormPromptArray(prompts));

    FormInfo updatedFormInfo =
        DeleteEntityUtils.removePromptsFromFormInfoAspect(formInfo, deletedPropertyUrn);

    assertEquals(updatedFormInfo.getPrompts().size(), 1);
    assertEquals(
        updatedFormInfo.getPrompts(),
        formInfo.getPrompts().stream()
            .filter(prompt -> !prompt.getId().equals("1"))
            .collect(Collectors.toList()));
  }

  @Test
  public void testFilterForStructuredPropDeletion() {
    Urn deletedPropertyUrn = UrnUtils.getUrn("urn:li:structuredProperty:1");

    final CriterionArray criterionArray = new CriterionArray();
    criterionArray.add(
        new Criterion()
            .setField("structuredPropertyPromptUrns")
            .setValues(new StringArray(deletedPropertyUrn.toString()))
            .setNegated(false)
            .setCondition(Condition.EQUAL));
    Filter expectedFilter =
        new Filter()
            .setOr(
                new ConjunctiveCriterionArray(new ConjunctiveCriterion().setAnd(criterionArray)));

    assertEquals(
        DeleteEntityUtils.getFilterForStructuredPropertyDeletion(deletedPropertyUrn),
        expectedFilter);
  }

  @Test
  public void testEntityNamesForStructuredPropDeletion() {
    assertEquals(
        DeleteEntityUtils.getEntityNamesForStructuredPropertyDeletion(), ImmutableList.of("form"));
  }

  @Test
  public void testFormDeletionFilterFindsVerificationOnlyAssets() {
    // Regression: an asset whose only link to the form is a verification was never cleaned.
    final Urn deletedFormUrn = UrnUtils.getUrn("urn:li:form:verifiedOnly");

    final boolean findsVerifications =
        DeleteEntityUtils.getFilterForFormDeletion(deletedFormUrn).getOr().stream()
            .anyMatch(
                conjunct ->
                    conjunct.getAnd().size() == 1
                        && conjunct.getAnd().get(0).getField().equals("verifiedForms")
                        && conjunct.getAnd().get(0).getCondition() == Condition.EQUAL
                        && conjunct
                            .getAnd()
                            .get(0)
                            .getValues()
                            .equals(new StringArray(deletedFormUrn.toString())));

    assertTrue(findsVerifications);
  }

  @Test
  public void testRemoveFormProposalOnlyAppliesToExistingFormsAspect() {
    // Regression: written asynchronously without If-Match: *, the forms proposal recreates an
    // asset hard-deleted before it is applied.
    final Urn deletedFormUrn = UrnUtils.getUrn("urn:li:form:deleted");
    final Forms forms =
        new Forms()
            .setIncompleteForms(new FormAssociationArray())
            .setCompletedForms(new FormAssociationArray())
            .setVerifications(
                new FormVerificationAssociationArray(
                    new FormVerificationAssociation().setForm(deletedFormUrn)));

    final MetadataChangeProposal proposal =
        DeleteEntityUtils.removeFormFromFormsAspect(
            forms,
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,asset,PROD)"),
            deletedFormUrn);

    assertNotNull(proposal);
    assertNotNull(proposal.getHeaders());
    assertEquals(proposal.getHeaders().get(MCPItem.HTTP_HEADER_IF_MATCH), MCPItem.IF_MATCH_ANY);
  }

  @Test
  public void testGetFilterForFileDeletion() {
    Urn deletedEntityUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:kafka,Test,PROD)");

    final CriterionArray criterionArray = new CriterionArray();
    criterionArray.add(
        CriterionUtils.buildCriterion(
            "referencedByAsset", Condition.EQUAL, deletedEntityUrn.toString()));

    Filter expectedFilter =
        new Filter()
            .setOr(
                new ConjunctiveCriterionArray(new ConjunctiveCriterion().setAnd(criterionArray)));

    assertEquals(DeleteEntityUtils.getFilterForFileDeletion(deletedEntityUrn), expectedFilter);
  }

  @Test
  public void testBuildSoftDeleteProposal() {
    Urn fileUrn = UrnUtils.getUrn("urn:li:dataHubFile:test-file-id");

    var proposal = DeleteEntityUtils.buildSoftDeleteProposal(fileUrn);

    assertEquals(proposal.getEntityUrn(), fileUrn);
    assertEquals(proposal.getEntityType(), "dataHubFile");
    assertEquals(proposal.getAspectName(), "status");
    assertEquals(proposal.getChangeType(), com.linkedin.events.metadata.ChangeType.UPSERT);
    assertNotNull(proposal.getAspect());
  }
}
