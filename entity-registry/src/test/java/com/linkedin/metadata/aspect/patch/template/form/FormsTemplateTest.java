package com.linkedin.metadata.aspect.patch.template.form;

import static org.testng.Assert.*;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.FormAssociation;
import com.linkedin.common.FormAssociationArray;
import com.linkedin.common.FormPromptAssociation;
import com.linkedin.common.FormVerificationAssociation;
import com.linkedin.common.FormVerificationAssociationArray;
import com.linkedin.common.Forms;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.aspect.patch.builder.FormsPatchBuilder;
import com.linkedin.mxe.MetadataChangeProposal;
import jakarta.json.Json;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.JsonPatch;
import jakarta.json.JsonPatchBuilder;
import java.io.StringReader;
import java.nio.charset.StandardCharsets;
import org.testng.annotations.Test;

public class FormsTemplateTest {

  private static final String TEST_DATASET_URN =
      "urn:li:dataset:(urn:li:dataPlatform:hive,SampleTable,PROD)";

  @Test
  public void testPatchForms() throws Exception {
    FormsTemplate template = new FormsTemplate();
    Forms forms = template.getDefault();
    JsonPatchBuilder patchBuilder = Json.createPatchBuilder();

    // Create an incomplete form association
    Urn formUrn = UrnUtils.getUrn("urn:li:form:testForm1");
    String promptId1 = "prompt-1";
    Urn actor = UrnUtils.getUrn("urn:li:corpuser:testUser");

    // Create initial prompt
    JsonObjectBuilder promptBuilder =
        Json.createObjectBuilder()
            .add("id", promptId1)
            .add("isComplete", false)
            .add(
                "lastModified",
                Json.createObjectBuilder().add("time", 123456789L).add("actor", actor.toString()));

    // Create form with prompts
    JsonObjectBuilder formBuilder =
        Json.createObjectBuilder()
            .add("urn", formUrn.toString())
            .add("isComplete", false)
            .add("prompts", Json.createObjectBuilder().add(promptId1, promptBuilder));

    patchBuilder.add("/forms/" + formUrn, formBuilder.build());

    Forms result = template.applyPatch(forms, patchBuilder.build());

    // Verify initial form state
    assertEquals(result.getIncompleteForms().size(), 1);
    FormAssociation addedForm = result.getIncompleteForms().get(0);
    assertEquals(addedForm.getUrn(), formUrn);
    assertEquals(addedForm.getIncompletePrompts().size(), 1);
    assertEquals(addedForm.getIncompletePrompts().get(0).getId(), promptId1);

    // Move form to completed and add a prompt
    JsonPatchBuilder completePatchBuilder = Json.createPatchBuilder();

    // Add another prompt
    String promptId2 = "prompt-2";
    JsonObjectBuilder newPromptBuilder =
        Json.createObjectBuilder()
            .add("id", promptId2)
            .add("isComplete", true)
            .add(
                "lastModified",
                Json.createObjectBuilder().add("time", 987654321L).add("actor", actor.toString()));

    // First prompt now complete
    JsonObjectBuilder updatedPromptBuilder =
        Json.createObjectBuilder()
            .add("id", promptId1)
            .add("isComplete", true)
            .add(
                "lastModified",
                Json.createObjectBuilder().add("time", 987654321L).add("actor", actor.toString()));

    JsonObjectBuilder completeFormBuilder =
        Json.createObjectBuilder()
            .add("urn", formUrn.toString())
            .add("isComplete", true)
            .add(
                "prompts",
                Json.createObjectBuilder()
                    .add(promptId1, updatedPromptBuilder)
                    .add(promptId2, newPromptBuilder));

    completePatchBuilder.add("/forms/" + formUrn, completeFormBuilder.build());

    Forms completeResult = template.applyPatch(result, completePatchBuilder.build());
    assertEquals(completeResult.getIncompleteForms().size(), 0);
    assertEquals(completeResult.getCompletedForms().size(), 1);

    FormAssociation completedForm = completeResult.getCompletedForms().get(0);
    assertEquals(completedForm.getUrn(), formUrn);
    assertEquals(completedForm.getCompletedPrompts().size(), 2);

    // Add verification
    JsonPatchBuilder verifyPatchBuilder = Json.createPatchBuilder();
    JsonObjectBuilder verificationBuilder =
        Json.createObjectBuilder().add("form", formUrn.toString());

    verifyPatchBuilder.add("/verifications/" + formUrn, verificationBuilder.build());

    Forms verifiedResult = template.applyPatch(completeResult, verifyPatchBuilder.build());
    assertEquals(verifiedResult.getVerifications().size(), 1);
    assertEquals(verifiedResult.getVerifications().get(0).getForm(), formUrn);

    // Clean up
    JsonPatchBuilder cleanupBuilder = Json.createPatchBuilder();
    cleanupBuilder.remove("/forms/" + formUrn);
    cleanupBuilder.remove("/verifications/" + formUrn);

    Forms cleanResult = template.applyPatch(verifiedResult, cleanupBuilder.build());
    assertEquals(
        cleanResult,
        template.getDefault().setVerifications(new FormVerificationAssociationArray()));
  }

  @Test
  public void testPatchWithBuilder() throws Exception {
    FormsTemplate template = new FormsTemplate();
    Forms forms = template.getDefault();

    Urn datasetUrn = UrnUtils.getUrn(TEST_DATASET_URN);
    Urn formUrn = UrnUtils.getUrn("urn:li:form:testForm1");
    Urn actor = UrnUtils.getUrn("urn:li:corpuser:testUser");

    AuditStamp auditStamp = new AuditStamp().setActor(actor).setTime(123L);

    // Create a form with a prompt using the builder
    FormPromptAssociation prompt = new FormPromptAssociation();
    prompt.setId("test-prompt-1");
    prompt.setLastModified(auditStamp);

    FormsPatchBuilder builder = new FormsPatchBuilder();
    builder.urn(datasetUrn);
    FormAssociation formAssociation = new FormAssociation().setUrn(formUrn);
    builder.setFormIncomplete(formAssociation);
    builder.markPromptIncomplete(formUrn, prompt);
    JsonPatch patch = convertToJsonPatch(builder.build());

    Forms result = template.applyPatch(forms, patch);
    assertEquals(result.getIncompleteForms().size(), 1);
    FormAssociation addedForm = result.getIncompleteForms().get(0);
    assertEquals(addedForm.getIncompletePrompts().size(), 1);
    assertEquals(addedForm.getIncompletePrompts().get(0).getId(), prompt.getId());

    // Complete the prompt
    FormsPatchBuilder completeBuilder = new FormsPatchBuilder();
    completeBuilder.urn(datasetUrn);
    completeBuilder.completePrompt(formUrn, prompt);
    JsonPatch completePatch = convertToJsonPatch(completeBuilder.build());

    Forms completeResult = template.applyPatch(result, completePatch);
    assertEquals(completeResult.getIncompleteForms().size(), 1);
    assertEquals(completeResult.getIncompleteForms().get(0).getCompletedPrompts().size(), 1);
    assertEquals(completeResult.getIncompleteForms().get(0).getIncompletePrompts().size(), 0);

    // Complete the form
    FormAssociation form = completeResult.getIncompleteForms().get(0);
    FormsPatchBuilder formCompleteBuilder = new FormsPatchBuilder();
    formCompleteBuilder.urn(datasetUrn);
    formCompleteBuilder.completeForm(form);
    JsonPatch formCompletePatch = convertToJsonPatch(formCompleteBuilder.build());

    Forms formCompleteResult = template.applyPatch(completeResult, formCompletePatch);
    assertEquals(formCompleteResult.getIncompleteForms().size(), 0);
    assertEquals(formCompleteResult.getCompletedForms().size(), 1);

    // Add verification
    FormVerificationAssociation verification = new FormVerificationAssociation();
    verification.setForm(formUrn);
    FormsPatchBuilder verifyBuilder = new FormsPatchBuilder();
    verifyBuilder.urn(datasetUrn);
    verifyBuilder.verifyForm(verification);
    JsonPatch verifyPatch = convertToJsonPatch(verifyBuilder.build());

    Forms verifiedResult = template.applyPatch(formCompleteResult, verifyPatch);
    assertEquals(verifiedResult.getVerifications().size(), 1);
    assertEquals(verifiedResult.getVerifications().get(0).getForm(), formUrn);
  }

  @Test
  public void testBuildAndCleanup() throws Exception {
    FormsTemplate template = new FormsTemplate();
    Forms forms = template.getDefault();

    Urn datasetUrn = UrnUtils.getUrn(TEST_DATASET_URN);
    Urn formUrn = UrnUtils.getUrn("urn:li:form:testForm1");
    Urn actor = UrnUtils.getUrn("urn:li:corpuser:testUser");

    FormAssociation form = new FormAssociation();
    form.setUrn(formUrn);

    // Add form with prompts and verify it
    FormPromptAssociation prompt = new FormPromptAssociation();
    prompt.setId("test-prompt-1");
    prompt.setLastModified(new AuditStamp().setActor(actor).setTime(123L));

    FormsPatchBuilder builder = new FormsPatchBuilder();
    builder.urn(datasetUrn);
    builder.completePrompt(formUrn, prompt);
    builder.completeForm(form);

    FormVerificationAssociation verification = new FormVerificationAssociation();
    verification.setForm(formUrn);
    builder.verifyForm(verification);

    JsonPatch patch = convertToJsonPatch(builder.build());
    Forms result = template.applyPatch(forms, patch);

    // Verify state before cleanup
    assertEquals(result.getCompletedForms().size(), 1);
    assertEquals(result.getVerifications().size(), 1);

    // Clean up everything
    FormsPatchBuilder cleanupBuilder = new FormsPatchBuilder();
    cleanupBuilder.urn(datasetUrn);
    cleanupBuilder.removeForm(formUrn);
    cleanupBuilder.removeFormVerification(formUrn);
    JsonPatch cleanupPatch = convertToJsonPatch(cleanupBuilder.build());

    Forms cleanResult = template.applyPatch(result, cleanupPatch);
    assertEquals(
        cleanResult,
        template.getDefault().setVerifications(new FormVerificationAssociationArray()));
  }

  @Test
  public void testAddFormWithoutIsCompleteLandsIncomplete() throws Exception {
    FormsTemplate template = new FormsTemplate();
    Urn formUrn = UrnUtils.getUrn("urn:li:form:testForm1");

    JsonPatchBuilder patchBuilder = Json.createPatchBuilder();
    patchBuilder.add(
        "/forms/" + formUrn, Json.createObjectBuilder().add("urn", formUrn.toString()).build());

    Forms result = template.applyPatch(template.getDefault(), patchBuilder.build());

    assertEquals(result.getIncompleteForms().size(), 1);
    assertEquals(result.getIncompleteForms().get(0).getUrn(), formUrn);
    assertEquals(result.getCompletedForms().size(), 0);
  }

  @Test
  public void testAddPromptUnderAbsentFormWithoutIsComplete() throws Exception {
    FormsTemplate template = new FormsTemplate();
    Urn formUrn = UrnUtils.getUrn("urn:li:form:notOnAsset");
    Urn actor = UrnUtils.getUrn("urn:li:corpuser:testUser");

    JsonPatchBuilder patchBuilder = Json.createPatchBuilder();
    patchBuilder.add(
        "/forms/" + formUrn + "/prompts/p1",
        Json.createObjectBuilder()
            .add("id", "p1")
            .add(
                "lastModified",
                Json.createObjectBuilder().add("time", 123L).add("actor", actor.toString()))
            .build());

    Forms result = template.applyPatch(template.getDefault(), patchBuilder.build());

    assertEquals(result.getCompletedForms().size(), 0);
    assertEquals(result.getIncompleteForms().size(), 1);
    FormAssociation form = result.getIncompleteForms().get(0);
    assertEquals(form.getIncompletePrompts().size(), 1);
    assertEquals(form.getIncompletePrompts().get(0).getId(), "p1");
    assertEquals(form.getCompletedPrompts().size(), 0);
  }

  @Test
  public void testCompleteFormWithSlashInUrn() throws Exception {
    FormsTemplate template = new FormsTemplate();
    Urn datasetUrn = UrnUtils.getUrn(TEST_DATASET_URN);
    Urn formUrn = UrnUtils.getUrn("urn:li:form:a/b");
    Forms forms = template.getDefault();
    forms.setIncompleteForms(new FormAssociationArray(new FormAssociation().setUrn(formUrn)));

    FormsPatchBuilder builder = new FormsPatchBuilder();
    builder.urn(datasetUrn);
    builder.completeForm(new FormAssociation().setUrn(formUrn));
    Forms result = template.applyPatch(forms, convertToJsonPatch(builder.build()));

    assertEquals(result.getIncompleteForms().size(), 0);
    assertEquals(result.getCompletedForms().size(), 1);
    assertEquals(result.getCompletedForms().get(0).getUrn(), formUrn);
  }

  @Test
  public void testAddAtIncompleteFormsIndexIsRejected() {
    FormsTemplate template = new FormsTemplate();
    Forms forms = template.getDefault();
    forms.setIncompleteForms(
        new FormAssociationArray(
            new FormAssociation().setUrn(UrnUtils.getUrn("urn:li:form:testForm1"))));

    JsonPatch patch =
        Json.createPatchBuilder()
            .add(
                "/incompleteForms/0",
                Json.createObjectBuilder().add("urn", "urn:li:form:testForm2").build())
            .build();

    IllegalArgumentException e =
        expectThrows(IllegalArgumentException.class, () -> template.applyPatch(forms, patch));
    assertTrue(e.getMessage().contains("/incompleteForms/0"), e.getMessage());
  }

  @Test
  public void testRemoveUnderCompletedFormsIsRejected() {
    FormsTemplate template = new FormsTemplate();
    Urn formUrn = UrnUtils.getUrn("urn:li:form:testForm1");
    Forms forms = template.getDefault();
    forms.setCompletedForms(new FormAssociationArray(new FormAssociation().setUrn(formUrn)));

    // Without the check this removes the entry, which rebaseFields then restores from forms.
    JsonPatch patch = Json.createPatchBuilder().remove("/completedForms/" + formUrn).build();

    IllegalArgumentException e =
        expectThrows(IllegalArgumentException.class, () -> template.applyPatch(forms, patch));
    assertTrue(e.getMessage().contains("/completedForms/" + formUrn), e.getMessage());
  }

  public static JsonPatch convertToJsonPatch(MetadataChangeProposal mcp) {
    try {
      return Json.createPatch(
          Json.createReader(
                  new StringReader(mcp.getAspect().getValue().asString(StandardCharsets.UTF_8)))
              .readArray());
    } catch (RuntimeException e) {
      throw new IllegalArgumentException("Invalid JSON Patch: " + mcp.getAspect().getValue(), e);
    }
  }
}
