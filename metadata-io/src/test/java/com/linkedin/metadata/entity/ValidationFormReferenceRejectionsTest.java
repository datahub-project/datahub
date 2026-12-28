package com.linkedin.metadata.entity;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.FormAssociation;
import com.linkedin.common.FormAssociationArray;
import com.linkedin.common.Forms;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.plugins.validation.ValidationSubType;
import com.linkedin.metadata.aspect.plugins.validation.WriteRejectedException;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Set;
import org.testng.annotations.Test;

public class ValidationFormReferenceRejectionsTest {

  private static final Urn FORM = UrnUtils.getUrn("urn:li:form:deleted");
  private static final Urn D1 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,d1,PROD)");
  private static final Urn D2 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,d2,PROD)");

  private final OperationContext opContext =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private final ValidationFormReferenceRejections rejections =
      new ValidationFormReferenceRejections();

  @Test
  public void authorizationEndsThePass() {
    // Regression: a missing privilege, checked the same way for every asset, is counted as a
    // rejection and reported as a 422 after the pass, instead of ending the pass so the caller sees
    // the 403 at once.
    assertTrue(rejections.endsPass(rejection(ValidationSubType.AUTHORIZATION)));
  }

  @Test
  public void otherRejectionsAreCounted() {
    // Regression: a failed precondition or a validator rejecting one asset ends the pass and leaves
    // the rest uncleaned.
    assertFalse(rejections.endsPass(rejection(ValidationSubType.PRECONDITION)));
    assertFalse(rejections.endsPass(rejection(ValidationSubType.VALIDATION)));
    assertFalse(rejections.endsPass(new WriteRejectedException("rejected") {}));
  }

  @Test
  public void passEndedKeepsTheSubtypeAndNamesOnlyTheForm() {
    // Regression: the rejection is rethrown as is, so the 403 or 412 body names an asset the caller
    // may not be allowed to see.
    for (ValidationSubType subType :
        List.of(ValidationSubType.PRECONDITION, ValidationSubType.AUTHORIZATION)) {
      final RuntimeException failure = rejections.passEnded(FORM, rejection(subType));

      assertTrue(failure instanceof ValidationException);
      final ValidationExceptionCollection collection =
          ((ValidationException) failure).getValidationExceptionCollection();
      assertNotNull(collection);
      assertEquals(collection.getSubTypes(), Set.of(subType));
      assertFalse(failure.getMessage().contains(D1.toString()));
      assertTrue(failure.getMessage().contains(FORM.toString()));
    }
  }

  @Test
  public void rejectedIsOneNonRetryableValidationFailureNamingTheSample() {
    // Regression: a message-only exception carries no subtype and is retried as transient.
    final RuntimeException failure =
        rejections.rejected(opContext, FORM, 12, List.of(formsOf(D1), formsOf(D2)));

    assertTrue(failure instanceof ValidationException);
    final ValidationExceptionCollection collection =
        ((ValidationException) failure).getValidationExceptionCollection();
    assertNotNull(collection);
    assertEquals(collection.getSubTypes(), Set.of(ValidationSubType.VALIDATION));
    assertTrue(collection.containsKey(Pair.of(D1, "forms")));
    assertTrue(collection.containsKey(Pair.of(D2, "forms")));
  }

  @Test
  public void rejectedNamesTheCommandThatRemovesTheFormLater() {
    // Regression: after a delete from the UI the form is already gone, so retrying the delete is
    // not possible and the failure gave no other way to remove the form from the rejected assets.
    final RuntimeException failure = rejections.rejected(opContext, FORM, 1, List.of(formsOf(D1)));

    assertTrue(failure.getMessage().contains("datahub delete references --urn " + FORM));
  }

  private static ValidationException rejection(final ValidationSubType subType) {
    final BatchItem item = mock(BatchItem.class);
    when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(item.getUrn()).thenReturn(D1);
    when(item.getAspectName()).thenReturn("forms");
    final AspectValidationException exception =
        switch (subType) {
          case PRECONDITION ->
              AspectValidationException.forPrecondition(item, "version mismatch on " + D1);
          case AUTHORIZATION ->
              AspectValidationException.forAuth(item, "not authorized to change " + D1);
          default -> AspectValidationException.forItem(item, "rejected by a validator: " + D1);
        };
    final ValidationExceptionCollection collection = ValidationExceptionCollection.newCollection();
    collection.addException(exception);
    return new ValidationException(collection);
  }

  private static MetadataChangeProposal formsOf(final Urn asset) {
    return AspectUtils.buildMetadataChangeProposal(
        asset,
        "forms",
        new Forms()
            .setIncompleteForms(
                new FormAssociationArray(List.of(new FormAssociation().setUrn(FORM))))
            .setCompletedForms(new FormAssociationArray()));
  }
}
