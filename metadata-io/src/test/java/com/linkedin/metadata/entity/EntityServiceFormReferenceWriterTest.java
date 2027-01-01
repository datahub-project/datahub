package com.linkedin.metadata.entity;

import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.ByteString;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationSubType;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** {@link EntityServiceFormReferenceWriter} against a real store. */
public class EntityServiceFormReferenceWriterTest {

  private static final Urn FORM = UrnUtils.getUrn("urn:li:form:f1");
  private static final Urn ASSET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,asset,PROD)");

  private DeleteEntityServiceFormCleanupTest.RealStore store;
  private RejectingFormsValidator validator;

  @BeforeMethod
  public void setup(Method method) {
    validator = new RejectingFormsValidator();
    store =
        DeleteEntityServiceFormCleanupTest.RealStore.open(
            getClass().getSimpleName() + method.getName(), registryWith(validator));
  }

  @AfterMethod
  public void tearDown() {
    store.close();
  }

  @Test
  public void illegalArgumentRejectionCountsAsFailureNotSkip() {
    // Regression: a batch rejection returns null from ingest, like an If-Match skip, and the
    // asset keeps the form while the pass reports success.
    store.putKey(ASSET);
    final FormReferenceWriter writer = store.writer();

    // Batch building turns the unparsable patch's IllegalArgumentException into a rejection.
    final MetadataChangeProposal unparsable =
        DeleteEntityUtils.removeFormFromFormsAspect(ASSET, FORM);
    unparsable.setAspect(
        new GenericAspect()
            .setContentType("application/json")
            .setValue(ByteString.copyString("not a json patch", StandardCharsets.UTF_8)));
    assertEquals(
        writer.write(
            store.opContext, FORM, unparsable, AuditStampUtils.createDefaultAuditStamp(), false),
        FormReferenceWriter.Outcome.REJECTED);

    // The asset exists but has no forms aspect: If-Match: * skips the patch.
    assertEquals(
        writer.write(
            store.opContext,
            FORM,
            DeleteEntityUtils.removeFormFromFormsAspect(ASSET, FORM),
            AuditStampUtils.createDefaultAuditStamp(),
            false),
        FormReferenceWriter.Outcome.SKIPPED);
    assertNull(store.entityService.getLatestAspect(store.opContext, ASSET, "forms"));
  }

  @Test
  public void preCommitRejectionCountsAsFailureNotSkip() {
    // Regression: under a system context the store leaves a pre-commit rejection out and returns
    // nothing, which reads as an If-Match skip, and the asset keeps the form.
    store.assign(ASSET, FORM);
    validator.rejectAs = ValidationSubType.VALIDATION;

    assertEquals(
        store
            .writer()
            .write(
                store.opContext,
                FORM,
                DeleteEntityUtils.removeFormFromFormsAspect(ASSET, FORM),
                AuditStampUtils.createDefaultAuditStamp(),
                false),
        FormReferenceWriter.Outcome.REJECTED);
    assertTrue(store.hasForm(ASSET, FORM));
  }

  @Test
  public void preCommitPreconditionFailureIsThrownNotRejected() {
    // Regression: a precondition failure, which a retry resolves, counts as a permanent rejection.
    store.assign(ASSET, FORM);
    validator.rejectAs = ValidationSubType.PRECONDITION;

    final ValidationException thrown =
        expectThrows(
            ValidationException.class,
            () ->
                store
                    .writer()
                    .write(
                        store.opContext,
                        FORM,
                        DeleteEntityUtils.removeFormFromFormsAspect(ASSET, FORM),
                        AuditStampUtils.createDefaultAuditStamp(),
                        false));

    assertNotNull(thrown.getValidationExceptionCollection());
    assertTrue(
        thrown
            .getValidationExceptionCollection()
            .getSubTypes()
            .contains(ValidationSubType.PRECONDITION));
    // Regression: the pass-ending error named the asset, which the caller may not be allowed to see
    assertFalse(thrown.getMessage().contains(ASSET.toString()));
    // It names the form and how to remove it from the assets later.
    assertTrue(
        thrown.getMessage().contains("datahub delete references --urn " + FORM),
        thrown.getMessage());
    assertTrue(store.hasForm(ASSET, FORM));
  }

  @Test
  public void authorizationRejectionIsRethrownNotRejected() {
    // Regression: a caller without the forms privilege gets a 422 "asset(s) rejected" instead of
    // the authorization failure, because the denial is counted as a rejection.
    store.assign(ASSET, FORM);
    validator.rejectAs = ValidationSubType.AUTHORIZATION;

    final ValidationException thrown =
        expectThrows(
            ValidationException.class,
            () ->
                store
                    .writer()
                    .write(
                        store.opContext,
                        FORM,
                        DeleteEntityUtils.removeFormFromFormsAspect(ASSET, FORM),
                        AuditStampUtils.createDefaultAuditStamp(),
                        false));

    assertNotNull(thrown.getValidationExceptionCollection());
    assertTrue(
        thrown
            .getValidationExceptionCollection()
            .getSubTypes()
            .contains(ValidationSubType.AUTHORIZATION));
    // Regression: the pass-ending error named the asset, which the caller may not be allowed to see
    assertFalse(thrown.getMessage().contains(ASSET.toString()));
    // It names the form and how to remove it from the assets later.
    assertTrue(
        thrown.getMessage().contains("datahub delete references --urn " + FORM),
        thrown.getMessage());
    assertTrue(store.hasForm(ASSET, FORM));
  }

  /** The default registry, with {@code validator} added to its validators. */
  private static EntityRegistry registryWith(@Nonnull AspectPayloadValidator validator) {
    final EntityRegistry registry = spy(TestOperationContexts.defaultEntityRegistry());
    final List<AspectPayloadValidator> validators =
        new ArrayList<>(registry.getAllAspectPayloadValidators());
    validators.add(validator);
    doReturn(validators).when(registry).getAllAspectPayloadValidators();
    return registry;
  }

  /**
   * Rejects every forms write at pre-commit with {@code rejectAs}; passes everything while it is
   * null, so a test can seed the store first.
   */
  private static final class RejectingFormsValidator extends AspectPayloadValidator {
    private AspectPluginConfig config =
        AspectPluginConfig.builder()
            .className(RejectingFormsValidator.class.getName())
            .enabled(true)
            .supportedOperations(List.of(ChangeType.UPSERT.toString(), ChangeType.PATCH.toString()))
            .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
            .build();
    ValidationSubType rejectAs;

    @Nonnull
    @Override
    public AspectPluginConfig getConfig() {
      return config;
    }

    @Override
    public AspectPayloadValidator setConfig(@Nonnull AspectPluginConfig config) {
      this.config = config;
      return this;
    }

    @Override
    protected Stream<AspectValidationException> validateProposedAspects(
        @Nonnull OperationFingerprint operationContext,
        @Nonnull Collection<? extends BatchItem> mcpItems,
        @Nonnull RetrieverContext retrieverContext) {
      return Stream.empty();
    }

    @Override
    protected Stream<AspectValidationException> validatePreCommitAspects(
        @Nonnull OperationFingerprint operationContext,
        @Nonnull Collection<ChangeMCP> changeMCPs,
        @Nonnull RetrieverContext retrieverContext) {
      if (rejectAs == null) {
        return Stream.empty();
      }
      return changeMCPs.stream()
          .filter(item -> item.getAspectName().equals("forms"))
          .map(
              item ->
                  rejectAs == ValidationSubType.AUTHORIZATION
                      ? AspectValidationException.forAuth(
                          item, "forms write refused on entity: " + item.getUrn())
                      : new AspectValidationException(
                          item, "forms write refused on entity: " + item.getUrn(), rejectAs));
    }
  }
}
