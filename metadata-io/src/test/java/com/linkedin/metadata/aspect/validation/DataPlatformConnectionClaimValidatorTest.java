package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.FabricType;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipantArray;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationSubType;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.utils.AuditStampUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import javax.annotation.Nullable;
import org.testng.annotations.Test;

public class DataPlatformConnectionClaimValidatorTest {
  private static final OperationContext SYSTEM =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final AspectPluginConfig CONFIG =
      AspectPluginConfig.builder()
          .className(DataPlatformConnectionClaimValidator.class.getName())
          .enabled(true)
          .supportedOperations(List.of("UPSERT", "PATCH"))
          .supportedEntityAspectNames(
              List.of(
                  AspectPluginConfig.EntityAspectName.builder()
                      .entityName(DATA_PLATFORM_CONNECTION_ENTITY_NAME)
                      .aspectName(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME)
                      .build()))
          .build();

  private static final String NAMESPACE = "snowflake://acme-prod";
  private static final Urn URN =
      UrnUtils.getUrn(
          "urn:li:dataPlatformConnection:" + ConnectionKeys.connectionId("snowflake", NAMESPACE));
  private static final Urn PROD_A =
      UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_a)");

  @Test
  public void testANonSystemWriteIsRefused() {
    List<AspectValidationException> errors =
        validate(OperationFingerprint.EMPTY, URN, claim(PROD_A));

    assertEquals(errors.size(), 1);
    assertEquals(errors.get(0).getSubType(), ValidationSubType.AUTHORIZATION);
  }

  @Test
  public void testASystemWriteWithTheRightIdPasses() {
    assertTrue(validate(SYSTEM, URN, claim(PROD_A)).isEmpty());
  }

  @Test
  public void testASystemWriteUnderTheWrongIdIsRefused() {
    Urn wrongUrn = UrnUtils.getUrn("urn:li:dataPlatformConnection:not-the-hash");

    assertEquals(validate(SYSTEM, wrongUrn, claim(PROD_A)).size(), 1);
  }

  @Test
  public void testTheInstanceMustBeAnInstanceOfTheClaimsPlatform() {
    Urn postgresInstance =
        UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:postgres,core)");

    assertEquals(validate(SYSTEM, URN, claim(postgresInstance)).size(), 1);
  }

  @Test
  public void testAParticipantInstanceOnAnotherPlatformIsRefused() {
    DataPlatformConnectionInfo proposed =
        claim(PROD_A)
            .setParticipants(
                new DataPlatformConnectionParticipantArray(
                    List.of(
                        new DataPlatformConnectionParticipant()
                            .setPipeline("other")
                            .setReportedBy(UrnUtils.getUrn("urn:li:corpuser:ingestion"))
                            .setLastReportedAt(0L)
                            .setInstance(
                                UrnUtils.getUrn(
                                    "urn:li:dataPlatformInstance:(urn:li:dataPlatform:postgres,pg)")))));

    assertEquals(validate(SYSTEM, URN, proposed).size(), 1);
  }

  @Test
  public void testANonSystemProposalIsRefusedBeforeItIsQueued() {
    // An async write is validated as proposed with the caller's identity, then committed by the
    // consumer as the system; the pre-commit check alone would let it through.
    List<AspectValidationException> errors =
        proposed(OperationFingerprint.EMPTY, ChangeType.UPSERT, claim(PROD_A));

    assertEquals(errors.size(), 1);
    assertEquals(errors.get(0).getSubType(), ValidationSubType.AUTHORIZATION);
  }

  @Test
  public void testANonSystemPatchIsRefused() {
    List<AspectValidationException> errors =
        proposed(OperationFingerprint.EMPTY, ChangeType.PATCH, null);

    assertEquals(errors.size(), 1);
    assertEquals(errors.get(0).getSubType(), ValidationSubType.AUTHORIZATION);
  }

  @Test
  public void testASystemProposalPasses() {
    assertTrue(proposed(SYSTEM, ChangeType.UPSERT, claim(PROD_A)).isEmpty());
  }

  private static List<AspectValidationException> proposed(
      OperationFingerprint writer,
      ChangeType changeType,
      @Nullable DataPlatformConnectionInfo aspect) {
    BatchItem item = mock(BatchItem.class);
    when(item.getUrn()).thenReturn(URN);
    when(item.getAspectName()).thenReturn(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME);
    when(item.getChangeType()).thenReturn(changeType);
    when(item.getRecordTemplate()).thenReturn(aspect);
    DataPlatformConnectionClaimValidator validator = new DataPlatformConnectionClaimValidator();
    validator.setConfig(CONFIG);
    return validator
        .validateProposed(writer, List.of(item), mock(RetrieverContext.class), null)
        .toList();
  }

  private static DataPlatformConnectionInfo claim(Urn instance) {
    return new DataPlatformConnectionInfo()
        .setPlatform(UrnUtils.getUrn("urn:li:dataPlatform:snowflake"))
        .setConnectionNamespace(NAMESPACE)
        .setNormalizerVersion(1)
        .setInstance(instance)
        .setEnv(FabricType.PROD)
        .setOrigin(DataPlatformConnectionClaimOrigin.CONNECTOR)
        .setState(DataPlatformConnectionClaimState.ACTIVE);
  }

  private static List<AspectValidationException> validate(
      OperationFingerprint writer, Urn urn, DataPlatformConnectionInfo proposed) {
    ChangeMCP item =
        ChangeItemImpl.builder()
            .changeType(ChangeType.UPSERT)
            .urn(urn)
            .aspectName(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME)
            .recordTemplate(proposed)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(SYSTEM.getAspectRetriever());
    DataPlatformConnectionClaimValidator validator = new DataPlatformConnectionClaimValidator();
    validator.setConfig(CONFIG);
    return validator
        .validatePreCommitAspects(writer, List.of(item), mock(RetrieverContext.class))
        .toList();
  }
}
