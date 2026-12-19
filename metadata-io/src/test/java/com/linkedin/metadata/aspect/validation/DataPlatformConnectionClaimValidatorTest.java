package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.FabricType;
import com.linkedin.common.FabricTypeNames;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.data.template.StringMap;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipantArray;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.connectionregistry.ClaimParticipants;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.testng.annotations.Test;

public class DataPlatformConnectionClaimValidatorTest {
  private static final OperationContext TEST_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final AspectPluginConfig CONFIG =
      AspectPluginConfig.builder()
          .className(DataPlatformConnectionClaimValidator.class.getName())
          .enabled(true)
          .supportedOperations(List.of("UPSERT"))
          .supportedEntityAspectNames(
              List.of(
                  AspectPluginConfig.EntityAspectName.builder()
                      .entityName(DATA_PLATFORM_CONNECTION_ENTITY_NAME)
                      .aspectName(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME)
                      .build()))
          .build();

  private static final String NAMESPACE = "snowflake://acme-prod";
  private static final Urn PROD_A =
      UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_a)");
  private static final Urn PROD_B =
      UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_b)");

  @Test
  public void testFirstClaimAllowed() {
    assertTrue(
        validate(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), null).isEmpty());
  }

  @Test
  public void testUnchangedInstanceAllowed() {
    DataPlatformConnectionInfo previous =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR);
    DataPlatformConnectionInfo proposed =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR);
    holding(proposed, "pipeline-1", "pipeline-2");
    assertTrue(validate(proposed, previous).isEmpty());
  }

  @Test
  public void testConfirmingAManualClaimCannotLowerItsPrecedence() {
    DataPlatformConnectionInfo previous =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.MANUAL), "sf-prod");
    DataPlatformConnectionInfo proposed =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod");

    assertEquals(validate(proposed, previous).size(), 1);
    // Dropping a pipeline from a manual claim keeps the origin, so it is allowed.
    assertTrue(
        validate(holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.MANUAL)), previous)
            .isEmpty());
  }

  @Test
  public void testEnvChangeFollowsTheReplaceRule() {
    DataPlatformConnectionInfo previous =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod", "sf-dev");
    DataPlatformConnectionInfo otherEnv =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-dev")
            .setEnv(FabricType.DEV);
    assertEquals(validate(otherEnv, previous).size(), 1);
    // Recipes that disagree on env clear it; any claimant may.
    DataPlatformConnectionInfo cleared =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod", "sf-dev");
    cleared.removeEnv();
    assertTrue(validate(cleared, previous).isEmpty());

    DataPlatformConnectionInfo onlyClaimant =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod");
    assertTrue(
        validate(
                holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod")
                    .setEnv(FabricType.DEV),
                onlyClaimant)
            .isEmpty());
  }

  @Test
  public void testCustomEnvsAreComparedByTheirStoredName() {
    // The typed getter reads every custom env as $UNKNOWN, so two different ones must not pass
    // as the same env.
    DataPlatformConnectionInfo previous =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-eu", "sf-us");
    FabricTypeNames.set(previous, "env", "QA_EU");
    DataPlatformConnectionInfo otherCustomEnv =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-us");
    FabricTypeNames.set(otherCustomEnv, "env", "QA_US");
    assertEquals(validate(otherCustomEnv, previous).size(), 1);

    DataPlatformConnectionInfo sameCustomEnv =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-us");
    FabricTypeNames.set(sameCustomEnv, "env", "QA_EU");
    assertTrue(validate(sameCustomEnv, previous).isEmpty());
  }

  @Test
  public void testEqualPrecedenceForOtherInstanceRejected() {
    assertEquals(
        validate(
                claim(PROD_B, DataPlatformConnectionClaimOrigin.CONNECTOR),
                claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR))
            .size(),
        1);
    // A claim with no instance is a claim too: it cannot be silently replaced.
    assertEquals(
        validate(
                claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR),
                claim(null, DataPlatformConnectionClaimOrigin.CONNECTOR))
            .size(),
        1);
  }

  @Test
  public void testListingADisagreeingPipelineKeepsTheInstanceAndIsAllowed() {
    DataPlatformConnectionInfo previous =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod", "other");
    DataPlatformConnectionInfo proposed =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod")
            .setParticipants(
                participants(
                    participant("sf-prod", PROD_A),
                    participant("other", PROD_B),
                    participant("no-instance", null)));

    assertTrue(validate(proposed, previous).isEmpty());
  }

  @Test
  public void testParticipantInstanceOnAnotherPlatformRejected() {
    DataPlatformConnectionInfo proposed =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR)
            .setParticipants(
                participants(
                    participant(
                        "other",
                        UrnUtils.getUrn(
                            "urn:li:dataPlatformInstance:(urn:li:dataPlatform:postgres,pg)"))));

    assertEquals(validate(proposed, null).size(), 1);
  }

  @Test
  public void testOnlyClaimantMovesItsOwnClaim() {
    DataPlatformConnectionInfo previous =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod");
    DataPlatformConnectionInfo proposed =
        holding(claim(PROD_B, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod");

    assertTrue(validate(proposed, previous).isEmpty());
  }

  @Test
  public void testClaimSharedWithAnotherPipelineCannotBeMoved() {
    DataPlatformConnectionInfo previous =
        holding(
            claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod", "sf-prod-usage");
    DataPlatformConnectionInfo proposed =
        holding(claim(PROD_B, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod");

    assertEquals(validate(proposed, previous).size(), 1);
  }

  @Test
  public void testListingAnotherClaimantDoesNotMakeAWriterTheOnlyClaimant() {
    DataPlatformConnectionInfo previous =
        holding(
            claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod", "sf-prod-usage");
    DataPlatformConnectionInfo proposed =
        holding(
            claim(PROD_B, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod", "sf-prod-usage");

    assertEquals(validate(proposed, previous).size(), 1);
  }

  @Test
  public void testAManualClaimIsHandedBackOnlyUnchanged() throws Exception {
    DataPlatformConnectionInfo previous =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.MANUAL), "sf-prod");
    DataPlatformConnectionInfo handedBack =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod");
    // What was stated by hand goes: its env becomes the one the holders agree on (none is
    // reported here), and it states no fingerprints.
    handedBack.removeEnv();
    handedBack.setFingerprints(new StringArray());

    assertTrue(validateHandBack(handedBack.copy(), previous).isEmpty());
    assertEquals(validateHandBack(handedBack.copy().setEnv(FabricType.PROD), previous).size(), 1);
    // Unmarked, it is a connector lowering a manual claim's precedence.
    assertEquals(validate(handedBack.copy(), previous).size(), 1);
    assertEquals(validateHandBack(holding(handedBack.copy(), "other"), previous).size(), 1);
  }

  @Test
  public void testADisputedClaimIsEstablishedOnlyIfItResolvedBefore() throws Exception {
    DataPlatformConnectionInfo disputed =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod")
            .setParticipants(
                participants(participant("sf-prod", PROD_A), participant("other", PROD_B)))
            .setEstablished(true);

    assertEquals(validate(disputed.copy(), null).size(), 1);
    assertTrue(
        validate(
                disputed.copy(),
                holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod")
                    .setEstablished(true))
            .isEmpty());
    assertTrue(validate(disputed.copy().setEstablished(false), null).isEmpty());
  }

  @Test
  public void testEstablishedRuleMatchesTheSharedVectors() throws Exception {
    JsonNode cases =
        new ObjectMapper()
            .readTree(
                Path.of(
                        "../metadata-ingestion/tests/unit/connection_registry/namespace_test_vectors.json")
                    .toFile())
            .get("establishedRule");
    for (JsonNode vector : cases) {
      JsonNode previous = vector.get("previous");
      assertEquals(
          DataPlatformConnectionClaimValidator.mayBeEstablished(
              previous.isNull() ? null : vectorClaim(previous),
              vectorClaim(vector.get("proposed"))),
          vector.get("established").asBoolean(),
          vector.get("name").asText());
    }
  }

  private static DataPlatformConnectionInfo vectorClaim(JsonNode node) {
    DataPlatformConnectionParticipantArray participants =
        new DataPlatformConnectionParticipantArray();
    for (JsonNode p : node.get("participants")) {
      participants.add(
          participant(p.get("pipeline").asText(), vectorInstance(p.get("instance")))
              .setFingerprints(new StringArray(strings(p.get("fingerprints")))));
    }
    return claim(vectorInstance(node.get("instance")), DataPlatformConnectionClaimOrigin.CONNECTOR)
        .setParticipants(participants)
        .setEstablished(node.has("established") && node.get("established").asBoolean())
        .setState(
            DataPlatformConnectionClaimState.valueOf(
                node.has("state") ? node.get("state").asText() : "ACTIVE"));
  }

  /** Sets the pipelines holding the claim, on its instance, keeping those that disagree. */
  private static DataPlatformConnectionInfo holding(
      DataPlatformConnectionInfo info, String... pipelines) {
    DataPlatformConnectionParticipantArray participants =
        new DataPlatformConnectionParticipantArray();
    for (String pipeline : pipelines) {
      participants.add(participant(pipeline, info.hasInstance() ? info.getInstance() : null));
    }
    participants.addAll(ClaimParticipants.disagreeing(info));
    return info.setParticipants(participants);
  }

  private static DataPlatformConnectionParticipant participant(
      String pipeline, @Nullable Urn instance) {
    DataPlatformConnectionParticipant participant =
        new DataPlatformConnectionParticipant().setPipeline(pipeline);
    return instance == null ? participant : participant.setInstance(instance);
  }

  private static DataPlatformConnectionParticipantArray participants(
      DataPlatformConnectionParticipant... participants) {
    return new DataPlatformConnectionParticipantArray(List.of(participants));
  }

  @Nullable
  private static Urn vectorInstance(JsonNode instance) {
    return instance == null || instance.isNull()
        ? null
        : UrnUtils.getUrn(
            "urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,"
                + instance.asText()
                + ")");
  }

  private static List<String> strings(JsonNode array) {
    List<String> values = new java.util.ArrayList<>();
    array.forEach(v -> values.add(v.asText()));
    return values;
  }

  @Test
  public void testConnectorCannotMoveAManualClaimItIsListedOn() {
    DataPlatformConnectionInfo previous =
        holding(claim(PROD_A, DataPlatformConnectionClaimOrigin.MANUAL), "sf-prod");
    DataPlatformConnectionInfo proposed =
        holding(claim(PROD_B, DataPlatformConnectionClaimOrigin.CONNECTOR), "sf-prod");

    assertEquals(validate(proposed, previous).size(), 1);
  }

  @Test
  public void testPrecedenceMatchesTheSharedVectors() throws Exception {
    JsonNode expected =
        new ObjectMapper()
            .readTree(
                Path.of(
                        "../metadata-ingestion/tests/unit/connection_registry/namespace_test_vectors.json")
                    .toFile())
            .get("claimPrecedence");

    for (DataPlatformConnectionClaimOrigin origin : DataPlatformConnectionClaimOrigin.values()) {
      if (origin == DataPlatformConnectionClaimOrigin.$UNKNOWN) {
        continue;
      }
      assertTrue(expected.has(origin.name()), origin + " has no precedence in the vectors");
      assertEquals(
          DataPlatformConnectionClaimValidator.precedence(origin),
          expected.get(origin.name()).asInt());
    }
  }

  @Test
  public void testHigherPrecedenceReplaces() {
    assertTrue(
        validate(
                claim(PROD_B, DataPlatformConnectionClaimOrigin.MANUAL),
                claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR))
            .isEmpty());
  }

  @Test
  public void testLowerPrecedenceRejected() {
    assertEquals(
        validate(
                claim(PROD_B, DataPlatformConnectionClaimOrigin.CONNECTOR),
                claim(PROD_A, DataPlatformConnectionClaimOrigin.MANUAL))
            .size(),
        1);
  }

  @Test
  public void testActiveClaimTakesOverRetiredAlias() {
    DataPlatformConnectionInfo retired = claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR);
    retired.setState(DataPlatformConnectionClaimState.RETIRED);
    assertTrue(
        validate(claim(PROD_B, DataPlatformConnectionClaimOrigin.CONNECTOR), retired).isEmpty());
  }

  @Test
  public void testLowerPrecedenceCannotTakeOverRetiredClaim() {
    DataPlatformConnectionInfo retired = claim(PROD_A, DataPlatformConnectionClaimOrigin.MANUAL);
    retired.setState(DataPlatformConnectionClaimState.RETIRED);
    assertEquals(
        validate(claim(PROD_B, DataPlatformConnectionClaimOrigin.CONNECTOR), retired).size(), 1);
  }

  @Test
  public void testIdMustMatchClaimedKey() {
    DataPlatformConnectionInfo proposed =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR);
    Urn wrongUrn = UrnUtils.getUrn("urn:li:dataPlatformConnection:not-the-hash");
    assertEquals(validate(wrongUrn, proposed, null).size(), 1);
  }

  @Test
  public void testInstanceMustBeAnInstanceOfTheClaimsPlatform() {
    Urn postgresInstance =
        UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:postgres,core)");

    assertEquals(
        validate(claim(postgresInstance, DataPlatformConnectionClaimOrigin.MANUAL), null).size(),
        1);
  }

  private static DataPlatformConnectionInfo claim(
      @Nullable Urn instance, DataPlatformConnectionClaimOrigin origin) {
    DataPlatformConnectionInfo info =
        new DataPlatformConnectionInfo()
            .setPlatform(UrnUtils.getUrn("urn:li:dataPlatform:snowflake"))
            .setConnectionNamespace(NAMESPACE)
            .setEnv(FabricType.PROD)
            .setOrigin(origin)
            .setState(DataPlatformConnectionClaimState.ACTIVE);
    if (instance != null) {
      info.setInstance(instance);
    }
    return info;
  }

  private static List<AspectValidationException> validate(
      DataPlatformConnectionInfo proposed, @Nullable DataPlatformConnectionInfo previous) {
    Urn urn =
        UrnUtils.getUrn(
            "urn:li:dataPlatformConnection:" + ConnectionKeys.connectionId("snowflake", NAMESPACE));
    return validate(urn, proposed, previous);
  }

  private static List<AspectValidationException> validate(
      Urn urn, DataPlatformConnectionInfo proposed, @Nullable DataPlatformConnectionInfo previous) {
    return validate(urn, proposed, previous, null);
  }

  private static List<AspectValidationException> validateHandBack(
      DataPlatformConnectionInfo proposed, DataPlatformConnectionInfo previous) {
    SystemMetadata marked =
        new SystemMetadata()
            .setProperties(
                new StringMap(
                    Map.of(DataPlatformConnectionClaimValidator.HAND_BACK_PROPERTY, "true")));
    return validate(
        UrnUtils.getUrn(
            "urn:li:dataPlatformConnection:" + ConnectionKeys.connectionId("snowflake", NAMESPACE)),
        proposed,
        previous,
        marked);
  }

  private static List<AspectValidationException> validate(
      Urn urn,
      DataPlatformConnectionInfo proposed,
      @Nullable DataPlatformConnectionInfo previous,
      @Nullable SystemMetadata systemMetadata) {
    ChangeItemImpl.ChangeItemImplBuilder builder =
        ChangeItemImpl.builder()
            .changeType(ChangeType.UPSERT)
            .urn(urn)
            .aspectName(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME)
            .recordTemplate(proposed)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp());
    if (systemMetadata != null) {
      builder.systemMetadata(systemMetadata);
    }
    if (previous != null) {
      SystemAspect prev = mock(SystemAspect.class);
      when(prev.getRecordTemplate()).thenReturn(previous);
      builder.previousSystemAspect(prev);
    }
    ChangeMCP item = builder.build(TEST_CONTEXT.getAspectRetriever());
    DataPlatformConnectionClaimValidator validator = new DataPlatformConnectionClaimValidator();
    validator.setConfig(CONFIG);
    return validator
        .validatePreCommitAspects(
            OperationFingerprint.EMPTY, List.of(item), mock(RetrieverContext.class))
        .toList();
  }
}
