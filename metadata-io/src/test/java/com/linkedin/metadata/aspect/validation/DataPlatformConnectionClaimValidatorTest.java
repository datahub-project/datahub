package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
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
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.connectionregistry.ConnectionKeys;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.utils.AuditStampUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.nio.file.Path;
import java.util.List;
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
    proposed.setClaimedBy(new StringArray(List.of("pipeline-1", "pipeline-2")));
    assertTrue(validate(proposed, previous).isEmpty());
  }

  @Test
  public void testConfirmingAManualClaimCannotLowerItsPrecedence() {
    DataPlatformConnectionInfo previous =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.MANUAL)
            .setClaimedBy(new StringArray("sf-prod"));
    DataPlatformConnectionInfo proposed =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR)
            .setClaimedBy(new StringArray("sf-prod"));

    assertEquals(validate(proposed, previous).size(), 1);
    // Dropping a pipeline from a manual claim keeps the origin, so it is allowed.
    assertTrue(
        validate(
                claim(PROD_A, DataPlatformConnectionClaimOrigin.MANUAL)
                    .setClaimedBy(new StringArray()),
                previous)
            .isEmpty());
  }

  @Test
  public void testEnvChangeFollowsTheReplaceRule() {
    DataPlatformConnectionInfo previous =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR)
            .setClaimedBy(new StringArray("sf-prod", "sf-dev"));
    DataPlatformConnectionInfo otherEnv =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR)
            .setClaimedBy(new StringArray("sf-dev"))
            .setEnv(FabricType.DEV);
    assertEquals(validate(otherEnv, previous).size(), 1);
    // Recipes that disagree on env clear it; any claimant may.
    DataPlatformConnectionInfo cleared =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR)
            .setClaimedBy(new StringArray("sf-prod", "sf-dev"));
    cleared.removeEnv();
    assertTrue(validate(cleared, previous).isEmpty());

    DataPlatformConnectionInfo onlyClaimant =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR)
            .setClaimedBy(new StringArray("sf-prod"));
    assertTrue(
        validate(
                claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR)
                    .setClaimedBy(new StringArray("sf-prod"))
                    .setEnv(FabricType.DEV),
                onlyClaimant)
            .isEmpty());
  }

  @Test
  public void testCustomEnvsAreComparedByTheirStoredName() {
    // The typed getter reads every custom env as $UNKNOWN, so two different ones must not pass
    // as the same env.
    DataPlatformConnectionInfo previous =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR)
            .setClaimedBy(new StringArray("sf-eu", "sf-us"));
    FabricTypeNames.set(previous, "env", "QA_EU");
    DataPlatformConnectionInfo otherCustomEnv =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR)
            .setClaimedBy(new StringArray("sf-us"));
    FabricTypeNames.set(otherCustomEnv, "env", "QA_US");
    assertEquals(validate(otherCustomEnv, previous).size(), 1);

    DataPlatformConnectionInfo sameCustomEnv =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR)
            .setClaimedBy(new StringArray("sf-us"));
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
  public void testOnlyClaimantMovesItsOwnClaim() {
    DataPlatformConnectionInfo previous =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR)
            .setClaimedBy(new StringArray("sf-prod"));
    DataPlatformConnectionInfo proposed =
        claim(PROD_B, DataPlatformConnectionClaimOrigin.CONNECTOR)
            .setClaimedBy(new StringArray("sf-prod"));

    assertTrue(validate(proposed, previous).isEmpty());
  }

  @Test
  public void testClaimSharedWithAnotherPipelineCannotBeMoved() {
    DataPlatformConnectionInfo previous =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR)
            .setClaimedBy(new StringArray("sf-prod", "sf-prod-usage"));
    DataPlatformConnectionInfo proposed =
        claim(PROD_B, DataPlatformConnectionClaimOrigin.CONNECTOR)
            .setClaimedBy(new StringArray("sf-prod"));

    assertEquals(validate(proposed, previous).size(), 1);
  }

  @Test
  public void testConnectorCannotMoveAManualClaimItIsListedOn() {
    DataPlatformConnectionInfo previous =
        claim(PROD_A, DataPlatformConnectionClaimOrigin.MANUAL)
            .setClaimedBy(new StringArray("sf-prod"));
    DataPlatformConnectionInfo proposed =
        claim(PROD_B, DataPlatformConnectionClaimOrigin.CONNECTOR)
            .setClaimedBy(new StringArray("sf-prod"));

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
                claim(PROD_B, DataPlatformConnectionClaimOrigin.CONNECTOR),
                claim(PROD_A, DataPlatformConnectionClaimOrigin.LEGACY_MAP_IMPORT))
            .isEmpty());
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
                claim(PROD_B, DataPlatformConnectionClaimOrigin.LEGACY_MAP_IMPORT),
                claim(PROD_A, DataPlatformConnectionClaimOrigin.CONNECTOR))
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

  private static final Urn TARGET = connectionUrn(NAMESPACE);
  private static final String ALIAS_NAMESPACE = "snowflake://acme-lb";

  @Test
  public void testAliasOfAClaimedConnectionAllowed() {
    RetrieverContext stored = storedClaims(TARGET, claim(PROD_A, CONNECTOR));
    assertTrue(validate(connectionUrn(ALIAS_NAMESPACE), alias(TARGET), null, stored).isEmpty());
    // Any number of addresses may be aliases of the same connection.
    assertTrue(
        validate(
                connectionUrn("snowflake://acme-ro"),
                alias(TARGET).setConnectionNamespace("snowflake://acme-ro"),
                null,
                stored)
            .isEmpty());
  }

  @Test
  public void testAliasMustNameAStoredNonAliasClaimOfItsPlatform() {
    Urn aliasUrn = connectionUrn(ALIAS_NAMESPACE);
    assertEquals(validate(aliasUrn, alias(TARGET), null, storedClaims(null, null)).size(), 1);

    DataPlatformConnectionInfo otherPlatform =
        claim(PROD_A, CONNECTOR).setPlatform(UrnUtils.getUrn("urn:li:dataPlatform:postgres"));
    assertEquals(
        validate(aliasUrn, alias(TARGET), null, storedClaims(TARGET, otherPlatform)).size(), 1);

    DataPlatformConnectionInfo chained =
        claim(null, MANUAL).setAliasOf(connectionUrn("snowflake://acme-elsewhere"));
    assertEquals(validate(aliasUrn, alias(TARGET), null, storedClaims(TARGET, chained)).size(), 1);
  }

  @Test
  public void testAliasIsAnOperatorPointerWithoutAnInstance() {
    RetrieverContext stored = storedClaims(TARGET, claim(PROD_A, CONNECTOR));
    Urn aliasUrn = connectionUrn(ALIAS_NAMESPACE);
    assertEquals(validate(aliasUrn, alias(TARGET).setOrigin(CONNECTOR), null, stored).size(), 1);
    assertEquals(validate(aliasUrn, alias(TARGET).setInstance(PROD_A), null, stored).size(), 1);
    assertEquals(validate(TARGET, claim(null, MANUAL).setAliasOf(TARGET), null, stored).size(), 1);
  }

  @Test
  public void testConnectorCannotOverwriteAnAlias() {
    RetrieverContext stored = storedClaims(TARGET, claim(PROD_A, CONNECTOR));
    DataPlatformConnectionInfo connectorClaim =
        claim(PROD_A, CONNECTOR).setConnectionNamespace(ALIAS_NAMESPACE);
    assertEquals(
        validate(connectionUrn(ALIAS_NAMESPACE), connectorClaim, alias(TARGET), stored).size(), 1);
    // With no instance the claim would otherwise look unchanged and drop the pointer.
    DataPlatformConnectionInfo noInstance =
        claim(null, CONNECTOR).setConnectionNamespace(ALIAS_NAMESPACE);
    assertEquals(
        validate(connectionUrn(ALIAS_NAMESPACE), noInstance, alias(TARGET), stored).size(), 1);
  }

  private static final DataPlatformConnectionClaimOrigin CONNECTOR =
      DataPlatformConnectionClaimOrigin.CONNECTOR;
  private static final DataPlatformConnectionClaimOrigin MANUAL =
      DataPlatformConnectionClaimOrigin.MANUAL;

  private static Urn connectionUrn(String namespace) {
    return UrnUtils.getUrn(
        "urn:li:dataPlatformConnection:" + ConnectionKeys.connectionId("snowflake", namespace));
  }

  private static DataPlatformConnectionInfo alias(Urn target) {
    return claim(null, MANUAL).setConnectionNamespace(ALIAS_NAMESPACE).setAliasOf(target);
  }

  /** A retriever that holds {@code info} as the stored claim of {@code urn}, or no claim. */
  private static RetrieverContext storedClaims(
      @Nullable Urn urn, @Nullable DataPlatformConnectionInfo info) {
    AspectRetriever retriever = mock(AspectRetriever.class);
    if (urn != null && info != null) {
      when(retriever.getLatestAspectObject(
              any(), eq(urn), eq(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME)))
          .thenReturn(new Aspect(info.data()));
    }
    RetrieverContext context = mock(RetrieverContext.class);
    when(context.getAspectRetriever()).thenReturn(retriever);
    return context;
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
    return validate(urn, proposed, previous, mock(RetrieverContext.class));
  }

  private static List<AspectValidationException> validate(
      Urn urn,
      DataPlatformConnectionInfo proposed,
      @Nullable DataPlatformConnectionInfo previous,
      RetrieverContext retrieverContext) {
    ChangeItemImpl.ChangeItemImplBuilder builder =
        ChangeItemImpl.builder()
            .changeType(ChangeType.UPSERT)
            .urn(urn)
            .aspectName(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME)
            .recordTemplate(proposed)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp());
    if (previous != null) {
      SystemAspect prev = mock(SystemAspect.class);
      when(prev.getRecordTemplate()).thenReturn(previous);
      builder.previousSystemAspect(prev);
    }
    ChangeMCP item = builder.build(TEST_CONTEXT.getAspectRetriever());
    DataPlatformConnectionClaimValidator validator = new DataPlatformConnectionClaimValidator();
    validator.setConfig(CONFIG);
    return validator
        .validatePreCommitAspects(OperationFingerprint.EMPTY, List.of(item), retrieverContext)
        .toList();
  }
}
