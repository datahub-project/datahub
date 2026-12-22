package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.linkedin.common.FabricType;
import com.linkedin.common.FabricTypeNames;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipantArray;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;
import org.testng.annotations.Test;

public class ConnectionClaimTest {

  private static final String ASPECT = DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;

  private static final Urn LIVE =
      UrnUtils.getUrn(
          "urn:li:dataPlatformConnection:"
              + "5cfd5de7c77611133564e1fdab6f726110ea2ea49a1ef201fd9c5f1e039aeaf6");
  private static final Urn REMOVED =
      UrnUtils.getUrn("urn:li:dataPlatformConnection:" + "0".repeat(64));

  private static final Urn OTHER =
      UrnUtils.getUrn("urn:li:dataPlatformConnection:" + "1".repeat(64));

  private static DataPlatformConnectionInfo info() {
    return info("snowflake://myorg-acct1");
  }

  private static DataPlatformConnectionInfo info(String namespace) {
    return new DataPlatformConnectionInfo()
        .setPlatform(UrnUtils.getUrn("urn:li:dataPlatform:snowflake"))
        .setConnectionNamespace(namespace)
        .setNormalizerVersion(1)
        .setOrigin(DataPlatformConnectionClaimOrigin.CONNECTOR);
  }

  @Test
  public void testClaimCarriesInstanceIdEnvAndPipelines() {
    Urn prodA =
        UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_a)");
    DataPlatformConnectionInfo info =
        info()
            .setInstance(prodA)
            .setEnv(FabricType.PROD)
            .setParticipants(participants(participant("snowflake-prod", prodA)))
            .setNormalizerVersion(1);

    ConnectionClaim claim = ConnectionClaim.of(LIVE, info);

    assertEquals(claim.getPlatform(), "snowflake");
    assertEquals(claim.getKey(), LIVE.getId());
    assertEquals(claim.getInstance(), "prod_a");
    assertEquals(claim.getEnv(), "PROD");
    assertEquals(
        claim.getParticipants(),
        List.of(
            new ConnectionClaim.Participant(
                "snowflake-prod",
                "prod_a",
                null,
                List.of(),
                ClaimFixtures.ACTOR.toString(),
                ClaimFixtures.DAY,
                true)));
    assertEquals(claim.getNormalizerVersion(), 1);
    assertEquals(claim.getDispute(), null);
    assertEquals(claim.getNamespace(), "snowflake://myorg-acct1");
    assertEquals(claim.getOrigin(), "CONNECTOR");
    assertFalse(claim.isRemoved());
  }

  @Test
  public void testClaimThatPipelinesDisagreeOnIsConflicted() {
    Urn prodA =
        UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_a)");
    Urn prodB =
        UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_b)");
    DataPlatformConnectionInfo otherInstance =
        info()
            .setInstance(prodA)
            .setParticipants(
                participants(participant("sf-prod", prodA), participant("other", prodB)));
    DataPlatformConnectionInfo noInstance =
        info().setInstance(prodA).setParticipants(participants(participant("adhoc", null)));

    ConnectionClaim claim = ConnectionClaim.of(LIVE, otherInstance);

    assertTrue(claim.getResolution() == ClaimResolution.CONFLICTED);
    assertEquals(
        claim.getParticipants().stream().map(p -> p.isHolds()).toList(), List.of(true, false));
    assertTrue(claim.isListing("other"));
    assertTrue(claim.isListing("sf-prod"));
    assertTrue(ConnectionClaim.of(LIVE, noInstance).getResolution() == ClaimResolution.CONFLICTED);
    // A manual claim pins the server whatever the recipes say.
    assertTrue(
        ConnectionClaim.of(
                LIVE,
                info()
                    .setInstance(prodA)
                    .setParticipants(participants(participant("other", prodB)))
                    .setOrigin(DataPlatformConnectionClaimOrigin.MANUAL))
            .resolves());
    assertFalse(
        ConnectionClaim.of(LIVE, info().setInstance(prodA)).getResolution()
            == ClaimResolution.CONFLICTED);
  }

  @Test
  public void testEstablishedClaimKeepsResolvingWhileActive() {
    Urn prodA =
        UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_a)");
    DataPlatformConnectionInfo established =
        info()
            .setInstance(prodA)
            .setParticipants(
                participants(participant("sf-prod", prodA), participant("adhoc", null)))
            .setEstablished(true);

    ConnectionClaim claim = ConnectionClaim.of(LIVE, established);

    // A newcomer that disagrees does not take away the instance consumers use.
    assertFalse(claim.getResolution() == ClaimResolution.CONFLICTED);
    assertTrue(claim.getDispute().contains("adhoc uses no instance"), claim.getDispute());
    // Once no pipeline holds it, the recipe still using no instance wins.
    DataPlatformConnectionInfo retired =
        info()
            .setInstance(prodA)
            .setParticipants(participants(participant("adhoc", null)))
            .setEstablished(true)
            .setState(DataPlatformConnectionClaimState.RETIRED);
    assertTrue(ConnectionClaim.of(LIVE, retired).getResolution() == ClaimResolution.CONFLICTED);
  }

  @Test
  public void testEachParticipantSaysWhichServerItRead() {
    DataPlatformConnectionInfo info =
        ClaimFixtures.claim(
            "acct1",
            DataPlatformConnectionClaimOrigin.CONNECTOR,
            ClaimFixtures.participant("one", "acct1", "PROD", "aws:account:1"),
            ClaimFixtures.participant("two", "acct2", "DEV", "aws:account:2"));

    ConnectionClaim claim = ConnectionClaim.of(LIVE, info);

    // Two servers behind one address turn a claim off, so an operator must see the other one.
    ConnectionClaim.Participant two = claim.getParticipants().get(1);
    assertEquals(two.getPipeline(), "two");
    assertEquals(two.getInstance(), "acct2");
    assertEquals(two.getEnv(), "DEV");
    assertEquals(two.getFingerprints(), List.of("aws:account:2"));
    assertFalse(two.isHolds());
  }

  @Test
  public void testCustomEnvKeepsItsName() {
    DataPlatformConnectionInfo info = info();
    FabricTypeNames.set(info, "env", "QA_EU");

    assertEquals(ConnectionClaim.of(LIVE, info).getEnv(), "QA_EU");
  }

  @Test
  public void testClaimWithoutInstanceHasNullInstance() {
    ConnectionClaim claim = ConnectionClaim.of(LIVE, info());

    assertNull(claim.getInstance());
    assertNull(claim.getEnv());
  }

  @Test
  public void testConflictRuleMatchesTheSharedVectors() throws Exception {
    JsonNode cases = ClaimFixtures.vectors("conflictRule");
    assertTrue(cases.size() > 0);
    for (JsonNode c : cases) {
      String name = c.get("name").asText();
      List<DataPlatformConnectionParticipant> others = new ArrayList<>();
      int i = 0;
      for (JsonNode other : c.get("others")) {
        DataPlatformConnectionParticipant p =
            participant("other_" + i, other.isNull() ? null : instanceUrn(other.asText()));
        others.add(reading(p, c.path("otherServers").path(i++)));
      }
      if (c.hasNonNull("holderServer")) {
        others.add(
            reading(
                participant("holder", instanceUrn(c.get("instance").asText())),
                c.get("holderServer")));
      }
      DataPlatformConnectionInfo info =
          info(c.path("sharedAddress").asBoolean()
                  ? ClaimFixtures.SHARED_NAMESPACE
                  : ClaimFixtures.NAMESPACE)
              .setOrigin(DataPlatformConnectionClaimOrigin.valueOf(c.get("origin").asText()))
              .setState(DataPlatformConnectionClaimState.valueOf(c.get("state").asText()))
              .setEstablished(c.get("established").asBoolean())
              .setParticipants(new DataPlatformConnectionParticipantArray(others));
      if (c.get("instance").isNull()) {
        info.removeInstance();
      } else {
        info.setInstance(instanceUrn(c.get("instance").asText()));
      }

      assertEquals(ClaimParticipants.isDisputed(info), c.get("disputed").asBoolean(), name);
      assertEquals(ClaimParticipants.isConflicted(info), c.get("conflicted").asBoolean(), name);
      assertEquals(ClaimResolution.of(info).name(), c.get("resolution").asText(), name);
    }
  }

  private static DataPlatformConnectionParticipant reading(
      DataPlatformConnectionParticipant participant, JsonNode server) {
    return server.isTextual()
        ? participant.setFingerprints(
            new com.linkedin.data.template.StringArray(List.of(server.asText())))
        : participant;
  }

  private static DataPlatformConnectionParticipant participant(
      String pipeline, @Nullable Urn instance) {
    DataPlatformConnectionParticipant participant =
        new DataPlatformConnectionParticipant()
            .setPipeline(pipeline)
            .setReportedBy(ClaimFixtures.ACTOR)
            .setLastReportedAt(ClaimFixtures.DAY);
    return instance == null ? participant : participant.setInstance(instance);
  }

  private static DataPlatformConnectionParticipantArray participants(
      DataPlatformConnectionParticipant... participants) {
    return new DataPlatformConnectionParticipantArray(List.of(participants));
  }

  private static Urn instanceUrn(String instance) {
    return UrnUtils.getUrn(
        "urn:li:dataPlatformInstance:(urn:li:dataPlatform:postgres," + instance + ")");
  }
}
