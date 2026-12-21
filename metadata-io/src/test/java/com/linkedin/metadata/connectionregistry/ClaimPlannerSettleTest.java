package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.connectionregistry.ClaimFixtures.claim;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.participant;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.vectorClaim;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.vectors;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.withEnv;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
import java.util.List;
import org.testng.annotations.Test;

public class ClaimPlannerSettleTest {

  private static final DataPlatformConnectionClaimOrigin CONNECTOR =
      DataPlatformConnectionClaimOrigin.CONNECTOR;
  private static final DataPlatformConnectionClaimOrigin MANUAL =
      DataPlatformConnectionClaimOrigin.MANUAL;

  @Test
  public void testParticipantsAreSortedOnePerPipelineTheLastWinning() {
    DataPlatformConnectionInfo settled =
        ClaimPlanner.settle(
            null,
            claim(
                "a",
                CONNECTOR,
                participant("second", "a", "PROD"),
                participant("first", "a", "PROD"),
                participant("second", "b", "PROD")));

    assertEquals(
        settled.getParticipants().stream()
            .map(DataPlatformConnectionParticipant::getPipeline)
            .toList(),
        List.of("first", "second"));
    assertEquals(settled.getParticipants().get(1).getInstance(), ClaimFixtures.instance("b"));
  }

  @Test
  public void testAConnectorClaimTakesTheEnvItsHoldersAgreeOnAndStatesNoFingerprints() {
    DataPlatformConnectionInfo agreed =
        ClaimPlanner.settle(
            null,
            withEnv(
                    claim(
                        "a",
                        CONNECTOR,
                        participant("p1", "a", "DEV"),
                        participant("p2", "a", "DEV")),
                    "PROD")
                .setFingerprints(new com.linkedin.data.template.StringArray(List.of("x"))));
    assertEquals(ClaimPlanner.envOf(agreed), "DEV");
    assertTrue(agreed.getFingerprints().isEmpty());

    DataPlatformConnectionInfo split =
        ClaimPlanner.settle(
            null,
            claim("a", CONNECTOR, participant("p1", "a", "DEV"), participant("p2", "a", "PROD")));
    assertNull(ClaimPlanner.envOf(split));
  }

  @Test
  public void testAManualClaimKeepsTheEnvAndFingerprintsStatedWithIt() {
    DataPlatformConnectionInfo settled =
        ClaimPlanner.settle(
            null,
            withEnv(claim("a", MANUAL, participant("p1", "a", "DEV")), "PROD")
                .setFingerprints(new com.linkedin.data.template.StringArray(List.of("server:x"))));

    assertEquals(ClaimPlanner.envOf(settled), "PROD");
    assertEquals(settled.getFingerprints(), List.of("server:x"));
  }

  @Test
  public void testADisputeFromAnotherServerTurnsTheClaimOffWithoutForgettingItResolved() {
    DataPlatformConnectionInfo settled =
        ClaimPlanner.settle(
            claim("a", CONNECTOR, participant("p1", "a", null, "server:x")).setEstablished(true),
            claim(
                "a",
                CONNECTOR,
                participant("p1", "a", null, "server:x"),
                participant("p2", "b", null, "server:y")));

    assertTrue(settled.isEstablished());
    assertTrue(ClaimParticipants.isConflicted(settled));
  }

  @Test
  public void testEstablishedMatchesTheSharedVectors() throws Exception {
    for (JsonNode vector : vectors("establishedRule")) {
      JsonNode previous = vector.get("previous");
      DataPlatformConnectionInfo settled =
          ClaimPlanner.settle(
              previous.isNull() ? null : vectorClaim(previous),
              vectorClaim(vector.get("proposed")));
      assertEquals(
          settled.isEstablished().booleanValue(),
          vector.get("established").asBoolean(),
          vector.get("name").asText());
    }
  }
}
