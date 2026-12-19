package com.linkedin.metadata.connectionregistry;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipantArray;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/** Builders for connection claims in the planner tests. */
final class ClaimFixtures {

  static final Urn PLATFORM = UrnUtils.getUrn("urn:li:dataPlatform:postgres");
  static final String NAMESPACE = "postgres://pg.internal:5432";

  private ClaimFixtures() {}

  @Nullable
  static Urn instance(@Nullable String name) {
    return name == null
        ? null
        : UrnUtils.getUrn(
            "urn:li:dataPlatformInstance:(urn:li:dataPlatform:postgres," + name + ")");
  }

  static ClaimIntent intent(
      @Nullable String instance, @Nullable String env, String... fingerprints) {
    return new ClaimIntent(PLATFORM, NAMESPACE, instance(instance), env, List.of(fingerprints));
  }

  static DataPlatformConnectionParticipant participant(
      String pipeline, @Nullable String instance, @Nullable String env, String... fingerprints) {
    DataPlatformConnectionParticipant participant =
        new DataPlatformConnectionParticipant()
            .setPipeline(pipeline)
            .setFingerprints(new StringArray(List.of(fingerprints)));
    if (instance != null) {
      participant.setInstance(instance(instance));
    }
    if (env != null) {
      participant.setEnv(env);
    }
    return participant;
  }

  static DataPlatformConnectionInfo claim(
      @Nullable String instance,
      DataPlatformConnectionClaimOrigin origin,
      DataPlatformConnectionParticipant... participants) {
    DataPlatformConnectionInfo info =
        new DataPlatformConnectionInfo()
            .setPlatform(PLATFORM)
            .setConnectionNamespace(NAMESPACE)
            .setOrigin(origin)
            .setState(DataPlatformConnectionClaimState.ACTIVE)
            .setParticipants(new DataPlatformConnectionParticipantArray(List.of(participants)));
    if (instance != null) {
      info.setInstance(instance(instance));
    }
    return info;
  }

  static DataPlatformConnectionInfo withEnv(DataPlatformConnectionInfo info, @Nullable String env) {
    ClaimPlanner.setEnv(info, env);
    return info;
  }

  @Nonnull
  static JsonNode vectors(@Nonnull String block) throws IOException {
    return new ObjectMapper()
        .readTree(
            Path.of(
                    "../metadata-ingestion/tests/unit/connection_registry/namespace_test_vectors.json")
                .toFile())
        .get(block);
  }

  /** A claim from an establishedRule vector. */
  static DataPlatformConnectionInfo vectorClaim(JsonNode node) {
    List<DataPlatformConnectionParticipant> participants = new ArrayList<>();
    for (JsonNode p : node.get("participants")) {
      List<String> fingerprints = new ArrayList<>();
      p.get("fingerprints").forEach(f -> fingerprints.add(f.asText()));
      participants.add(
          participant(
              p.get("pipeline").asText(),
              p.get("instance").isNull() ? null : p.get("instance").asText(),
              null,
              fingerprints.toArray(String[]::new)));
    }
    DataPlatformConnectionInfo info =
        claim(
            node.get("instance").isNull() ? null : node.get("instance").asText(),
            DataPlatformConnectionClaimOrigin.CONNECTOR,
            participants.toArray(DataPlatformConnectionParticipant[]::new));
    info.setEstablished(node.has("established") && node.get("established").asBoolean());
    if (node.has("state")) {
      info.setState(DataPlatformConnectionClaimState.valueOf(node.get("state").asText()));
    }
    return info;
  }
}
