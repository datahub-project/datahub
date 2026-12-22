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
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/** Builders for connection claims in the planner tests. */
final class ClaimFixtures {

  static final Urn PLATFORM = UrnUtils.getUrn("urn:li:dataPlatform:postgres");
  static final String NAMESPACE = "postgres://pg.internal:5432";

  /** An address many servers share: every AWS account in the region uses this endpoint. */
  static final String SHARED_NAMESPACE = "athena://athena.us-east-1.amazonaws.com";

  static final Urn ACTOR = UrnUtils.getUrn("urn:li:corpuser:ingestion");
  static final long DAY = 20_000L * 86_400_000L;

  private ClaimFixtures() {}

  static ClaimReporter reporter(String pipeline) {
    return new ClaimReporter(pipeline, ACTOR, DAY);
  }

  /** The text of the plan's notice of {@code kind}, or null. */
  @Nullable
  static String notice(ClaimPlan plan, ClaimNotice.Kind kind) {
    return plan.notices().stream()
        .filter(n -> n.kind() == kind)
        .map(ClaimNotice::text)
        .findFirst()
        .orElse(null);
  }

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
            .setReportedBy(ACTOR)
            .setLastReportedAt(DAY)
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
            .setNormalizerVersion(ConnectionKeys.NORMALIZER_VERSION)
            .setState(DataPlatformConnectionClaimState.ACTIVE)
            .setParticipants(new DataPlatformConnectionParticipantArray(List.of(participants)));
    if (instance != null) {
      info.setInstance(instance(instance));
    }
    return info;
  }

  /** The instance name of a URN, or null. */
  @Nullable
  static String name(@Nullable Urn instance) {
    return instance == null ? null : instance.getEntityKey().get(1);
  }

  /** The pipelines holding the claim. */
  static List<String> holders(DataPlatformConnectionInfo info) {
    return ClaimParticipants.claimants(info);
  }

  /** The pipelines that disagree, as {@code pipeline=instance} ({@code null} for none). */
  static List<String> disagreeing(DataPlatformConnectionInfo info) {
    return ClaimParticipants.disagreeing(info).stream()
        .map(p -> p.getPipeline() + "=" + name(p.hasInstance() ? p.getInstance() : null))
        .toList();
  }

  /**
   * One connection's claim, applying plans as GMS writes them. Mirrors the Python tests' fake graph
   * for a single key.
   */
  static final class Store {
    private final String namespace;
    @Nullable DataPlatformConnectionInfo stored;
    int writes;

    Store() {
      this(NAMESPACE);
    }

    Store(String namespace) {
      this.namespace = namespace;
    }

    private ClaimIntent intent(
        @Nullable String instance, @Nullable String env, String... fingerprints) {
      return new ClaimIntent(PLATFORM, namespace, instance(instance), env, List.of(fingerprints));
    }

    ClaimPlan apply(ClaimPlan plan) {
      if (plan.write() != null) {
        stored = plan.write();
        writes++;
      }
      return plan;
    }

    ClaimPlan run(String pipeline, @Nullable String instance, String... fingerprints) {
      return runIn(pipeline, instance, "PROD", fingerprints);
    }

    /** A run that uses {@code env}. */
    ClaimPlan runIn(
        String pipeline, @Nullable String instance, @Nullable String env, String... fingerprints) {
      ClaimPlan plan =
          apply(
              ClaimPlanner.planConnectorClaim(
                  intent(instance, env, fingerprints), stored, reporter(pipeline)));
      if (plan.releaseAfter()) {
        release(pipeline);
      }
      return plan;
    }

    /** The pipeline stops presenting this connection. */
    ClaimPlan release(String pipeline) {
      return apply(ClaimPlanner.planRelease(stored, pipeline, null));
    }

    ClaimPlan manual(@Nullable String instance, @Nullable String env) {
      return apply(ClaimPlanner.planManualClaim(intent(instance, env), stored));
    }

    ClaimPlan unclaim() {
      return apply(ClaimPlanner.planUnclaim(stored));
    }

    DataPlatformConnectionInfo claim() {
      return java.util.Objects.requireNonNull(stored);
    }
  }

  static DataPlatformConnectionInfo withEnv(DataPlatformConnectionInfo info, @Nullable String env) {
    ClaimPlanner.setEnv(info, env);
    return info;
  }

  /** A block of the planner's own rule vectors, which only the server applies. */
  @Nonnull
  static JsonNode vectors(@Nonnull String block) throws IOException {
    try (var in =
        ClaimFixtures.class.getResourceAsStream("/connectionregistry/claim_rule_vectors.json")) {
      return new ObjectMapper().readTree(in).get(block);
    }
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
