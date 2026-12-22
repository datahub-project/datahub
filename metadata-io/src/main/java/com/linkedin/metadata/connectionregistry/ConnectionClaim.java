package com.linkedin.metadata.connectionregistry;

import com.linkedin.common.FabricTypeNames;
import com.linkedin.common.urn.Urn;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Value;

/** One stored claim as GMS reads it: who holds it, who disagrees, and what consumers do with it. */
@Value
@Builder(toBuilder = true)
public class ConnectionClaim {
  Urn urn;
  String platform;

  /** The canonical connection namespace the key was built from. */
  @Nullable String namespace;

  /** CONNECTOR or MANUAL. */
  @Builder.Default String origin = "CONNECTOR";

  /** Fingerprints of the server the recipes holding the claim read. */
  @Builder.Default List<String> server = List.of();

  /** Soft-deleted; only set on claims read for an operator's listing. */
  @Builder.Default boolean removed = false;

  /** Instance id, or null when the connection is claimed with no instance. */
  @Nullable String instance;

  @Nullable String env;

  /**
   * ACTIVE; RETIRED: no pipeline presents it, but it still resolves until replaced or until the
   * retired-claim TTL passes; or WITHDRAWN: it resolves like no claim.
   */
  String state;

  /** Pipelines that hold the claim: they presented its instance on their last run. */
  List<String> claimedBy;

  /** Pipelines that reach this connection with another platform instance, or with none. */
  @Builder.Default List<String> conflictingPipelines = List.of();

  /** The same pipelines, each with the instance it uses (null for none). */
  @Builder.Default List<Conflict> conflicts = List.of();

  /** What consumers do with this claim; every reader goes by it. */
  @Builder.Default ClaimResolution resolution = ClaimResolution.RESOLVES;

  /** Who disagrees and what that does to resolving, or null when no recipe disagrees. */
  @Nullable String dispute;

  /** The day (epoch millis) each pipeline on the claim last reported it. */
  @Builder.Default Map<String, Long> lastReported = Map.of();

  /** The key rules version the claim was built with. */
  int normalizerVersion;

  /** The connection entity id: sha256 of platform | namespace. */
  public String getKey() {
    return urn.getId();
  }

  /** Whether consumers use this claim's instance and env. */
  public boolean resolves() {
    return resolution == ClaimResolution.RESOLVES
        || resolution == ClaimResolution.RESOLVES_DISPUTED;
  }

  /**
   * The connections a caller must be able to read to see this claim. Everything that shows a claim
   * to a caller checks these, so the rule is stated once.
   */
  @Nonnull
  public List<Urn> requiredReads() {
    return List.of(urn);
  }

  /** Whether the pipeline is listed on this claim, as a claimant or as a conflict. */
  public boolean isListing(@Nonnull String pipeline) {
    return claimedBy.contains(pipeline) || conflictingPipelines.contains(pipeline);
  }

  /** The stored claim {@code info} of {@code connectionUrn}. */
  @Nonnull
  public static ConnectionClaim of(
      @Nonnull Urn connectionUrn, @Nonnull DataPlatformConnectionInfo info) {
    String instance = null;
    if (info.hasInstance()) {
      // urn:li:dataPlatformInstance:(urn:li:dataPlatform:<platform>,<instance id>)
      instance = info.getInstance().getEntityKey().get(1);
    }
    List<DataPlatformConnectionParticipant> conflicts = ClaimParticipants.disagreeing(info);
    return ConnectionClaim.builder()
        .urn(connectionUrn)
        .platform(info.getPlatform().getId())
        .namespace(info.getConnectionNamespace())
        .origin(info.getOrigin().name())
        .server(ClaimParticipants.identity(info).stream().sorted().toList())
        .instance(instance)
        .env(FabricTypeNames.get(info, "env"))
        .state(info.getState().name())
        .claimedBy(ClaimParticipants.claimants(info))
        .conflictingPipelines(
            conflicts.stream().map(DataPlatformConnectionParticipant::getPipeline).toList())
        .conflicts(
            conflicts.stream()
                .map(
                    c ->
                        new Conflict(
                            c.getPipeline(),
                            c.hasInstance() ? c.getInstance().getEntityKey().get(1) : null))
                .toList())
        .lastReported(
            info.getParticipants().stream()
                .collect(
                    Collectors.toMap(
                        DataPlatformConnectionParticipant::getPipeline,
                        DataPlatformConnectionParticipant::getLastReportedAt,
                        Math::max)))
        .resolution(ClaimResolution.of(info))
        .dispute(ClaimParticipants.describeDispute(info))
        .normalizerVersion(info.getNormalizerVersion())
        .build();
  }

  /** A pipeline that reaches a connection with another platform instance (null for none). */
  @Value
  public static class Conflict {
    String pipeline;
    @Nullable String instance;
  }
}
