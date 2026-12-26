package com.linkedin.metadata.connectionregistry;

import com.linkedin.common.FabricTypeNames;
import com.linkedin.common.urn.Urn;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
import java.util.List;
import java.util.Objects;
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

  /** Every pipeline that reaches this connection, with what its last run reported. */
  @Builder.Default List<Participant> participants = List.of();

  /** What consumers do with this claim; every reader goes by it. */
  @Builder.Default ClaimResolution resolution = ClaimResolution.RESOLVES;

  /** Who disagrees and what that does to resolving, or null when no recipe disagrees. */
  @Nullable String dispute;

  /** The key rules version the claim was built with. */
  int normalizerVersion;

  /** The connection this one is another address of, or null for a claim of its own. */
  @Nullable Urn aliasOf;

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
   * to a caller checks these, so the rule is stated once. An alias carries its target's instance,
   * so it needs READ on the target as well.
   */
  @Nonnull
  public List<Urn> requiredReads() {
    return aliasOf == null ? List.of(urn) : List.of(urn, aliasOf);
  }

  /** Whether the pipeline is on this claim, holding it or not. */
  public boolean isListing(@Nonnull String pipeline) {
    return participants.stream().anyMatch(p -> p.getPipeline().equals(pipeline));
  }

  /** The stored claim {@code info} of {@code connectionUrn}. */
  @Nonnull
  public static ConnectionClaim of(
      @Nonnull Urn connectionUrn, @Nonnull DataPlatformConnectionInfo info) {
    return ConnectionClaim.builder()
        .urn(connectionUrn)
        .platform(info.getPlatform().getId())
        .namespace(info.getConnectionNamespace())
        .origin(info.getOrigin().name())
        .instance(instanceId(info.getInstance()))
        .env(FabricTypeNames.get(info, "env"))
        .state(info.getState().name())
        .participants(
            info.getParticipants().stream()
                .map(p -> Participant.of(p, Objects.equals(p.getInstance(), info.getInstance())))
                .toList())
        .resolution(ClaimResolution.of(info))
        .dispute(ClaimParticipants.describeDispute(info))
        .normalizerVersion(info.getNormalizerVersion())
        .aliasOf(info.getAliasOf())
        .build();
  }

  /** The instance id of a platform instance URN, as a recipe sets it; null for none. */
  @Nullable
  private static String instanceId(@Nullable Urn instance) {
    // urn:li:dataPlatformInstance:(urn:li:dataPlatform:<platform>,<instance id>)
    return instance == null ? null : instance.getEntityKey().get(1);
  }

  /** One pipeline on a claim, with what its last run reported. */
  @Value
  public static class Participant {
    String pipeline;

    /** Instance id, or null when its recipe sets none. */
    @Nullable String instance;

    @Nullable String env;

    /** Identities of the server it read. */
    List<String> fingerprints;

    /** Who last reported it; another actor needs Manage Metadata Ingestion to do so. */
    String reportedBy;

    /** The day (epoch millis) it last reported the connection. */
    long lastReportedAt;

    /** Whether it uses the claim's instance; otherwise it disagrees with the claim. */
    boolean holds;

    private static Participant of(@Nonnull DataPlatformConnectionParticipant p, boolean holds) {
      return new Participant(
          p.getPipeline(),
          instanceId(p.getInstance()),
          p.getEnv(),
          List.copyOf(p.getFingerprints()),
          p.getReportedBy().toString(),
          p.getLastReportedAt(),
          holds);
    }
  }
}
