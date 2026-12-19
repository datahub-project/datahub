package com.linkedin.metadata.connectionregistry;

import com.linkedin.common.urn.Urn;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Who is on a connection claim, read from its participants. A participant whose instance is the
 * claim's holds it; any other disagrees. Mirrors claimants, disagreeing and _connector_env in the
 * Python claims module.
 */
public final class ClaimParticipants {

  private ClaimParticipants() {}

  /** The pipelines that hold the claim: the participants on its instance. */
  @Nonnull
  public static List<String> claimants(@Nonnull DataPlatformConnectionInfo info) {
    Urn instance = info.getInstance();
    return info.getParticipants().stream()
        .filter(p -> Objects.equals(p.getInstance(), instance))
        .map(DataPlatformConnectionParticipant::getPipeline)
        .toList();
  }

  /** The participants that reach the connection with another instance, or with none. */
  @Nonnull
  public static List<DataPlatformConnectionParticipant> disagreeing(
      @Nonnull DataPlatformConnectionInfo info) {
    Urn instance = info.getInstance();
    return info.getParticipants().stream()
        .filter(p -> !Objects.equals(p.getInstance(), instance))
        .toList();
  }

  /** The claim's server: every identity its holders read. */
  @Nonnull
  public static Set<String> identity(@Nonnull DataPlatformConnectionInfo info) {
    Urn instance = info.getInstance();
    return info.getParticipants().stream()
        .filter(p -> Objects.equals(p.getInstance(), instance))
        .flatMap(p -> p.getFingerprints().stream())
        .collect(Collectors.toSet());
  }

  /**
   * A connector claim's env: the one every holder reported, none while they differ or one is
   * unknown, and none on a claim with no instance.
   */
  @Nullable
  public static String connectorEnv(@Nonnull DataPlatformConnectionInfo info) {
    if (!info.hasInstance()) {
      return null;
    }
    Urn instance = info.getInstance();
    Set<String> envs =
        info.getParticipants().stream()
            .filter(p -> Objects.equals(p.getInstance(), instance))
            .map(DataPlatformConnectionParticipant::getEnv)
            .collect(Collectors.toSet());
    return envs.size() == 1 ? envs.iterator().next() : null;
  }
}
