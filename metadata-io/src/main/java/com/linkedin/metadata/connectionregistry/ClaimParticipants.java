package com.linkedin.metadata.connectionregistry;

import com.linkedin.common.urn.Urn;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Who is on a connection claim, read from its participants. A participant whose instance is the
 * claim's holds it; any other disagrees. Only the server reads claims this way: clients get what it
 * decided from the run result and the claims listing.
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

  /**
   * Whether pipelines reach this connector claim's connection with another platform instance (no
   * instance counts as one). A disputed claim that is not conflicted still resolves; consumers say
   * so. A manual claim is never disputed: it is how an operator pins such a server.
   */
  public static boolean isDisputed(@Nonnull DataPlatformConnectionInfo info) {
    return info.getOrigin() != DataPlatformConnectionClaimOrigin.MANUAL
        && !disagreeing(info).isEmpty();
  }

  /**
   * Whether the claim must not resolve because recipes disagree on its instance. An established
   * ACTIVE claim keeps resolving: consumers already use its instance, and a newcomer must not turn
   * their lineage into ghosts. One that never resolved stays off until the recipes agree, and so
   * does one whose address reaches another server too, for as long as it does.
   */
  public static boolean isConflicted(@Nonnull DataPlatformConnectionInfo info) {
    return isDisputed(info)
        && !(Boolean.TRUE.equals(info.isEstablished())
            && info.getState() == DataPlatformConnectionClaimState.ACTIVE
            && !namesAnotherServer(info));
  }

  /**
   * Whether a participant that disagrees read a server none of the holders read: one Athena region
   * endpoint for two AWS accounts, say, not one server under two names. The claim's instance is
   * then wrong for that participant's tables, so no recipe wins. Read from what each participant
   * last reported, not stored: once they report the same server again, the claim resolves again.
   */
  private static boolean namesAnotherServer(@Nonnull DataPlatformConnectionInfo info) {
    Set<String> identity = identity(info);
    return !identity.isEmpty()
        && disagreeing(info).stream()
            .anyMatch(
                p ->
                    !p.getFingerprints().isEmpty()
                        && Collections.disjoint(p.getFingerprints(), identity));
  }

  /** The one instance every participant uses, or null when they differ or one uses none. */
  @Nullable
  public static Urn sharedInstance(@Nonnull DataPlatformConnectionInfo info) {
    Set<Urn> instances = new HashSet<>();
    info.getParticipants().forEach(p -> instances.add(p.getInstance()));
    return instances.size() == 1 ? instances.iterator().next() : null;
  }
}
