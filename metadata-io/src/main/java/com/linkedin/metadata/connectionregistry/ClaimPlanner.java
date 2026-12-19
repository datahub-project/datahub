package com.linkedin.metadata.connectionregistry;

import com.linkedin.common.FabricTypeNames;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.StringArray;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipantArray;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Decides every write to a connection claim ({@code dataPlatformConnectionInfo}). GMS is the only
 * writer: clients report what they observed and this planner decides what the stored claim becomes.
 * Every method is pure, so a write that loses a version race decides again from what it re-read.
 */
public final class ClaimPlanner {

  private ClaimPlanner() {}

  /**
   * Brings a claim about to be written into its canonical form, and returns it. Every plan calls
   * it, so what decides resolving lives here only:
   *
   * <ul>
   *   <li>Participants are sorted, one per pipeline, the last entry winning.
   *   <li>A connector claim's env is the one its holders agree on, and it states no fingerprints:
   *       its server is what its holders read. A manual claim keeps the env and fingerprints stated
   *       with it.
   *   <li>A claim no recipe disagrees with is established. One that was established stays so while
   *       a pipeline that held it still does, which lets a holder move its own instance without a
   *       newcomer's disagreement switching the server off. A recipe that disagrees from a
   *       different server (no shared fingerprint) leaves no claim established.
   * </ul>
   *
   * <p>Pinned against the establishedRule block of namespace_test_vectors.json.
   */
  @Nonnull
  public static DataPlatformConnectionInfo settle(
      @Nullable DataPlatformConnectionInfo previous, @Nonnull DataPlatformConnectionInfo proposed) {
    DataPlatformConnectionInfo info = copy(proposed);
    Map<String, DataPlatformConnectionParticipant> byPipeline = new TreeMap<>();
    for (DataPlatformConnectionParticipant participant : info.getParticipants()) {
      byPipeline.put(participant.getPipeline(), participant);
    }
    info.setParticipants(new DataPlatformConnectionParticipantArray(byPipeline.values()));
    if (info.getOrigin() != DataPlatformConnectionClaimOrigin.MANUAL) {
      String env = ClaimParticipants.connectorEnv(info);
      setEnv(info, env);
      info.setFingerprints(new StringArray());
    }
    // A holder carries an established claim to a new instance only from an active claim. A
    // withdrawn claim (retired, no instance) lists its recipe and any recipe that used no
    // instance; neither held a resolving instance, so claiming one from there starts over.
    boolean continuing =
        previous != null
            && (Objects.equals(instanceOf(previous), instanceOf(info))
                || (previous.getState() == DataPlatformConnectionClaimState.ACTIVE
                    && !Collections.disjoint(
                        ClaimParticipants.claimants(previous), ClaimParticipants.claimants(info))));
    List<DataPlatformConnectionParticipant> others = ClaimParticipants.disagreeing(info);
    boolean established =
        others.isEmpty()
            || (continuing && previous != null && Boolean.TRUE.equals(previous.isEstablished()));
    Set<String> identity = ClaimParticipants.identity(info);
    if (!identity.isEmpty()
        && others.stream()
            .anyMatch(
                p ->
                    !p.getFingerprints().isEmpty()
                        && Collections.disjoint(p.getFingerprints(), identity))) {
      // A pipeline that disagrees reads a different server behind the same address (one Athena
      // region endpoint for two AWS accounts, say), not the same server under another name: the
      // claim's instance is wrong for its tables, so no recipe wins.
      established = false;
    }
    info.setEstablished(established);
    return info;
  }

  /** The claim's env as a string: env is a FabricTypeName, which also allows custom names. */
  @Nullable
  static String envOf(@Nonnull DataPlatformConnectionInfo info) {
    return FabricTypeNames.get(info, "env");
  }

  static void setEnv(@Nonnull DataPlatformConnectionInfo info, @Nullable String env) {
    if (env == null) {
      info.removeEnv();
    } else {
      FabricTypeNames.set(info, "env", env);
    }
  }

  @Nullable
  static Urn instanceOf(@Nonnull DataPlatformConnectionInfo info) {
    return info.hasInstance() ? info.getInstance() : null;
  }

  /** A deep copy, so a plan never changes the claim it was given. */
  @Nonnull
  static DataPlatformConnectionInfo copy(@Nonnull DataPlatformConnectionInfo info) {
    try {
      return new DataPlatformConnectionInfo(info.data().copy());
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException("A connection claim could not be copied", e);
    }
  }
}
