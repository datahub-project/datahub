package com.linkedin.metadata.connectionregistry;

import com.linkedin.common.FabricTypeNames;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.StringArray;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipantArray;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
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
      // A claim whose last holder left still resolves its instance until it is taken over or
      // expires, so it keeps the env those holders agreed on.
      if (env == null
          && ClaimParticipants.claimants(info).isEmpty()
          && previous != null
          && Objects.equals(instanceOf(previous), instanceOf(info))) {
        env = envOf(previous);
      }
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

  private static final Map<DataPlatformConnectionClaimOrigin, Integer> PRECEDENCE =
      Map.of(
          DataPlatformConnectionClaimOrigin.MANUAL,
          3,
          DataPlatformConnectionClaimOrigin.CONNECTOR,
          2);

  private static final DataPlatformConnectionClaimOrigin CONNECTOR =
      DataPlatformConnectionClaimOrigin.CONNECTOR;

  /**
   * Which origin wins: a higher precedence may replace what a lower one says. Pinned against the
   * claimPrecedence block of namespace_test_vectors.json.
   */
  public static int precedence(@Nonnull DataPlatformConnectionClaimOrigin origin) {
    return PRECEDENCE.getOrDefault(origin, 0);
  }

  /** What a connector run that reaches {@code intent}'s connection does to its claim. */
  @Nonnull
  public static ClaimPlan planConnectorClaim(
      @Nonnull ClaimIntent intent,
      @Nullable DataPlatformConnectionInfo existing,
      @Nonnull String pipeline) {
    if (existing != null && existing.hasAliasOf()) {
      // An alias belongs to whoever made it: a recipe neither joins nor withdraws it. One with no
      // instance has nothing to disagree with, since an alias stores no instance of its own.
      if (intent.instance() == null) {
        return ClaimPlan.of(ClaimTransition.NOTHING);
      }
      return rejected(
          String.format(
              "%s is an alias of %s; remove the alias to change it",
              intent.namespace(), existing.getAliasOf()));
    }
    Urn instance = intent.instance();
    if (instance == null) {
      return planWithoutInstance(intent, existing, pipeline);
    }
    if (existing == null) {
      DataPlatformConnectionInfo created =
          claimFor(
              intent,
              instance,
              null,
              withParticipant(null, pipeline, instance, intent.env(), intent.fingerprints()),
              CONNECTOR,
              null,
              List.of(),
              DataPlatformConnectionClaimState.ACTIVE);
      return plan(ClaimTransition.CREATE, null, created, null, null, null);
    }
    boolean sameInstance = Objects.equals(instanceOf(existing), instance);
    if (!sameInstance && !mayReplace(existing, pipeline, CONNECTOR)) {
      if (precedence(existing.getOrigin()) == precedence(CONNECTOR)) {
        // Another recipe claims this server for another instance. This pipeline is listed as
        // disagreeing and warned. An established claim keeps resolving, since consumers already
        // use its instance; one that never resolved stays off until the recipes agree.
        DataPlatformConnectionInfo listed =
            listedAs(existing, pipeline, instance, intent.env(), intent.fingerprints());
        return plan(ClaimTransition.CONFLICT, existing, listed, null, null, null);
      }
      // This pipeline no longer presents the stored instance, so it stops holding it: when the
      // recipes sharing a server all change instance, the last one still listed is the only
      // claimant and moves the claim.
      return new ClaimPlan(
          ClaimTransition.REJECTED,
          null,
          false,
          String.format(
              "%s: already claimed for %s (%s); this recipe claims %s",
              intent.namespace(),
              describe(instanceOf(existing)),
              existing.getOrigin(),
              describe(instance)),
          null,
          null,
          null,
          null,
          ClaimParticipants.claimants(existing).contains(pipeline));
    }
    DataPlatformConnectionInfo desired =
        claimFor(
            intent,
            instance,
            existing,
            withParticipant(existing, pipeline, instance, intent.env(), intent.fingerprints()),
            CONNECTOR,
            null,
            List.of(),
            DataPlatformConnectionClaimState.ACTIVE);
    // Resolving is unchanged by a second server: consumers get the instance both recipes emit.
    // The recipes' own tables already collide under it, which only they can fix.
    String sharedInstance = anotherServerOnTheInstance(intent, desired, pipeline);
    String outranked = null;
    String envConflict = null;
    String existingEnv = envOf(existing);
    if (sameInstance && precedence(existing.getOrigin()) > precedence(CONNECTOR)) {
      if ((existingEnv != null && !Objects.equals(intent.env(), existingEnv))
          || existing.getState() != desired.getState()) {
        // Joining it would list this recipe against an env the operator stated, or reactivate a
        // claim someone retired by hand: it is left as it is.
        return plan(
            ClaimTransition.OUTRANKED,
            existing,
            null,
            String.format(
                "%s: %s claim for %s is %s with env %s; this recipe uses env %s",
                intent.namespace(),
                existing.getOrigin(),
                describe(instanceOf(existing)),
                existing.getState(),
                describeEnv(existingEnv),
                describeEnv(intent.env())),
            null,
            sharedInstance);
      }
      if (!Objects.equals(intent.env(), existingEnv)) {
        outranked =
            String.format(
                "%s: %s claim for %s has env %s; this recipe uses env %s",
                intent.namespace(),
                existing.getOrigin(),
                describe(instanceOf(existing)),
                describeEnv(existingEnv),
                describeEnv(intent.env()));
      }
    } else if (!Objects.equals(envOf(desired), intent.env())) {
      envConflict =
          String.format(
              "%s: env cleared; this recipe uses %s",
              intent.namespace(), describeEnv(intent.env()));
    }
    return plan(
        sameInstance ? ClaimTransition.JOIN : ClaimTransition.MOVE,
        existing,
        desired,
        outranked,
        envConflict,
        sharedInstance);
  }

  /**
   * What a manual claim of {@code intent}'s connection does. The pipelines on a claim it replaces
   * are kept, with what they reported: those that use the instance hold it and the others disagree,
   * so the claim can be handed back to them. Its fingerprints are those stated with it. An active
   * manual claim is only replaced after it is removed.
   */
  @Nonnull
  public static ClaimPlan planManualClaim(
      @Nonnull ClaimIntent intent, @Nullable DataPlatformConnectionInfo existing) {
    if (existing != null && existing.hasAliasOf()) {
      return rejected(
          String.format(
              "%s is an alias of %s; remove the alias first",
              intent.namespace(), existing.getAliasOf()));
    }
    Urn instance = intent.instance();
    String env = intent.env();
    if (existing != null
        && existing.getOrigin() == DataPlatformConnectionClaimOrigin.MANUAL
        && existing.getState() == DataPlatformConnectionClaimState.ACTIVE
        && (!Objects.equals(instanceOf(existing), instance)
            || (env != null && !env.equals(envOf(existing))))) {
      return rejected(
          String.format(
              "%s: already claimed manually for %s (env %s)",
              intent.namespace(), describe(instanceOf(existing)), describeEnv(envOf(existing))));
    }
    boolean same = existing != null && Objects.equals(instanceOf(existing), instance);
    if (same && env == null) {
      env = envOf(existing);
    }
    DataPlatformConnectionInfo desired =
        claimFor(
            intent,
            instance,
            existing,
            existing == null ? List.of() : existing.getParticipants(),
            DataPlatformConnectionClaimOrigin.MANUAL,
            env,
            intent.fingerprints(),
            DataPlatformConnectionClaimState.ACTIVE);
    if (existing == null) {
      return plan(ClaimTransition.CREATE, null, desired, null, null, null);
    }
    return plan(
        same ? ClaimTransition.JOIN : ClaimTransition.MOVE, existing, desired, null, null, null);
  }

  /**
   * Removes a manual claim. With recipes on it, it is handed back in place: only the origin
   * changes, so the recipes' claim, those that disagree and the server each read are kept, and
   * {@code established} is settled as for any write. With no recipe holding it there is nobody to
   * hand it back to, and a manual claim would block every recipe, so it is withdrawn (RETIRE).
   */
  @Nonnull
  public static ClaimPlan planUnclaim(@Nullable DataPlatformConnectionInfo existing) {
    if (existing == null) {
      return rejected("the connection has no claim");
    }
    if (existing.hasAliasOf()) {
      return rejected(
          String.format(
              "%s is an alias of %s; remove the alias instead",
              existing.getConnectionNamespace(), existing.getAliasOf()));
    }
    if (existing.getOrigin() != DataPlatformConnectionClaimOrigin.MANUAL) {
      List<String> holders = ClaimParticipants.claimants(existing);
      return rejected(
          String.format(
              "%s is claimed by %s, not manually; release a pipeline to take it off",
              existing.getConnectionNamespace(),
              holders.isEmpty() ? existing.getOrigin().name() : String.join(", ", holders)));
    }
    if (ClaimParticipants.claimants(existing).isEmpty()) {
      // No recipe holds the pinned instance, so nothing takes the claim back. It is withdrawn:
      // retired without an instance, it resolves like no claim and the next recipe's run takes it
      // over. Writing that, rather than deleting, keeps it a versioned write: a recipe that joins
      // meanwhile forces a retry instead of being lost. Recipes that disagree stay listed, so the
      // recipe that takes it over meets their dispute.
      DataPlatformConnectionInfo withdrawn = copy(existing);
      withdrawn.removeInstance();
      withdrawn.setState(DataPlatformConnectionClaimState.RETIRED);
      withdrawn.setOrigin(CONNECTOR);
      return plan(ClaimTransition.RETIRE, existing, settle(existing, withdrawn), null, null, null);
    }
    DataPlatformConnectionInfo handedBack = copy(existing);
    handedBack.setOrigin(CONNECTOR);
    return plan(ClaimTransition.JOIN, existing, settle(existing, handedBack), null, null, null);
  }

  /**
   * Makes the connection {@code self} an alias of {@code target}: another address of the same
   * server, for example a load balancer, that resolves to whatever the target's claim resolves to.
   * An alias stores no instance of its own, so it follows a renamed instance. It names a claim of
   * the same platform that is not itself an alias, so there is no chain to follow and nothing
   * dangles when written; it never replaces a claim the address has in its own right.
   */
  @Nonnull
  public static ClaimPlan planAlias(
      @Nonnull Urn platform,
      @Nonnull String namespace,
      @Nonnull Urn self,
      @Nonnull Urn target,
      @Nullable DataPlatformConnectionInfo targetInfo,
      @Nullable DataPlatformConnectionInfo existing) {
    if (target.equals(self)) {
      return rejected(namespace + " cannot be an alias of itself");
    }
    if (targetInfo == null) {
      return rejected(String.format("alias target %s is not a claimed connection", target));
    }
    if (!targetInfo.getPlatform().equals(platform)) {
      return rejected(
          String.format(
              "alias target %s is a %s connection, not %s",
              targetInfo.getConnectionNamespace(),
              targetInfo.getPlatform().getId(),
              platform.getId()));
    }
    if (targetInfo.hasAliasOf()) {
      return rejected(
          String.format(
              "%s is itself an alias of %s; name that connection instead",
              targetInfo.getConnectionNamespace(), targetInfo.getAliasOf()));
    }
    if (existing != null && !existing.hasAliasOf()) {
      List<String> holders = ClaimParticipants.claimants(existing);
      return rejected(
          String.format(
              "%s is claimed in its own right, for %s by %s; an alias cannot replace it",
              namespace,
              describe(instanceOf(existing)),
              holders.isEmpty() ? existing.getOrigin().name() : String.join(", ", holders)));
    }
    if (existing != null && target.equals(existing.getAliasOf())) {
      return new ClaimPlan(
          ClaimTransition.NOTHING, null, true, null, null, null, null, null, false);
    }
    DataPlatformConnectionInfo alias =
        new DataPlatformConnectionInfo()
            .setPlatform(platform)
            .setConnectionNamespace(namespace)
            .setOrigin(DataPlatformConnectionClaimOrigin.MANUAL)
            .setState(DataPlatformConnectionClaimState.ACTIVE)
            .setParticipants(new DataPlatformConnectionParticipantArray())
            .setFingerprints(new StringArray())
            .setNormalizerVersion(ConnectionKeys.NORMALIZER_VERSION)
            .setAliasOf(target);
    return plan(
        existing == null ? ClaimTransition.CREATE : ClaimTransition.MOVE,
        existing,
        alias,
        null,
        null,
        null);
  }

  /**
   * Removes an alias. It is withdrawn rather than deleted, like an unclaimed manual claim: it
   * resolves like no claim, a recipe that reaches the address may claim it, and the write stays
   * versioned, so a manual claim made meanwhile forces a retry instead of being deleted with it.
   */
  @Nonnull
  public static ClaimPlan planRemoveAlias(@Nullable DataPlatformConnectionInfo existing) {
    if (existing == null) {
      return rejected("the connection has no claim");
    }
    if (!existing.hasAliasOf()) {
      return rejected(
          existing.getConnectionNamespace()
              + " is a claim, not an alias; only an alias can be removed as one");
    }
    DataPlatformConnectionInfo withdrawn = copy(existing);
    withdrawn.removeAliasOf();
    withdrawn.removeInstance();
    withdrawn.setState(DataPlatformConnectionClaimState.RETIRED);
    withdrawn.setOrigin(CONNECTOR);
    withdrawn.setParticipants(new DataPlatformConnectionParticipantArray());
    return plan(ClaimTransition.RETIRE, existing, settle(existing, withdrawn), null, null, null);
  }

  /**
   * Takes {@code pipeline} off the claim it no longer presents. A connector claim no pipeline
   * presents any more is retired: it still resolves, and an active claim for another instance may
   * take it over. A manual claim stays active. Only claims on {@code platforms} are touched, when
   * given: the listing a run's release starts from can lag behind the claim.
   */
  @Nonnull
  public static ClaimPlan planRelease(
      @Nullable DataPlatformConnectionInfo existing,
      @Nonnull String pipeline,
      @Nullable Set<Urn> platforms) {
    if (existing == null || (platforms != null && !platforms.contains(existing.getPlatform()))) {
      return ClaimPlan.of(ClaimTransition.NOTHING);
    }
    DataPlatformConnectionInfo released = withoutPipeline(existing, pipeline);
    if (released == null) {
      return ClaimPlan.of(ClaimTransition.NOTHING);
    }
    boolean retiring =
        released.getState() == DataPlatformConnectionClaimState.RETIRED
            && existing.getState() != DataPlatformConnectionClaimState.RETIRED;
    return new ClaimPlan(
        retiring ? ClaimTransition.RETIRE : ClaimTransition.RELEASE,
        released,
        false,
        null,
        null,
        null,
        null,
        null,
        false);
  }

  /** The claim once {@code pipeline} stops presenting it; null if it is not listed. */
  @Nullable
  static DataPlatformConnectionInfo withoutPipeline(
      @Nonnull DataPlatformConnectionInfo existing, @Nonnull String pipeline) {
    if (existing.getParticipants().stream().noneMatch(p -> p.getPipeline().equals(pipeline))) {
      return null;
    }
    DataPlatformConnectionInfo released = copy(existing);
    released.setParticipants(
        new DataPlatformConnectionParticipantArray(
            existing.getParticipants().stream()
                .filter(p -> !p.getPipeline().equals(pipeline))
                .map(ClaimPlanner::copy)
                .toList()));
    // A manual claim stays active when the connectors that confirmed it move on: a retired claim
    // can be taken over at any precedence, which would undo a decision made by hand.
    if (ClaimParticipants.claimants(released).isEmpty()
        && existing.getOrigin() != DataPlatformConnectionClaimOrigin.MANUAL) {
      released.setState(DataPlatformConnectionClaimState.RETIRED);
    }
    return settle(existing, released);
  }

  private static ClaimPlan rejected(@Nonnull String reason) {
    return new ClaimPlan(
        ClaimTransition.REJECTED, null, false, reason, null, null, null, null, false);
  }

  /**
   * For an address this run reaches without a platform instance. A claim this pipeline alone
   * presents is retired with no instance: consumers stop resolving the old instance, and any recipe
   * may claim the address. On a connector claim other recipes make, the pipeline is listed as
   * disagreeing, since no instance is a choice too; the claim keeps resolving only if it is
   * established. From a manual claim the pipeline only drops out. Nothing is created.
   */
  @Nonnull
  private static ClaimPlan planWithoutInstance(
      @Nonnull ClaimIntent intent,
      @Nullable DataPlatformConnectionInfo existing,
      @Nonnull String pipeline) {
    if (existing == null) {
      return ClaimPlan.of(ClaimTransition.NOTHING);
    }
    List<DataPlatformConnectionParticipant> participants =
        withParticipant(existing, pipeline, null, intent.env(), intent.fingerprints());
    if (!existing.hasInstance()) {
      // The claim already says no instance; this pipeline agrees with it and is listed with it,
      // so a recipe that later takes the claim over lists this one as disagreeing instead of
      // forgetting it.
      DataPlatformConnectionInfo agreed =
          claimFor(
              intent,
              null,
              existing,
              participants,
              CONNECTOR,
              null,
              List.of(),
              existing.getState());
      return plan(ClaimTransition.AGREE, existing, agreed, null, null, null);
    }
    if (precedence(existing.getOrigin()) > precedence(CONNECTOR)) {
      return new ClaimPlan(
          ClaimTransition.DROP_OUT,
          null,
          false,
          null,
          null,
          null,
          null,
          null,
          ClaimParticipants.claimants(existing).contains(pipeline));
    }
    if (isOnlyClaimant(existing, pipeline)) {
      // Pipelines already listed as using no instance agree with the withdrawn claim, so they
      // hold it with this one rather than drop off it.
      DataPlatformConnectionInfo withdrawn =
          claimFor(
              intent,
              null,
              existing,
              participants,
              CONNECTOR,
              null,
              List.of(),
              DataPlatformConnectionClaimState.RETIRED);
      return plan(ClaimTransition.WITHDRAW, existing, withdrawn, null, null, null);
    }
    DataPlatformConnectionInfo listed =
        listedAs(existing, pipeline, null, intent.env(), intent.fingerprints());
    return plan(ClaimTransition.CONFLICT, existing, listed, null, null, null);
  }

  /**
   * A plan that writes {@code desired} unless it is what is stored, noting the claim left in place
   * when recipes dispute it.
   */
  @Nonnull
  private static ClaimPlan plan(
      @Nonnull ClaimTransition transition,
      @Nullable DataPlatformConnectionInfo existing,
      @Nullable DataPlatformConnectionInfo desired,
      @Nullable String outranked,
      @Nullable String envConflict,
      @Nullable String sharedInstance) {
    DataPlatformConnectionInfo write =
        desired != null && (existing == null || !sameClaim(desired, existing)) ? desired : null;
    DataPlatformConnectionInfo kept = write != null ? write : existing;
    return new ClaimPlan(
        transition,
        write,
        desired != null && write == null,
        null,
        outranked,
        envConflict,
        sharedInstance,
        kept != null && ClaimParticipants.isDisputed(kept) ? describeConflict(kept) : null,
        false);
  }

  /**
   * A report entry when this recipe holds the claim as written with another recipe whose server
   * shares no identity with its own. Each other holder is compared on its own: with two recipes on
   * each server, every recipe finds its peer in the pooled identity. The only holder pointing the
   * address at a new server is not a second server.
   */
  @Nullable
  static String anotherServerOnTheInstance(
      @Nonnull ClaimIntent intent,
      @Nonnull DataPlatformConnectionInfo claim,
      @Nonnull String pipeline) {
    Urn instance = instanceOf(claim);
    Set<String> own = Set.of();
    List<Set<String>> others = new ArrayList<>();
    for (DataPlatformConnectionParticipant p : claim.getParticipants()) {
      if (!Objects.equals(p.hasInstance() ? p.getInstance() : null, instance)) {
        continue;
      }
      Set<String> fingerprints = new HashSet<>(p.getFingerprints());
      if (p.getPipeline().equals(pipeline)) {
        own = fingerprints;
      } else if (!fingerprints.isEmpty()) {
        others.add(fingerprints);
      }
    }
    Set<String> mine = own;
    if (mine.isEmpty() || others.stream().noneMatch(other -> Collections.disjoint(mine, other))) {
      return null;
    }
    return intent.namespace() + ": " + describe(instance);
  }

  /**
   * The participants once this pipeline reports {@code instance}; a run that could not read its
   * server keeps the one it reported before, so a later split is still seen.
   */
  @Nonnull
  private static List<DataPlatformConnectionParticipant> withParticipant(
      @Nullable DataPlatformConnectionInfo existing,
      @Nonnull String pipeline,
      @Nullable Urn instance,
      @Nullable String env,
      @Nonnull List<String> read) {
    List<DataPlatformConnectionParticipant> participants = new ArrayList<>();
    DataPlatformConnectionParticipant last = null;
    if (existing != null) {
      for (DataPlatformConnectionParticipant p : existing.getParticipants()) {
        if (p.getPipeline().equals(pipeline)) {
          last = p;
        } else {
          participants.add(copy(p));
        }
      }
    }
    List<String> fingerprints = read.stream().sorted().distinct().toList();
    if (fingerprints.isEmpty() && last != null) {
      fingerprints = List.copyOf(last.getFingerprints());
    }
    DataPlatformConnectionParticipant participant =
        new DataPlatformConnectionParticipant()
            .setPipeline(pipeline)
            .setFingerprints(new StringArray(fingerprints));
    if (instance != null) {
      participant.setInstance(instance);
    }
    if (env != null) {
      participant.setEnv(env);
    }
    participants.add(participant);
    return participants;
  }

  /**
   * The settled claim that says {@code instance} with these participants. Re-confirming a claim
   * never lowers its precedence: a manual claim a connector agrees with stays a manual claim, with
   * the env and fingerprints stated with it.
   */
  @Nonnull
  private static DataPlatformConnectionInfo claimFor(
      @Nonnull ClaimIntent intent,
      @Nullable Urn instance,
      @Nullable DataPlatformConnectionInfo existing,
      @Nonnull List<DataPlatformConnectionParticipant> participants,
      @Nonnull DataPlatformConnectionClaimOrigin origin,
      @Nullable String manualEnv,
      @Nonnull List<String> stated,
      @Nonnull DataPlatformConnectionClaimState state) {
    String env = manualEnv;
    List<String> fingerprints = stated.stream().sorted().distinct().toList();
    if (existing != null
        && Objects.equals(instanceOf(existing), instance)
        && precedence(existing.getOrigin()) > precedence(origin)) {
      origin = existing.getOrigin();
      env = envOf(existing);
      fingerprints = List.copyOf(existing.getFingerprints());
    }
    DataPlatformConnectionInfo info =
        new DataPlatformConnectionInfo()
            .setPlatform(intent.platform())
            .setConnectionNamespace(intent.namespace())
            .setParticipants(new DataPlatformConnectionParticipantArray(participants))
            .setOrigin(origin)
            .setState(state)
            .setFingerprints(new StringArray(fingerprints))
            .setNormalizerVersion(ConnectionKeys.NORMALIZER_VERSION);
    if (instance != null) {
      info.setInstance(instance);
    }
    setEnv(info, env);
    return settle(existing, info);
  }

  /**
   * The stored claim with this pipeline reporting {@code instance}; what the claim says is
   * unchanged. The participant records the server this pipeline read, so a different server behind
   * the same address is told apart from the same server under another name.
   */
  @Nonnull
  private static DataPlatformConnectionInfo listedAs(
      @Nonnull DataPlatformConnectionInfo existing,
      @Nonnull String pipeline,
      @Nullable Urn instance,
      @Nullable String env,
      @Nonnull List<String> read) {
    DataPlatformConnectionInfo listed = copy(existing);
    listed.setParticipants(
        new DataPlatformConnectionParticipantArray(
            withParticipant(existing, pipeline, instance, env, read)));
    return settle(existing, listed);
  }

  /**
   * Whether a write of this origin may change what the stored claim says: a higher precedence
   * always may; a retired claim may be taken at equal precedence; and at equal precedence the only
   * pipeline presenting a claim may move it.
   */
  private static boolean mayReplace(
      @Nonnull DataPlatformConnectionInfo existing,
      @Nullable String pipeline,
      @Nonnull DataPlatformConnectionClaimOrigin origin) {
    if (precedence(origin) != precedence(existing.getOrigin())) {
      return precedence(origin) > precedence(existing.getOrigin());
    }
    return existing.getState() == DataPlatformConnectionClaimState.RETIRED
        || (pipeline != null && isOnlyClaimant(existing, pipeline));
  }

  /**
   * Whether this pipeline is the only one presenting the stored claim. It may then move the claim
   * to another instance: that is a recipe whose platform instance changed, not two recipes that
   * disagree.
   */
  private static boolean isOnlyClaimant(
      @Nonnull DataPlatformConnectionInfo existing, @Nonnull String pipeline) {
    return Set.copyOf(ClaimParticipants.claimants(existing)).equals(Set.of(pipeline));
  }

  /** How a run report describes a disputed claim. */
  @Nonnull
  static String describeConflict(@Nonnull DataPlatformConnectionInfo info) {
    List<String> holders = ClaimParticipants.claimants(info);
    String others =
        String.join(
            "; ",
            ClaimParticipants.disagreeing(info).stream()
                .map(p -> uses(p.getPipeline(), p.hasInstance() ? p.getInstance() : null))
                .toList());
    String outcome =
        ClaimParticipants.isConflicted(info)
            ? "not resolved"
            : "still resolves to " + describe(instanceOf(info));
    return String.format(
        "%s: %s; %s (%s)",
        info.getConnectionNamespace(),
        uses(holders.isEmpty() ? "no pipeline" : String.join(", ", holders), instanceOf(info)),
        others,
        outcome);
  }

  private static String uses(@Nonnull String pipeline, @Nullable Urn instance) {
    return pipeline + " uses " + describe(instance);
  }

  private static String describe(@Nullable Urn instance) {
    return instance == null ? "no instance" : instance.toString();
  }

  private static String describeEnv(@Nullable String env) {
    return env == null ? "none" : env;
  }

  /** Whether two claims say the same, reading absent fields as their defaults. */
  static boolean sameClaim(
      @Nonnull DataPlatformConnectionInfo a, @Nonnull DataPlatformConnectionInfo b) {
    return withDefaults(a).equals(withDefaults(b));
  }

  @Nonnull
  private static DataPlatformConnectionInfo withDefaults(@Nonnull DataPlatformConnectionInfo info) {
    DataPlatformConnectionInfo filled = copy(info);
    filled.setEstablished(Boolean.TRUE.equals(info.isEstablished()));
    filled.setState(info.getState());
    filled.setFingerprints(new StringArray(info.getFingerprints()));
    List<DataPlatformConnectionParticipant> participants = new ArrayList<>();
    for (DataPlatformConnectionParticipant p : info.getParticipants()) {
      participants.add(copy(p).setFingerprints(new StringArray(p.getFingerprints())));
    }
    filled.setParticipants(new DataPlatformConnectionParticipantArray(participants));
    return filled;
  }

  @Nonnull
  private static DataPlatformConnectionParticipant copy(
      @Nonnull DataPlatformConnectionParticipant participant) {
    try {
      return new DataPlatformConnectionParticipant(participant.data().copy());
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException("A claim participant could not be copied", e);
    }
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
