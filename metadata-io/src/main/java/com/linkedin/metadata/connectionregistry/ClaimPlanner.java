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
   *   <li>A connector claim's env is the one its holders agree on. A manual claim keeps the env
   *       stated with it.
   *   <li>A claim no recipe disagrees with is established. One that was established stays so while
   *       a pipeline that held it still does, which lets a holder move its own instance without a
   *       newcomer's disagreement switching the server off.
   * </ul>
   *
   * <p>Pinned against the establishedRule block of claim_rule_vectors.json.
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
    if (!isManual(info)) {
      String env = ClaimParticipants.connectorEnv(info);
      // A claim whose last holder left still resolves its instance until it is taken over or
      // expires, so it keeps the env those holders agreed on.
      if (env == null
          && info.hasInstance()
          && ClaimParticipants.claimants(info).isEmpty()
          && previous != null
          && Objects.equals(instanceOf(previous), instanceOf(info))) {
        env = envOf(previous);
      }
      setEnv(info, env);
    }
    // A holder carries an established claim to a new instance only from an active claim. A
    // withdrawn claim lists its recipe and any recipe that used no
    // instance; neither held a resolving instance, so claiming one from there starts over.
    boolean continuing =
        previous != null
            && (Objects.equals(instanceOf(previous), instanceOf(info))
                || (previous.getState() == DataPlatformConnectionClaimState.ACTIVE
                    && !Collections.disjoint(
                        ClaimParticipants.claimants(previous), ClaimParticipants.claimants(info))));
    // Nobody held a retired claim when this dispute started, so the newcomer's lineage works
    // without it: a recipe that returns to the old instance must not move that lineage.
    boolean disputedWhileRetired =
        previous != null
            && previous.getState() == DataPlatformConnectionClaimState.RETIRED
            && ClaimParticipants.disagreeing(previous).isEmpty();
    info.setEstablished(
        ClaimParticipants.disagreeing(info).isEmpty()
            || (continuing
                && !disputedWhileRetired
                && Boolean.TRUE.equals(previous.isEstablished())));
    return info;
  }

  private static final DataPlatformConnectionClaimOrigin CONNECTOR =
      DataPlatformConnectionClaimOrigin.CONNECTOR;

  /** Whether an operator stated the claim: it outranks what every recipe reports. */
  private static boolean isManual(@Nonnull DataPlatformConnectionInfo info) {
    return info.getOrigin() == DataPlatformConnectionClaimOrigin.MANUAL;
  }

  /** What a connector run that reaches {@code intent}'s connection does to its claim. */
  @Nonnull
  public static ClaimPlan planConnectorClaim(
      @Nonnull ClaimIntent intent,
      @Nullable DataPlatformConnectionInfo existing,
      @Nonnull ClaimReporter reporter) {
    if (existing != null && existing.hasAliasOf()) {
      // An alias belongs to whoever made it: a recipe neither joins nor withdraws it. One with no
      // instance has nothing to disagree with, since an alias stores no instance of its own.
      return intent.instance() == null
          ? ClaimPlan.of(ClaimTransition.NOTHING)
          : rejected(isAnAlias(existing));
    }
    if (intent.instance() == null) {
      return planWithoutInstance(intent, existing, reporter);
    }
    if (existing == null) {
      return plan(ClaimTransition.CREATE, null, connectorClaim(intent, null, reporter));
    }
    boolean sameInstance = Objects.equals(instanceOf(existing), intent.instance());
    if (!sameInstance && !mayMove(existing, reporter.pipeline())) {
      return planDisagreement(intent, existing, reporter);
    }
    return planJoinOrMove(intent, existing, reporter, sameInstance);
  }

  /** The connector claim this pipeline would write, joined to {@code existing} if there is one. */
  private static DataPlatformConnectionInfo connectorClaim(
      @Nonnull ClaimIntent intent,
      @Nullable DataPlatformConnectionInfo existing,
      @Nonnull ClaimReporter reporter) {
    return claimFor(
        intent,
        existing,
        withParticipant(existing, intent, reporter),
        CONNECTOR,
        null,
        DataPlatformConnectionClaimState.ACTIVE);
  }

  /** This pipeline presents another instance than a claim it may not replace. */
  private static ClaimPlan planDisagreement(
      @Nonnull ClaimIntent intent,
      @Nonnull DataPlatformConnectionInfo existing,
      @Nonnull ClaimReporter reporter) {
    if (!isManual(existing)) {
      // Another recipe claims this server for another instance. This pipeline is listed as
      // disagreeing. An established claim keeps resolving, since consumers already use its
      // instance; one that never resolved stays off until the recipes agree.
      return plan(ClaimTransition.CONFLICT, existing, listedAs(existing, intent, reporter));
    }
    // What the operator stated stands. The recipe is listed with what it uses, so an operator sees
    // who disagrees, and removing the manual claim goes by what each recipe last reported.
    return plan(
        ClaimTransition.REJECTED,
        existing,
        listedAs(existing, intent, reporter),
        List.of(
            new ClaimNotice(
                ClaimNotice.Kind.REJECTED,
                String.format(
                    "%s: already claimed for %s (%s); this recipe claims %s",
                    intent.namespace(),
                    describe(instanceOf(existing)),
                    existing.getOrigin(),
                    describe(intent.instance())))));
  }

  /** This pipeline joins the claim on its instance, or moves a claim it alone holds. */
  private static ClaimPlan planJoinOrMove(
      @Nonnull ClaimIntent intent,
      @Nonnull DataPlatformConnectionInfo existing,
      @Nonnull ClaimReporter reporter,
      boolean sameInstance) {
    DataPlatformConnectionInfo desired = connectorClaim(intent, existing, reporter);
    List<ClaimNotice> notices = new ArrayList<>();
    // Resolving is unchanged by a second server: consumers get the instance both recipes emit.
    // The recipes' own tables already collide under it, which only they can fix.
    String sharedInstance = anotherServerOnTheInstance(intent, desired, reporter.pipeline());
    if (sharedInstance != null) {
      notices.add(new ClaimNotice(ClaimNotice.Kind.SHARED_INSTANCE, sharedInstance));
    }
    String env = envOf(existing);
    if (isManual(existing)) {
      if (!Objects.equals(intent.env(), env)) {
        notices.add(
            new ClaimNotice(
                ClaimNotice.Kind.OUTRANKED,
                String.format(
                    "%s: %s claim for %s has env %s; this recipe uses env %s",
                    intent.namespace(),
                    existing.getOrigin(),
                    describe(instanceOf(existing)),
                    describeEnv(env),
                    describeEnv(intent.env()))));
      }
    } else if (!Objects.equals(envOf(desired), intent.env())) {
      notices.add(
          new ClaimNotice(
              ClaimNotice.Kind.ENV_CONFLICT,
              String.format(
                  "%s: env cleared; this recipe uses %s",
                  intent.namespace(), describeEnv(intent.env()))));
    }
    return plan(
        sameInstance ? ClaimTransition.JOIN : ClaimTransition.MOVE, existing, desired, notices);
  }

  /**
   * What a manual claim of {@code intent}'s connection does. The pipelines on a claim it replaces
   * are kept, with what they reported: those that use the instance hold it and the others disagree,
   * so the claim can be handed back to them. A manual claim is only replaced after it is removed.
   */
  @Nonnull
  public static ClaimPlan planManualClaim(
      @Nonnull ClaimIntent intent, @Nullable DataPlatformConnectionInfo existing) {
    if (existing != null && existing.hasAliasOf()) {
      return rejected(isAnAlias(existing));
    }
    Urn instance = intent.instance();
    String env = intent.env();
    if (existing != null
        && isManual(existing)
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
            existing,
            existing == null ? List.of() : existing.getParticipants(),
            DataPlatformConnectionClaimOrigin.MANUAL,
            env,
            DataPlatformConnectionClaimState.ACTIVE);
    if (existing == null) {
      return plan(ClaimTransition.CREATE, null, desired);
    }
    return plan(same ? ClaimTransition.JOIN : ClaimTransition.MOVE, existing, desired);
  }

  /**
   * Removes a manual claim. With recipes holding it, it is handed back in place: only the origin
   * changes, so the recipes' claim, those that disagree and the server each read are kept, and
   * {@code established} is settled as for any write. When no recipe holds it but those on it all
   * use one other instance, the claim becomes theirs. Otherwise there is nobody to hand it to, and
   * a manual claim would block every recipe, so it is withdrawn. So is one that says no instance:
   * recipes without an instance only ever hold a withdrawn claim.
   */
  @Nonnull
  public static ClaimPlan planUnclaim(@Nullable DataPlatformConnectionInfo existing) {
    if (existing == null) {
      return rejected("the connection has no claim");
    }
    if (existing.hasAliasOf()) {
      return rejected(isAnAlias(existing));
    }
    if (!isManual(existing)) {
      List<String> holders = ClaimParticipants.claimants(existing);
      return rejected(
          String.format(
              "%s is claimed by %s, not manually; release a pipeline to take it off",
              existing.getConnectionNamespace(),
              holders.isEmpty() ? existing.getOrigin().name() : String.join(", ", holders)));
    }
    if (!existing.hasInstance() || ClaimParticipants.claimants(existing).isEmpty()) {
      DataPlatformConnectionInfo handedOver = handedOver(existing);
      if (handedOver != null) {
        return plan(ClaimTransition.MOVE, existing, handedOver);
      }
      // It resolves like no claim and the next recipe's run takes it over. Writing that, rather
      // than deleting, keeps it a versioned write: a recipe that joins meanwhile forces a retry
      // instead of being lost. Recipes that disagree stay listed, so the recipe that takes it over
      // meets their dispute.
      DataPlatformConnectionInfo withdrawn = copy(existing);
      withdrawn.removeInstance();
      withdrawn.setState(DataPlatformConnectionClaimState.WITHDRAWN);
      withdrawn.setOrigin(CONNECTOR);
      return plan(ClaimTransition.WITHDRAW, existing, settle(existing, withdrawn));
    }
    DataPlatformConnectionInfo handedBack = copy(existing);
    handedBack.setOrigin(CONNECTOR);
    return plan(ClaimTransition.JOIN, existing, settle(existing, handedBack));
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
          targetInfo.getConnectionNamespace()
              + " is itself an alias; name the server it stands for instead");
    }
    if (existing != null && !existing.hasAliasOf() && !isVacant(existing)) {
      List<String> holders = ClaimParticipants.claimants(existing);
      return rejected(
          String.format(
              "%s is claimed in its own right, for %s by %s; an alias cannot replace it",
              namespace,
              describe(instanceOf(existing)),
              holders.isEmpty() ? existing.getOrigin().name() : String.join(", ", holders)));
    }
    if (existing != null && target.equals(existing.getAliasOf())) {
      return new ClaimPlan(ClaimTransition.NOTHING, null, true, List.of(), false);
    }
    DataPlatformConnectionInfo alias =
        new DataPlatformConnectionInfo()
            .setPlatform(platform)
            .setConnectionNamespace(namespace)
            .setOrigin(DataPlatformConnectionClaimOrigin.MANUAL)
            .setState(DataPlatformConnectionClaimState.ACTIVE)
            .setParticipants(new DataPlatformConnectionParticipantArray())
            .setNormalizerVersion(ConnectionKeys.NORMALIZER_VERSION)
            .setAliasOf(target);
    return plan(existing == null ? ClaimTransition.CREATE : ClaimTransition.MOVE, existing, alias);
  }

  /**
   * Why a claim on an alias's address is refused. It does not name the alias's target, which the
   * caller may not be allowed to read.
   */
  @Nonnull
  private static String isAnAlias(@Nonnull DataPlatformConnectionInfo existing) {
    return existing.getConnectionNamespace()
        + " is an alias of another address; remove the alias to change it";
  }

  /**
   * A claim no recipe is on and no operator pinned: what a removed alias, an unclaimed manual claim
   * or a server whose last recipe left leaves. An alias may take it as a recipe could; consumers
   * that still resolved a retired claim's instance get the target's instead.
   */
  private static boolean isVacant(@Nonnull DataPlatformConnectionInfo existing) {
    return existing.getParticipants().isEmpty()
        && existing.getState() != DataPlatformConnectionClaimState.ACTIVE;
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
    withdrawn.setState(DataPlatformConnectionClaimState.WITHDRAWN);
    withdrawn.setOrigin(CONNECTOR);
    withdrawn.setParticipants(new DataPlatformConnectionParticipantArray());
    return plan(ClaimTransition.WITHDRAW, existing, settle(existing, withdrawn));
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
    return ClaimPlan.writing(retiring ? ClaimTransition.RETIRE : ClaimTransition.RELEASE, released);
  }

  /**
   * As {@link #planRelease}, for a pipeline an operator says is gone. When nobody holds the claim
   * then and the recipes left all use one other instance, it becomes theirs: the operator has just
   * settled who was wrong. A run's own release does not do this, since it may miss a server once.
   */
  @Nonnull
  public static ClaimPlan planOperatorRelease(
      @Nullable DataPlatformConnectionInfo existing, @Nonnull String pipeline) {
    ClaimPlan release = planRelease(existing, pipeline, null);
    if (release.transition() != ClaimTransition.RETIRE) {
      return release;
    }
    DataPlatformConnectionInfo handedOver = handedOver(release.write());
    return handedOver == null ? release : ClaimPlan.writing(ClaimTransition.MOVE, handedOver);
  }

  /**
   * A claim nobody holds, given to the recipes on it when they all use one instance; null when they
   * do not agree on one.
   */
  @Nullable
  private static DataPlatformConnectionInfo handedOver(@Nonnull DataPlatformConnectionInfo unheld) {
    Urn theirs = ClaimParticipants.sharedInstance(unheld);
    if (theirs == null) {
      return null;
    }
    DataPlatformConnectionInfo claim = copy(unheld);
    claim.setInstance(theirs);
    claim.setOrigin(CONNECTOR);
    claim.setState(DataPlatformConnectionClaimState.ACTIVE);
    return settle(unheld, claim);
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
    // A manual claim stays active when the connectors that confirmed it move on: a recipe can take
    // over a retired claim, which would undo a decision made by hand.
    if (ClaimParticipants.claimants(released).isEmpty()
        && !isManual(existing)
        && released.getState() == DataPlatformConnectionClaimState.ACTIVE) {
      // A claim with no instance has nothing left to resolve once nobody presents it.
      released.setState(
          released.hasInstance()
              ? DataPlatformConnectionClaimState.RETIRED
              : DataPlatformConnectionClaimState.WITHDRAWN);
    }
    return settle(existing, released);
  }

  private static ClaimPlan rejected(@Nonnull String reason) {
    return ClaimPlan.rejected(reason);
  }

  /**
   * For an address this run reaches without a platform instance. No instance is a choice too, so
   * the pipeline is always listed. On an address nobody claimed, that makes a withdrawn claim: it
   * resolves like no claim, and a recipe that later claims an instance meets the disagreement
   * instead of moving lineage that works without one. When the pipeline is the only one that holds
   * the claim, it is withdrawn: consumers stop resolving the old instance, and any recipe may claim
   * the address. On any other claim the pipeline is listed as disagreeing. A connector claim others
   * hold then keeps resolving only if it is established; a retired one is off, but keeps its
   * instance, so it resolves again once this pipeline is released.
   */
  @Nonnull
  private static ClaimPlan planWithoutInstance(
      @Nonnull ClaimIntent intent,
      @Nullable DataPlatformConnectionInfo existing,
      @Nonnull ClaimReporter reporter) {
    boolean withdrawing = existing != null && existing.hasInstance();
    if (withdrawing && (isManual(existing) || !isHeldOnlyBy(existing, reporter.pipeline()))) {
      return plan(ClaimTransition.CONFLICT, existing, listedAs(existing, intent, reporter));
    }
    // Every pipeline that uses no instance is listed on the claim that says so, so a recipe that
    // later takes it over lists them as disagreeing instead of forgetting them.
    DataPlatformConnectionInfo desired =
        claimFor(
            intent,
            existing,
            withParticipant(existing, intent, reporter),
            CONNECTOR,
            null,
            existing == null || withdrawing
                ? DataPlatformConnectionClaimState.WITHDRAWN
                : existing.getState());
    return plan(withdrawing ? ClaimTransition.WITHDRAW : ClaimTransition.AGREE, existing, desired);
  }

  @Nonnull
  private static ClaimPlan plan(
      @Nonnull ClaimTransition transition,
      @Nullable DataPlatformConnectionInfo existing,
      @Nonnull DataPlatformConnectionInfo desired) {
    return plan(transition, existing, desired, List.of());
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
      @Nonnull List<ClaimNotice> notices) {
    DataPlatformConnectionInfo write =
        desired != null && (existing == null || !sameClaim(desired, existing)) ? desired : null;
    DataPlatformConnectionInfo kept = write != null ? write : existing;
    List<ClaimNotice> all = new ArrayList<>(notices);
    String dispute = kept == null ? null : ClaimParticipants.describeDispute(kept);
    if (dispute != null) {
      all.add(
          new ClaimNotice(
              ClaimNotice.Kind.CONFLICTED, kept.getConnectionNamespace() + ": " + dispute));
    }
    return new ClaimPlan(transition, write, desired != null && write == null, all);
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
   * The participants once this pipeline reports {@code intent}; a run that could not read its
   * server keeps the one it reported before, so a later split is still seen.
   */
  @Nonnull
  private static List<DataPlatformConnectionParticipant> withParticipant(
      @Nullable DataPlatformConnectionInfo existing,
      @Nonnull ClaimIntent intent,
      @Nonnull ClaimReporter reporter) {
    List<DataPlatformConnectionParticipant> participants = new ArrayList<>();
    List<String> fingerprints = intent.fingerprints().stream().sorted().distinct().toList();
    if (existing != null) {
      for (DataPlatformConnectionParticipant p : existing.getParticipants()) {
        if (!p.getPipeline().equals(reporter.pipeline())) {
          participants.add(copy(p));
        } else if (fingerprints.isEmpty()) {
          fingerprints = List.copyOf(p.getFingerprints());
        }
      }
    }
    DataPlatformConnectionParticipant participant =
        new DataPlatformConnectionParticipant()
            .setPipeline(reporter.pipeline())
            .setFingerprints(new StringArray(fingerprints))
            .setReportedBy(reporter.actor())
            .setLastReportedAt(reporter.day());
    if (intent.instance() != null) {
      participant.setInstance(intent.instance());
    }
    if (intent.env() != null) {
      participant.setEnv(intent.env());
    }
    participants.add(participant);
    return participants;
  }

  /**
   * The settled claim that says {@code intent}'s instance with these participants. Re-confirming a
   * claim never lowers its precedence: a manual claim a connector agrees with stays a manual claim,
   * with the env stated with it.
   */
  @Nonnull
  private static DataPlatformConnectionInfo claimFor(
      @Nonnull ClaimIntent intent,
      @Nullable DataPlatformConnectionInfo existing,
      @Nonnull List<DataPlatformConnectionParticipant> participants,
      @Nonnull DataPlatformConnectionClaimOrigin origin,
      @Nullable String manualEnv,
      @Nonnull DataPlatformConnectionClaimState state) {
    String env = manualEnv;
    if (origin == CONNECTOR
        && existing != null
        && isManual(existing)
        && Objects.equals(instanceOf(existing), intent.instance())) {
      origin = existing.getOrigin();
      env = envOf(existing);
    }
    DataPlatformConnectionInfo info =
        new DataPlatformConnectionInfo()
            .setPlatform(intent.platform())
            .setConnectionNamespace(intent.namespace())
            .setParticipants(new DataPlatformConnectionParticipantArray(participants))
            .setOrigin(origin)
            .setState(state)
            .setNormalizerVersion(ConnectionKeys.NORMALIZER_VERSION);
    if (intent.instance() != null) {
      info.setInstance(intent.instance());
    }
    setEnv(info, env);
    return settle(existing, info);
  }

  /**
   * The stored claim with this pipeline reporting {@code intent}; what the claim says is unchanged.
   * The participant records the server this pipeline read, so a different server behind the same
   * address is told apart from the same server under another name.
   */
  @Nonnull
  private static DataPlatformConnectionInfo listedAs(
      @Nonnull DataPlatformConnectionInfo existing,
      @Nonnull ClaimIntent intent,
      @Nonnull ClaimReporter reporter) {
    DataPlatformConnectionInfo listed = copy(existing);
    listed.setParticipants(
        new DataPlatformConnectionParticipantArray(withParticipant(existing, intent, reporter)));
    return settle(existing, listed);
  }

  /**
   * Whether this pipeline's run may change the instance of the stored claim: never a manual one,
   * any that is no longer active, and an active one only as the sole pipeline presenting it.
   */
  private static boolean mayMove(
      @Nonnull DataPlatformConnectionInfo existing, @Nonnull String pipeline) {
    return !isManual(existing)
        && (existing.getState() != DataPlatformConnectionClaimState.ACTIVE
            || isOnlyClaimant(existing, pipeline));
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

  private static boolean isHeldOnlyBy(
      @Nonnull DataPlatformConnectionInfo info, @Nonnull String pipeline) {
    return ClaimParticipants.claimants(info).equals(List.of(pipeline));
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
