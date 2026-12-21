package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.UNVERSIONED_ASPECT_VERSION;

import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.upgrade.DataHubUpgradeResultConditionalPersist;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.metadata.context.OperationContext;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Decides and writes connection claims. Clients report what a run observed; this service runs the
 * {@link ClaimPlanner} on the stored claim and writes the result with {@code If-Version-Match},
 * deciding again when another writer got in first. It writes as the system and keeps the caller in
 * the audit stamp: only the system may store a claim, so no client can write one the planner would
 * not.
 */
@Slf4j
@RequiredArgsConstructor
public class PlatformInstanceClaimService {

  static final int MAX_ATTEMPTS = 3;
  private static final String CLAIMS_METRIC = "datahub.platform_instance.claims";
  private static final String RELEASES_METRIC = "datahub.platform_instance.releases";

  @Nonnull private final OperationContext systemContext;
  @Nonnull private final EntityService<?> entityService;
  @Nonnull private final ConnectionClaimStore claimStore;

  /**
   * Whether a namespace is in the form the server's normalizer gives for its platform. A client
   * whose normalizer drifted would otherwise write a claim under a key no consumer computes.
   */
  @Nonnull private final BiPredicate<Urn, String> isCanonical;

  /** The outcome of one versioned write, and the claim as it stands after it. */
  private record Written(
      @Nonnull ClaimPlan plan, boolean written, @Nullable DataPlatformConnectionInfo claim) {}

  /** The caller may not write the claim as it now stands; the message says why when known. */
  private static final class NotAllowed extends Exception {
    NotAllowed(@Nullable String reason) {
      super(reason);
    }
  }

  /** Whether the caller may write the claim as one attempt read it. */
  @FunctionalInterface
  private interface Permission {
    void check(@Nullable DataPlatformConnectionInfo existing) throws NotAllowed;
  }

  private static void require(boolean allowed) throws NotAllowed {
    if (!allowed) {
      throw new NotAllowed(null);
    }
  }

  /** A planned write GMS did not store; the plan's warnings still belong in the outcome. */
  private static final class WriteFailed extends Exception {
    private final transient ClaimPlan plan;

    WriteFailed(@Nonnull ClaimPlan plan, @Nonnull Exception cause) {
      super(cause.getMessage(), cause);
      this.plan = plan;
    }

    /** What the client is told; the cause stays in the GMS log, since it can name storage. */
    @Nonnull
    String reason() {
      return getCause() instanceof ValidationException
              && DataHubUpgradeResultConditionalPersist.isOptimisticLockConflict(
                  (ValidationException) getCause())
          ? "The claim kept changing while it was written; the next run will try again."
          : NOT_WRITTEN;
    }
  }

  private static final String NOT_WRITTEN =
      "The server could not write the claim; its log has the cause.";
  private static final String NOT_LISTED =
      "The server could not list the claims, so none was released; its log has the cause.";
  private static final String NOT_RELEASED =
      "The claim could not be released; the server's log has the cause.";

  /** Collects what a run's releases did. */
  private record Releases(
      List<ClaimRelease> released,
      List<ClaimRelease> retired,
      List<ClaimRelease> failed,
      List<ClaimRelease> unauthorized) {
    Releases() {
      this(new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
    }

    /**
     * What the caller is told. The candidates are listed as the system, and any caller may name any
     * pipeline, so a connection the caller may not read is left out whatever its release did: even
     * a count would tell them it exists.
     */
    private Releases readableBy(
        @Nonnull OperationContext caller, @Nonnull ClaimAuthorizer authorizer) {
      Releases readable = new Releases();
      Predicate<ClaimRelease> mayRead =
          release -> authorizer.mayRead(caller, UrnUtils.getUrn(release.urn()));
      released.stream().filter(mayRead).forEach(readable.released::add);
      retired.stream().filter(mayRead).forEach(readable.retired::add);
      failed.stream().filter(mayRead).forEach(readable.failed::add);
      unauthorized.stream().filter(mayRead).forEach(readable.unauthorized::add);
      return readable;
    }
  }

  /**
   * The claims and status of a batch of connections, read in one call. Each claim is used once, by
   * the first attempt of the write that follows; a retry after a version conflict reads it again.
   */
  private final class Prefetched {
    private final Set<Urn> loaded = new HashSet<>();
    private final Map<Urn, EnvelopedAspect> claims = new HashMap<>();
    private final Set<Urn> removed = new HashSet<>();

    Prefetched load(@Nonnull Collection<Urn> urns) throws Exception {
      Set<Urn> missing = new HashSet<>(urns);
      missing.removeAll(loaded);
      if (missing.isEmpty()) {
        return this;
      }
      Map<Urn, List<EnvelopedAspect>> found =
          entityService.getLatestEnvelopedAspects(
              systemContext,
              missing,
              Set.of(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME, STATUS_ASPECT_NAME),
              false);
      found.forEach(
          (urn, aspects) -> {
            for (EnvelopedAspect aspect : aspects) {
              if (DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME.equals(aspect.getName())) {
                claims.put(urn, aspect);
              } else if (STATUS_ASPECT_NAME.equals(aspect.getName())
                  && aspect.getValue() != null
                  && Boolean.TRUE.equals(new Status(aspect.getValue().data()).isRemoved())) {
                removed.add(urn);
              }
            }
          });
      loaded.addAll(missing);
      return this;
    }

    @Nullable
    DataPlatformConnectionInfo peek(@Nonnull Urn urn) throws Exception {
      return claimOf(loaded.contains(urn) ? claims.get(urn) : readEnvelope(urn));
    }

    @Nullable
    EnvelopedAspect take(@Nonnull Urn urn) throws Exception {
      return loaded.remove(urn) ? claims.remove(urn) : readEnvelope(urn);
    }

    boolean isRemoved(@Nonnull Urn urn) {
      return loaded.contains(urn)
          ? removed.contains(urn)
          : PlatformInstanceClaimService.this.isRemoved(urn);
    }
  }

  /**
   * Records what one run of {@code pipeline} observed. Each claim is decided and written on its
   * own; one that fails does not stop the rest. Claims the pipeline no longer presents are then
   * released, but only when {@code complete} and every claim was written: after a partial read or a
   * failed write a claim the run still presents could look abandoned.
   *
   * @param platforms the platforms whose claims a complete run may release; null releases on the
   *     platforms the run presented, or on every platform when it presented nothing
   * @param clientNormalizerVersion the key rules the client built its namespaces with, so a
   *     rejected namespace says which side to upgrade
   * @throws InvalidClaimRequest when the report has no pipeline name or is too large
   */
  @Nonnull
  public RunResult reportRun(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull String pipeline,
      @Nonnull List<ClaimIntent> claims,
      boolean complete,
      @Nullable Set<Urn> platforms,
      @Nullable Integer clientNormalizerVersion) {
    ClaimLimits.required("pipeline name", pipeline);
    ClaimLimits.atMost(ClaimLimits.MAX_CLAIMS, "claims", claims);
    ClaimLimits.atMost(ClaimLimits.MAX_PLATFORMS, "platforms", platforms);
    Map<Urn, ClaimIntent> unique = new LinkedHashMap<>();
    claims.forEach(claim -> unique.putIfAbsent(claim.connectionUrn(), claim));
    List<ClaimOutcome> outcomes = new ArrayList<>();
    Releases releases = new Releases();
    Prefetched reads = prefetch(unique.keySet());
    boolean everyClaimWritten = true;
    for (ClaimIntent claim : unique.values()) {
      ClaimOutcome outcome =
          claimOne(caller, authorizer, pipeline, claim, clientNormalizerVersion, reads);
      outcomes.add(outcome);
      // A claim the run could not record leaves its claim set unknown: one it still presents
      // could look abandoned. A soft-deleted connection is not among them: the run presented it,
      // so the release sweep leaves it alone.
      switch (outcome.status()) {
        case FAILED, UNAUTHORIZED, REJECTED_KEY -> everyClaimWritten = false;
        default -> {}
      }
    }
    String notReleased = null;
    if (!complete) {
      notReleased = "The run could not read every connection, so no claim was released.";
    } else if (!everyClaimWritten) {
      notReleased = "A claim could not be written, so no claim was released.";
    } else {
      Set<Urn> scope =
          platforms != null
              ? platforms
              : unique.isEmpty()
                  ? null
                  : unique.values().stream().map(ClaimIntent::platform).collect(Collectors.toSet());
      List<ConnectionClaim> stored = listClaims();
      if (stored == null) {
        notReleased = NOT_LISTED;
      } else {
        releaseUnpresented(caller, authorizer, pipeline, stored, unique.keySet(), scope, releases);
      }
    }
    count(outcomes, releases);
    Releases visible = releases.readableBy(caller, authorizer);
    return new RunResult(
        outcomes,
        visible.released(),
        visible.retired(),
        visible.failed(),
        visible.unauthorized(),
        notReleased);
  }

  /** Writes a manual claim, as {@link ClaimPlanner#planManualClaim} decides. */
  @Nonnull
  public ClaimChange claimManually(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull ClaimIntent intent) {
    if (!isKeyed(intent)) {
      return ClaimChange.refused(intent.namespace(), ClaimStatus.REJECTED_KEY, null);
    }
    Urn urn = intent.connectionUrn();
    return guarded(
        caller,
        authorizer,
        urn,
        intent.namespace(),
        "claim manually",
        () -> {
          // A manual claim outranks every recipe, so it is an operator's decision, not an ingestion
          // token's.
          Prefetched reads = new Prefetched();
          if (!authorizer.mayManage(caller)
              || !authorizer.mayUpdate(caller, urn, reads.peek(urn) != null)) {
            throw new NotAllowed(null);
          }
          if (reads.isRemoved(urn)) {
            return ClaimChange.refused(intent.namespace(), ClaimStatus.DELETED, null);
          }
          return change(
              intent.namespace(),
              urn,
              write(
                  caller,
                  reads,
                  urn,
                  existing -> require(authorizer.mayUpdate(caller, urn, existing != null)),
                  existing -> ClaimPlanner.planManualClaim(intent, existing)));
        });
  }

  /**
   * Hands a manual claim back to the recipes that ingest the connection, or withdraws it when they
   * agree on no instance, as {@link ClaimPlanner#planUnclaim} decides.
   */
  @Nonnull
  public ClaimChange unclaim(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull Urn connection) {
    return changeStored(caller, authorizer, connection, "unclaim", ClaimPlanner::planUnclaim);
  }

  /** An operator's change to a claim that already exists, named by its connection. */
  @Nonnull
  private ClaimChange changeStored(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull Urn connection,
      @Nonnull String action,
      @Nonnull Function<DataPlatformConnectionInfo, ClaimPlan> decide) {
    return guarded(
        caller,
        authorizer,
        connection,
        connection.getId(),
        action,
        () -> {
          if (!authorizer.mayManage(caller) || !authorizer.mayUpdate(caller, connection, true)) {
            throw new NotAllowed(null);
          }
          return change(
              connection.getId(),
              connection,
              write(caller, new Prefetched(), connection, existing -> {}, decide));
        });
  }

  @Nonnull
  private ClaimChange change(
      @Nonnull String namespace, @Nonnull Urn urn, @Nonnull Written written) {
    DataPlatformConnectionInfo info = written.claim();
    ConnectionClaim claim = null;
    if (info != null) {
      // An alias says nothing by itself: it is shown with what its target resolves to.
      claim = info.hasAliasOf() ? claimStore.load(urn) : ConnectionClaim.of(urn, info);
    }
    return new ClaimChange(ClaimOutcome.of(namespace, written.plan(), written.written()), claim);
  }

  @Nonnull
  private ClaimOutcome claimOne(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull String pipeline,
      @Nonnull ClaimIntent claim,
      @Nullable Integer clientNormalizerVersion,
      @Nonnull Prefetched reads) {
    Urn urn = claim.connectionUrn();
    if (!isKeyed(claim)) {
      return ClaimOutcome.refused(
          claim.namespace(), ClaimStatus.REJECTED_KEY, rejectedKey(clientNormalizerVersion));
    }
    ClaimReporter reporter = ClaimReporter.of(pipeline, caller.getAuditStamp());
    return guarded(
            caller,
            authorizer,
            urn,
            claim.namespace(),
            "claim",
            () -> {
              // Authorized first: telling a caller who may not update it that the connection is
              // soft-deleted would reveal that it exists.
              if (!authorizer.mayUpdate(caller, urn, reads.peek(urn) != null)) {
                throw new NotAllowed(null);
              }
              // A soft-deleted claim drops out of the registry, but writing the claim does not
              // touch
              // its status, so the write would look accepted while the connection no longer
              // resolves.
              if (reads.isRemoved(urn)) {
                return ClaimChange.refused(claim.namespace(), ClaimStatus.DELETED, null);
              }
              Written written =
                  write(
                      caller,
                      reads,
                      urn,
                      existing -> {
                        require(authorizer.mayUpdate(caller, urn, existing != null));
                        requireMayActFor(caller, authorizer, existing, pipeline);
                      },
                      existing -> ClaimPlanner.planConnectorClaim(claim, existing, reporter));
              return change(claim.namespace(), urn, written);
            })
        .outcome();
  }

  /**
   * Counts each claim by status and each release by result, so an operator sees from GMS alone how
   * many runs are refused, fail or retire claims, without reading every run report.
   */
  private void count(@Nonnull List<ClaimOutcome> outcomes, @Nonnull Releases releases) {
    systemContext
        .getMetricUtils()
        .ifPresent(
            metrics -> {
              outcomes.forEach(
                  outcome ->
                      metrics.incrementMicrometer(
                          CLAIMS_METRIC, 1, "status", outcome.status().name()));
              Map.of(
                      "RELEASED", releases.released(),
                      "RETIRED", releases.retired(),
                      "FAILED", releases.failed(),
                      "UNAUTHORIZED", releases.unauthorized())
                  .forEach(
                      (status, released) -> {
                        if (!released.isEmpty()) {
                          metrics.incrementMicrometer(
                              RELEASES_METRIC, released.size(), "status", status);
                        }
                      });
            });
  }

  @FunctionalInterface
  private interface ClaimWrite {
    ClaimChange run() throws Exception;
  }

  /**
   * Runs one claim write and turns its failure into an outcome: a refused authorization, a write
   * that kept failing, or any other error, whose detail stays in the log. What the claim says is
   * left out for a caller who may write the connection but not read it.
   */
  @Nonnull
  private static ClaimChange guarded(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull Urn urn,
      @Nonnull String namespace,
      @Nonnull String action,
      @Nonnull ClaimWrite write) {
    ClaimChange change;
    try {
      change = write.run();
    } catch (NotAllowed e) {
      // The reason says a pipeline is on the claim, which only a reader may know.
      return ClaimChange.refused(
          namespace,
          ClaimStatus.UNAUTHORIZED,
          authorizer.mayRead(caller, urn) ? e.getMessage() : null);
    } catch (WriteFailed e) {
      log.warn("Failed to {} {}", action, namespace, e);
      change = new ClaimChange(ClaimOutcome.failed(namespace, e.plan, e.reason()), null);
    } catch (Exception e) {
      log.warn("Failed to {} {}", action, namespace, e);
      return ClaimChange.refused(namespace, ClaimStatus.FAILED, NOT_WRITTEN);
    }
    boolean revealsNothing = change.claim() == null && change.outcome().notices().isEmpty();
    if (!revealsNothing && !authorizer.mayRead(caller, urn)) {
      return new ClaimChange(change.outcome().withoutDetail(), null);
    }
    ConnectionClaim claim = change.claim();
    return claim == null
            || claim.requiredReads().stream().allMatch(read -> authorizer.mayRead(caller, read))
        ? change
        : new ClaimChange(change.outcome(), null);
  }

  /**
   * Makes {@code namespace} an alias of the claim {@code target}, as {@link ClaimPlanner#planAlias}
   * decides. The target is read once to check it; a target changed or removed afterwards leaves the
   * alias resolving to nothing until it is claimed again, as the registry cache already handles.
   */
  @Nonnull
  public ClaimChange addAlias(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull Urn platform,
      @Nonnull String namespace,
      @Nonnull Urn target) {
    ClaimIntent address = new ClaimIntent(platform, namespace, null, null, List.of());
    if (!isKeyed(address)) {
      return ClaimChange.refused(namespace, ClaimStatus.REJECTED_KEY, null);
    }
    Urn urn = address.connectionUrn();
    return guarded(
        caller,
        authorizer,
        urn,
        namespace,
        "add an alias",
        () -> {
          Prefetched reads = new Prefetched();
          if (!authorizer.mayManage(caller)
              || !authorizer.mayUpdate(caller, urn, reads.peek(urn) != null)) {
            throw new NotAllowed(null);
          }
          // A target the caller may not see is treated as unclaimed, so the answer tells them
          // nothing about it: neither that it exists nor its address.
          boolean targetVisible = authorizer.mayRead(caller, target);
          if (reads.isRemoved(urn) || (targetVisible && reads.isRemoved(target))) {
            return ClaimChange.refused(namespace, ClaimStatus.DELETED, null);
          }
          DataPlatformConnectionInfo targetInfo = targetVisible ? reads.peek(target) : null;
          return change(
              namespace,
              urn,
              write(
                  caller,
                  reads,
                  urn,
                  existing -> require(authorizer.mayUpdate(caller, urn, existing != null)),
                  existing ->
                      ClaimPlanner.planAlias(
                          platform, namespace, urn, target, targetInfo, existing)));
        });
  }

  /** Removes an alias, as {@link ClaimPlanner#planRemoveAlias} decides. */
  @Nonnull
  public ClaimChange removeAlias(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull Urn connection) {
    return changeStored(
        caller, authorizer, connection, "remove an alias", ClaimPlanner::planRemoveAlias);
  }

  /**
   * Takes {@code pipeline} off claims for good, as its own run would when it stops presenting them:
   * for a recipe that was deleted without a last run, which would otherwise hold its claims, or
   * keep a dispute open, forever. A claim it alone held goes to the recipes that disagreed with it,
   * when they agree among themselves.
   *
   * @param connections the claims to take it off; null takes it off every claim that lists it
   * @param dryRun plan each release and report it without writing anything
   * @throws InvalidClaimRequest when the pipeline has no name or too many claims are named
   */
  @Nonnull
  public RunResult releasePipeline(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull String pipeline,
      @Nullable List<Urn> connections,
      boolean dryRun) {
    ClaimLimits.required("pipeline name", pipeline);
    ClaimLimits.atMost(ClaimLimits.MAX_CLAIMS, "connections", connections);
    Releases releases = new Releases();
    List<Urn> targets =
        connections != null
            ? connections
            : claimStore.load().stream()
                .filter(claim -> claim.isListing(pipeline))
                .map(ConnectionClaim::getUrn)
                .toList();
    List<Urn> distinct = List.copyOf(new LinkedHashSet<>(targets));
    Prefetched reads = prefetch(distinct);
    for (Urn urn : distinct) {
      if (!authorizer.mayUpdate(caller, urn, true)) {
        releases.unauthorized().add(new ClaimRelease(urn.toString(), null, null));
        continue;
      }
      release(
          caller,
          authorizer,
          urn,
          pipeline,
          existing -> ClaimPlanner.planOperatorRelease(existing, pipeline),
          releases,
          reads,
          dryRun);
    }
    Releases visible = releases.readableBy(caller, authorizer);
    return new RunResult(
        List.of(),
        visible.released(),
        visible.retired(),
        visible.failed(),
        visible.unauthorized(),
        null);
  }

  /**
   * Every claim, read from storage: the registry cache may not hold one yet that this pipeline's
   * previous run made, and if no later run follows, a claim missed here is never released. Null
   * when they cannot be read; the run's own claims are written by then and must still be reported.
   */
  @Nullable
  private List<ConnectionClaim> listClaims() {
    try {
      return claimStore.load();
    } catch (RuntimeException e) {
      log.warn("Failed to list the platform instance claims to release", e);
      return null;
    }
  }

  /**
   * Takes {@code pipeline} off the claims it no longer presents. Each release reads the claim again
   * before deciding.
   */
  private void releaseUnpresented(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull String pipeline,
      @Nonnull List<ConnectionClaim> stored,
      @Nonnull Set<Urn> presented,
      @Nullable Set<Urn> platforms,
      @Nonnull Releases releases) {
    Set<String> platformIds =
        platforms == null ? null : platforms.stream().map(Urn::getId).collect(Collectors.toSet());
    List<Urn> candidates = new ArrayList<>();
    for (ConnectionClaim candidate : stored) {
      Urn urn = candidate.getUrn();
      if (!presented.contains(urn)
          && candidate.isListing(pipeline)
          && (platformIds == null || platformIds.contains(candidate.getPlatform()))) {
        candidates.add(urn);
      }
    }
    Prefetched reads = prefetch(candidates);
    for (Urn urn : candidates) {
      if (reads.isRemoved(urn)) {
        // Soft-deleted since the claims were listed. Releasing it would change a claim nobody can
        // see, and restoring the connection would not bring the claim back.
        continue;
      }
      if (!authorizer.mayUpdate(caller, urn, true)) {
        releases.unauthorized().add(new ClaimRelease(urn.toString(), null, null));
        continue;
      }
      release(
          caller,
          authorizer,
          urn,
          pipeline,
          existing -> ClaimPlanner.planRelease(existing, pipeline, platforms),
          releases,
          reads,
          false);
    }
  }

  private void release(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull Urn urn,
      @Nonnull String pipeline,
      @Nonnull Function<DataPlatformConnectionInfo, ClaimPlan> decide,
      @Nonnull Releases releases,
      @Nonnull Prefetched reads,
      boolean dryRun) {
    try {
      Permission permission = existing -> requireMayActFor(caller, authorizer, existing, pipeline);
      Written written =
          dryRun
              ? plan(reads, urn, permission, decide)
              : write(caller, reads, urn, permission, decide);
      if (!written.written()) {
        return;
      }
      String namespace = written.plan().write().getConnectionNamespace();
      (written.plan().transition() == ClaimTransition.RETIRE
              ? releases.retired()
              : releases.released())
          .add(new ClaimRelease(urn.toString(), namespace, null));
    } catch (NotAllowed e) {
      releases.unauthorized().add(new ClaimRelease(urn.toString(), null, e.getMessage()));
    } catch (Exception e) {
      log.warn("Failed to release {} from {}", pipeline, urn, e);
      releases.failed().add(new ClaimRelease(urn.toString(), null, NOT_RELEASED));
    }
  }

  /** What {@link #write} would do with the claim as it reads now, without writing it. */
  @Nonnull
  private static Written plan(
      @Nonnull Prefetched reads,
      @Nonnull Urn urn,
      @Nonnull Permission permission,
      @Nonnull Function<DataPlatformConnectionInfo, ClaimPlan> decide)
      throws Exception {
    DataPlatformConnectionInfo existing = claimOf(reads.take(urn));
    permission.check(existing);
    ClaimPlan plan = decide.apply(existing);
    boolean writes = plan.write() != null;
    return new Written(plan, writes, writes ? plan.write() : existing);
  }

  /**
   * Reads the claim, writes what {@code decide} plans for it with {@code If-Version-Match}, and
   * decides again when another writer got in between. {@code permission} is checked against what
   * each attempt read: a caller allowed only to create may not act on a claim made in between.
   */
  @Nonnull
  private Written write(
      @Nonnull OperationContext caller,
      @Nonnull Prefetched reads,
      @Nonnull Urn urn,
      @Nonnull Permission permission,
      @Nonnull Function<DataPlatformConnectionInfo, ClaimPlan> decide)
      throws Exception {
    for (int attempt = 1; ; attempt++) {
      EnvelopedAspect envelope = attempt == 1 ? reads.take(urn) : readEnvelope(urn);
      DataPlatformConnectionInfo existing = claimOf(envelope);
      permission.check(existing);
      ClaimPlan plan = decide.apply(existing);
      if (plan.write() == null) {
        return new Written(plan, false, existing);
      }
      MetadataChangeProposal proposal =
          new MetadataChangeProposal()
              .setEntityUrn(urn)
              .setEntityType(DATA_PLATFORM_CONNECTION_ENTITY_NAME)
              .setAspectName(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME)
              .setAspect(GenericRecordUtils.serializeAspect(plan.write()))
              .setChangeType(ChangeType.UPSERT);
      StringMap headers = new StringMap();
      headers.put(HTTP_HEADER_IF_VERSION_MATCH, version(envelope));
      proposal.setHeaders(headers);
      try {
        // A system write without a request context drops a rejected proposal, a lost version
        // check included, unless its batch fails on rejection; the run would be told the claim
        // was written.
        entityService.ingestProposal(
            systemContext,
            AspectsBatchImpl.builder()
                .mcps(
                    List.of(proposal), caller.getAuditStamp(), systemContext.getRetrieverContext())
                .failsOnRejection(true)
                .build(systemContext),
            false);
        return new Written(plan, true, plan.write());
      } catch (ValidationException e) {
        if (attempt >= MAX_ATTEMPTS
            || !DataHubUpgradeResultConditionalPersist.isOptimisticLockConflict(e)) {
          throw new WriteFailed(plan, e);
        }
      } catch (RuntimeException e) {
        throw new WriteFailed(plan, e);
      }
    }
  }

  /** Why a namespace was not in canonical form, and which side to upgrade when that is known. */
  @Nonnull
  static String rejectedKey(@Nullable Integer clientVersion) {
    int server = ConnectionKeys.NORMALIZER_VERSION;
    if (clientVersion != null && clientVersion > server) {
      return "The client builds connection keys with newer rules (version "
          + clientVersion
          + ") than this DataHub server (version "
          + server
          + "); upgrade DataHub.";
    }
    if (clientVersion != null && clientVersion < server) {
      return "The client builds connection keys with older rules (version "
          + clientVersion
          + ") than this DataHub server (version "
          + server
          + "); upgrade the client.";
    }
    return "The namespace is not in the form DataHub computes for its platform; the client and"
        + " server may build connection keys differently, so upgrade whichever is older.";
  }

  /**
   * Refuses {@code caller} who may not change what {@code pipeline} reported on {@code existing}. A
   * pipeline name is chosen by whoever runs the recipe, so another actor reusing it could otherwise
   * move or release that recipe's claims; doing so needs the privilege to manage claims.
   */
  private static void requireMayActFor(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nullable DataPlatformConnectionInfo existing,
      @Nonnull String pipeline)
      throws NotAllowed {
    if (existing == null || !existing.hasParticipants()) {
      return;
    }
    Urn actor = caller.getAuditStamp().getActor();
    for (DataPlatformConnectionParticipant participant : existing.getParticipants()) {
      if (pipeline.equals(participant.getPipeline())
          && !participant.getReportedBy().equals(actor)
          && !authorizer.mayManage(caller)) {
        throw new NotAllowed(
            "another user or token last reported pipeline "
                + pipeline
                + "; reporting it with this one needs Manage Metadata Ingestion once, or a release"
                + " of the pipeline first");
      }
    }
  }

  @Nullable
  private static DataPlatformConnectionInfo claimOf(@Nullable EnvelopedAspect envelope) {
    return envelope == null || envelope.getValue() == null
        ? null
        : new DataPlatformConnectionInfo(envelope.getValue().data());
  }

  /**
   * Reads {@code urns} in one call. A failed batch read falls back to reading each connection as it
   * is written, so one bad row cannot fail the run.
   */
  @Nonnull
  private Prefetched prefetch(@Nonnull Collection<Urn> urns) {
    Prefetched reads = new Prefetched();
    try {
      return reads.load(urns);
    } catch (Exception e) {
      log.warn("Failed to read {} connection claims in one batch; reading each", urns.size(), e);
      return reads;
    }
  }

  @Nullable
  private EnvelopedAspect readEnvelope(@Nonnull Urn urn) throws Exception {
    return entityService.getLatestEnvelopedAspect(
        systemContext,
        DATA_PLATFORM_CONNECTION_ENTITY_NAME,
        urn,
        DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME);
  }

  /**
   * Whether the claim is keyed as consumers compute it: the connection id hashes the platform with
   * the namespace, and every consumer takes the platform from the namespace's scheme, so a claim
   * whose platform differs from that scheme would sit under an id nobody looks up.
   */
  private boolean isKeyed(@Nonnull ClaimIntent intent) {
    return intent.namespace().startsWith(intent.platform().getId() + "://")
        && isCanonical.test(intent.platform(), intent.namespace());
  }

  private boolean isRemoved(@Nonnull Urn urn) {
    RecordTemplate status = entityService.getLatestAspect(systemContext, urn, STATUS_ASPECT_NAME);
    return status != null && Boolean.TRUE.equals(new Status(status.data()).isRemoved());
  }

  @Nonnull
  private static String version(@Nullable EnvelopedAspect envelope) {
    return envelope != null
            && envelope.hasSystemMetadata()
            && envelope.getSystemMetadata().getVersion() != null
        ? envelope.getSystemMetadata().getVersion()
        : UNVERSIONED_ASPECT_VERSION;
  }
}
