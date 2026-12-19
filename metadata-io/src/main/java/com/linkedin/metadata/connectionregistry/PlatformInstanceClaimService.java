package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.UNVERSIONED_ASPECT_VERSION;

import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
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

  @Nonnull private final OperationContext systemContext;
  @Nonnull private final EntityService<?> entityService;
  @Nonnull private final PlatformInstanceRegistryCache cache;

  /**
   * Whether a namespace is in the form the server's normalizer gives for its platform. A client
   * whose normalizer drifted would otherwise write a claim under a key no consumer computes.
   */
  @Nonnull private final BiPredicate<Urn, String> isCanonical;

  /** The outcome of one versioned write. */
  private record Written(@Nonnull ClaimPlan plan, boolean written) {}

  /** The caller may not write the claim as it now stands. */
  private static final class NotAllowed extends Exception {}

  /** A planned write GMS did not store; the plan's warnings still belong in the outcome. */
  private static final class WriteFailed extends Exception {
    private final transient ClaimPlan plan;

    WriteFailed(@Nonnull ClaimPlan plan, @Nonnull Exception cause) {
      super(cause.getMessage(), cause);
      this.plan = plan;
    }
  }

  /** Collects what a run's releases did. */
  private record Releases(
      List<String> released,
      List<String> retired,
      List<String> failed,
      List<String> unauthorized,
      Map<Urn, Urn> leftClaims) {
    Releases() {
      this(
          new ArrayList<>(),
          new ArrayList<>(),
          new ArrayList<>(),
          new ArrayList<>(),
          new LinkedHashMap<>());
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
   */
  @Nonnull
  public RunResult reportRun(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull String pipeline,
      @Nonnull List<ClaimIntent> claims,
      boolean complete,
      @Nullable Set<Urn> platforms) {
    Map<Urn, ClaimIntent> unique = new LinkedHashMap<>();
    claims.forEach(claim -> unique.putIfAbsent(claim.connectionUrn(), claim));
    List<ClaimOutcome> outcomes = new ArrayList<>();
    Releases releases = new Releases();
    boolean everyClaimWritten = true;
    for (ClaimIntent claim : unique.values()) {
      ClaimOutcome outcome = claimOne(caller, authorizer, pipeline, claim, releases);
      outcomes.add(outcome);
      switch (outcome.outcome()) {
        case ClaimOutcome.FAILED -> {
          releases.failed().add(claim.namespace() + ": " + outcome.error());
          everyClaimWritten = false;
        }
        case ClaimOutcome.UNAUTHORIZED -> {
          releases.unauthorized().add(claim.namespace());
          everyClaimWritten = false;
        }
        // A soft-deleted connection the run still presents is not recorded either, so the run
        // cannot tell what it no longer presents.
        case ClaimOutcome.REJECTED_KEY, ClaimOutcome.DELETED -> everyClaimWritten = false;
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
      releases
          .leftClaims()
          .forEach((urn, platform) -> release(caller, urn, pipeline, Set.of(platform), releases));
      releaseUnpresented(caller, authorizer, pipeline, unique.keySet(), scope, releases);
    }
    return new RunResult(
        outcomes,
        releases.released(),
        releases.retired(),
        releases.failed(),
        releases.unauthorized(),
        notReleased);
  }

  /** Writes a manual claim, as {@link ClaimPlanner#planManualClaim} decides. */
  @Nonnull
  public ClaimOutcome claimManually(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull ClaimIntent intent) {
    if (!isKeyed(intent)) {
      return ClaimOutcome.refused(intent.namespace(), ClaimOutcome.REJECTED_KEY, null);
    }
    Urn urn = intent.connectionUrn();
    try {
      if (!authorizer.mayUpdate(caller, urn, read(urn) != null)) {
        return ClaimOutcome.refused(intent.namespace(), ClaimOutcome.UNAUTHORIZED, null);
      }
      if (isRemoved(urn)) {
        return ClaimOutcome.refused(intent.namespace(), ClaimOutcome.DELETED, null);
      }
      Written written =
          write(
              caller,
              urn,
              exists -> authorizer.mayUpdate(caller, urn, exists),
              existing -> ClaimPlanner.planManualClaim(intent, existing));
      return ClaimOutcome.of(intent.namespace(), written.plan(), written.written());
    } catch (NotAllowed e) {
      return ClaimOutcome.refused(intent.namespace(), ClaimOutcome.UNAUTHORIZED, null);
    } catch (WriteFailed e) {
      log.warn("Failed to claim {} manually", intent.namespace(), e);
      return ClaimOutcome.failed(intent.namespace(), e.plan, e.getMessage());
    } catch (Exception e) {
      log.warn("Failed to claim {} manually", intent.namespace(), e);
      return ClaimOutcome.refused(intent.namespace(), ClaimOutcome.FAILED, e.getMessage());
    }
  }

  /**
   * Hands a manual claim back to the recipes on its instance, or withdraws it when none holds it,
   * as {@link ClaimPlanner#planUnclaim} decides.
   */
  @Nonnull
  public ClaimOutcome unclaim(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull Urn connection) {
    try {
      if (!authorizer.mayUpdate(caller, connection, true)) {
        return ClaimOutcome.refused(connection.getId(), ClaimOutcome.UNAUTHORIZED, null);
      }
      Written written = write(caller, connection, ClaimPlanner::planUnclaim);
      return ClaimOutcome.of(connection.getId(), written.plan(), written.written());
    } catch (WriteFailed e) {
      log.warn("Failed to unclaim {}", connection, e);
      return ClaimOutcome.failed(connection.getId(), e.plan, e.getMessage());
    } catch (Exception e) {
      log.warn("Failed to unclaim {}", connection, e);
      return ClaimOutcome.refused(connection.getId(), ClaimOutcome.FAILED, e.getMessage());
    }
  }

  @Nonnull
  private ClaimOutcome claimOne(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull String pipeline,
      @Nonnull ClaimIntent claim,
      @Nonnull Releases releases) {
    Urn urn = claim.connectionUrn();
    if (!isKeyed(claim)) {
      return ClaimOutcome.refused(
          claim.namespace(),
          ClaimOutcome.REJECTED_KEY,
          "The namespace is not in the form DataHub computes for its platform; upgrade the client.");
    }
    try {
      // Authorized first: telling a caller who may not update it that the connection is
      // soft-deleted would reveal that it exists.
      if (!authorizer.mayUpdate(caller, urn, read(urn) != null)) {
        return ClaimOutcome.refused(claim.namespace(), ClaimOutcome.UNAUTHORIZED, null);
      }
      // A soft-deleted claim drops out of the registry, but writing the claim does not touch its
      // status, so the write would look accepted while the connection no longer resolves.
      if (isRemoved(urn)) {
        return ClaimOutcome.refused(claim.namespace(), ClaimOutcome.DELETED, null);
      }
      Written written =
          write(
              caller,
              urn,
              exists -> authorizer.mayUpdate(caller, urn, exists),
              existing -> ClaimPlanner.planConnectorClaim(claim, existing, pipeline));
      if (written.plan().releaseAfter()) {
        // Released with the run's other releases, so a run that releases nothing leaves the
        // recipe on the claim too.
        releases.leftClaims().put(urn, claim.platform());
      }
      return ClaimOutcome.of(claim.namespace(), written.plan(), written.written());
    } catch (NotAllowed e) {
      return ClaimOutcome.refused(claim.namespace(), ClaimOutcome.UNAUTHORIZED, null);
    } catch (WriteFailed e) {
      log.warn("Failed to claim {}", claim.namespace(), e);
      return ClaimOutcome.failed(claim.namespace(), e.plan, e.getMessage());
    } catch (Exception e) {
      log.warn("Failed to claim {}", claim.namespace(), e);
      return ClaimOutcome.refused(claim.namespace(), ClaimOutcome.FAILED, e.getMessage());
    }
  }

  /**
   * Makes {@code namespace} an alias of the claim {@code target}, as {@link ClaimPlanner#planAlias}
   * decides. The target is read once to check it; a target changed or removed afterwards leaves the
   * alias resolving to nothing until it is claimed again, as the registry cache already handles.
   */
  @Nonnull
  public ClaimOutcome addAlias(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull Urn platform,
      @Nonnull String namespace,
      @Nonnull Urn target) {
    ClaimIntent address = new ClaimIntent(platform, namespace, null, null, List.of());
    if (!isKeyed(address)) {
      return ClaimOutcome.refused(namespace, ClaimOutcome.REJECTED_KEY, null);
    }
    Urn urn = address.connectionUrn();
    try {
      if (!authorizer.mayUpdate(caller, urn, read(urn) != null)) {
        return ClaimOutcome.refused(namespace, ClaimOutcome.UNAUTHORIZED, null);
      }
      if (isRemoved(urn)) {
        return ClaimOutcome.refused(
            namespace, ClaimOutcome.DELETED, "the address's claim is soft-deleted");
      }
      if (authorizer.mayRead(caller, target) && isRemoved(target)) {
        return ClaimOutcome.refused(
            namespace, ClaimOutcome.DELETED, "the alias target's claim is soft-deleted");
      }
      // A target the caller may not see is treated as unclaimed, so the answer tells them
      // nothing about it: neither that it exists nor its address.
      DataPlatformConnectionInfo targetInfo =
          authorizer.mayRead(caller, target) ? read(target) : null;
      Written written =
          write(
              caller,
              urn,
              existing ->
                  ClaimPlanner.planAlias(platform, namespace, urn, target, targetInfo, existing));
      return ClaimOutcome.of(namespace, written.plan(), written.written());
    } catch (Exception e) {
      log.warn("Failed to make {} an alias of {}", namespace, target, e);
      return ClaimOutcome.refused(namespace, ClaimOutcome.FAILED, e.getMessage());
    }
  }

  /** Removes an alias, as {@link ClaimPlanner#planRemoveAlias} decides. */
  @Nonnull
  public ClaimOutcome removeAlias(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull Urn connection) {
    try {
      if (!authorizer.mayUpdate(caller, connection, true)) {
        return ClaimOutcome.refused(connection.getId(), ClaimOutcome.UNAUTHORIZED, null);
      }
      Written written = write(caller, connection, ClaimPlanner::planRemoveAlias);
      return ClaimOutcome.of(connection.getId(), written.plan(), written.written());
    } catch (Exception e) {
      log.warn("Failed to remove the alias {}", connection, e);
      return ClaimOutcome.refused(connection.getId(), ClaimOutcome.FAILED, e.getMessage());
    }
  }

  /**
   * Takes {@code pipeline} off claims for good, as its own run would when it stops presenting them:
   * for a recipe that was deleted without a last run, which would otherwise hold its claims, or
   * keep a dispute open, forever.
   *
   * @param connections the claims to take it off; null takes it off every claim that lists it, as
   *     the registry cache last saw them
   */
  @Nonnull
  public RunResult releasePipeline(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull String pipeline,
      @Nullable List<Urn> connections) {
    Releases releases = new Releases();
    List<Urn> targets =
        connections != null
            ? connections
            : cache.getClaims().stream()
                .filter(claim -> claim.isListing(pipeline))
                .map(PlatformInstanceRegistryCache.Claim::getUrn)
                .toList();
    for (Urn urn : new LinkedHashSet<>(targets)) {
      if (!authorizer.mayUpdate(caller, urn, true)) {
        releases.unauthorized().add(urn.toString());
        continue;
      }
      release(caller, urn, pipeline, null, releases);
    }
    return new RunResult(
        List.of(),
        releases.released(),
        releases.retired(),
        releases.failed(),
        releases.unauthorized(),
        null);
  }

  /**
   * Takes {@code pipeline} off the claims it no longer presents. The candidates come from the
   * registry cache, which may lag; each release reads the claim again before deciding.
   */
  private void releaseUnpresented(
      @Nonnull OperationContext caller,
      @Nonnull ClaimAuthorizer authorizer,
      @Nonnull String pipeline,
      @Nonnull Set<Urn> presented,
      @Nullable Set<Urn> platforms,
      @Nonnull Releases releases) {
    Set<String> platformIds =
        platforms == null ? null : platforms.stream().map(Urn::getId).collect(Collectors.toSet());
    for (PlatformInstanceRegistryCache.Claim candidate : cache.getClaims()) {
      Urn urn = candidate.getUrn();
      if (presented.contains(urn)
          || !candidate.isListing(pipeline)
          || (platformIds != null && !platformIds.contains(candidate.getPlatform()))) {
        continue;
      }
      if (!authorizer.mayUpdate(caller, urn, true)) {
        // The candidates come from a cache read as the system, and any caller may name any
        // pipeline: a connection the caller may not read is left out entirely, since even a
        // count would tell them it exists.
        if (authorizer.mayRead(caller, urn)) {
          releases.unauthorized().add(urn.toString());
        }
        continue;
      }
      release(caller, urn, pipeline, platforms, releases);
    }
  }

  private void release(
      @Nonnull OperationContext caller,
      @Nonnull Urn urn,
      @Nonnull String pipeline,
      @Nullable Set<Urn> platforms,
      @Nonnull Releases releases) {
    try {
      Written written =
          write(caller, urn, existing -> ClaimPlanner.planRelease(existing, pipeline, platforms));
      if (!written.written()) {
        return;
      }
      String namespace = written.plan().write().getConnectionNamespace();
      (written.plan().transition() == ClaimTransition.RETIRE
              ? releases.retired()
              : releases.released())
          .add(namespace);
    } catch (Exception e) {
      log.warn("Failed to release {} from {}", pipeline, urn, e);
      releases.failed().add(urn + ": " + e.getMessage());
    }
  }

  /**
   * Reads the claim, writes what {@code decide} plans for it with {@code If-Version-Match}, and
   * decides again when another writer got in between.
   */
  @Nonnull
  private Written write(
      @Nonnull OperationContext caller,
      @Nonnull Urn urn,
      @Nonnull Function<DataPlatformConnectionInfo, ClaimPlan> decide)
      throws Exception {
    return write(caller, urn, exists -> true, decide);
  }

  /**
   * As {@link #write(OperationContext, Urn, Function)}, checking {@code mayWrite} against what each
   * attempt read: a caller allowed only to create may not act on a claim made in between.
   */
  @Nonnull
  private Written write(
      @Nonnull OperationContext caller,
      @Nonnull Urn urn,
      @Nonnull Predicate<Boolean> mayWrite,
      @Nonnull Function<DataPlatformConnectionInfo, ClaimPlan> decide)
      throws Exception {
    for (int attempt = 1; ; attempt++) {
      EnvelopedAspect envelope = readEnvelope(urn);
      DataPlatformConnectionInfo existing =
          envelope == null || envelope.getValue() == null
              ? null
              : new DataPlatformConnectionInfo(envelope.getValue().data());
      if (!mayWrite.test(existing != null)) {
        throw new NotAllowed();
      }
      ClaimPlan plan = decide.apply(existing);
      if (plan.write() == null) {
        return new Written(plan, false);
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
        return new Written(plan, true);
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

  @Nullable
  private DataPlatformConnectionInfo read(@Nonnull Urn urn) throws Exception {
    EnvelopedAspect envelope = readEnvelope(urn);
    return envelope == null || envelope.getValue() == null
        ? null
        : new DataPlatformConnectionInfo(envelope.getValue().data());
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
