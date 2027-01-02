package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.datahub.upgrade.kubernetes.KubernetesApiAccessor;
import io.fabric8.kubernetes.api.model.LabelSelector;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;

/**
 * Lets a tombstone through only when no pod of an older Deployment template can still write the
 * retired names. The upgrade job can start while the previous version's pods are still serving:
 * before their rollout has finished, or while they terminate, which Deployment status and the
 * deployment tool's health checks don't count.
 *
 * <p>On Kubernetes, the first call of a run waits, up to the configured time, until every
 * Deployment that a configured label selector matches (GMS, MCE consumer and MAE consumer by
 * default) has finished rolling out. A Deployment has finished when:
 *
 * <ul>
 *   <li>its rollout is complete by {@link KubernetesApiAccessor#isDeploymentRolloutComplete}: the
 *       controller has seen the latest spec, and every desired replica is updated, available and
 *       ready; and
 *   <li>every pod its selector matches, terminating ones included, carries the same {@code
 *       pod-template-hash} as the pods that aren't terminating. Pods that have stopped (phase
 *       {@code Succeeded} or {@code Failed}, for example evicted ones) are ignored.
 * </ul>
 *
 * <p>A selector that matches no Deployment has nothing to wait for, for example consumers that run
 * inside GMS, and is logged. A required selector (GMS by default) must match: GMS writes the
 * retired names, so if its selector doesn't match the deployment's labels, the check can't see
 * whether old GMS pods are still running, and the tombstone is skipped. So is it when no selector
 * matches any Deployment. The wait renews the cleanup lock at every poll.
 *
 * <p>Once the wait passes, the check remembers each Deployment's template hash. Later calls in the
 * same run, for each later tombstone and from {@link #requireStillFinished} before a step that
 * can't be undone, look once without waiting: every Deployment must still be finished, with the
 * same template hash and no new or vanished Deployment. A new rollout, such as a rollback to the
 * previous version, changes the hash.
 *
 * <p>Outcomes in a run that deletes:
 *
 * <ul>
 *   <li>The wait times out, a required selector or every selector matches no Deployment, or a later
 *       call finds a change: the tombstone is skipped with the reason, and so is every later
 *       tombstone in the run. The next upgrade tries again.
 *   <li>The Kubernetes API fails, for example with a 403 because the job's role can't list pods:
 *       the check throws, which fails the tombstone, and every later call in the run throws too.
 *   <li>Not on Kubernetes: passes only when {@code inCombinedJob} is set, by a deployment such as
 *       Docker Compose that starts the system-update job only after the old containers are gone;
 *       otherwise skips. On Kubernetes that setting is ignored.
 * </ul>
 *
 * <p>In report-only mode the check never waits, skips or fails: it reads the rollout state once per
 * tombstone and records it, or why it couldn't read it, under {@value #ROLLOUT_KEY} and {@value
 * #ROLLOUT_DETAIL_KEY}.
 *
 * <p>Not thread-safe: one instance serves one run at a time.
 */
@Slf4j
public class RolloutFinishedCheck implements RetiredTombstoneCheck {

  static final String ID = "rolloutFinished";

  static final String ROLLOUT_KEY = "rollout";
  static final String ROLLOUT_DETAIL_KEY = "rolloutDetail";

  /** Every matched Deployment has finished rolling out. */
  static final String ROLLOUT_FINISHED = "FINISHED";

  /** A matched Deployment is still rolling out or has pods of another template. */
  static final String ROLLOUT_NOT_FINISHED = "NOT_FINISHED";

  /** The state couldn't be read, or there's no cluster to read it from. */
  static final String ROLLOUT_UNKNOWN = "UNKNOWN";

  static final String POD_TEMPLATE_HASH_LABEL = "pod-template-hash";

  /** Stands for a pod without a template hash label, which matches no Deployment template. */
  static final String NO_TEMPLATE_HASH = "<none>";

  static final String NOT_ON_KUBERNETES_REASON =
      "not running on Kubernetes, so the check can't see whether pods of the previous version are"
          + " still running; set systemUpdate.deleteRetiredEntities.inCombinedJob when the job starts"
          + " only after they are gone";

  private static final Set<String> STOPPED_POD_PHASES = Set.of("Succeeded", "Failed");

  /** Pauses between polls; {@code Thread::sleep} outside tests. */
  @FunctionalInterface
  public interface Sleeper {
    void sleep(long millis) throws InterruptedException;
  }

  private final List<String> deploymentSelectors;
  private final List<String> requiredDeploymentSelectors;
  private final long waitMs;
  private final long pollMs;
  private final long progressLogIntervalMs;
  private final boolean inCombinedJob;
  private final boolean onKubernetes;
  private final Supplier<Optional<KubernetesApiAccessor>> accessorSupplier;
  private final Supplier<String> namespaceSupplier;
  private final LongSupplier clock;
  private final Sleeper sleeper;

  /** Created on first use; the cluster doesn't change during the job. */
  @Nullable private KubernetesApiAccessor accessor;

  @Nullable private String namespace;

  /** The run the fields below belong to. */
  @Nullable private String runId;

  /** Each Deployment as the wait found it, once the wait has passed in this run. */
  @Nullable private Map<String, DeploymentRollout> finishedRollouts;

  /** Why every later tombstone in this run is skipped. */
  @Nullable private String stopReason;

  /** Why every later call in this run fails. */
  @Nullable private RuntimeException failure;

  /**
   * @param deploymentSelectors label selectors, such as {@code app.kubernetes.io/name=datahub-gms},
   *     of the Deployments that may write retired names
   * @param requiredDeploymentSelectors selectors that must match a Deployment, or the tombstone is
   *     skipped; looked at even when {@code deploymentSelectors} doesn't list them
   * @param waitMs how long the first call of a run waits for the rollouts to finish; 0 looks once
   * @param pollMs time between looks while waiting; must be positive
   * @param progressLogIntervalMs time between two "still waiting" log lines; must be positive
   * @param inCombinedJob off Kubernetes, whether the system-update job is known to start only after
   *     the previous version's containers are gone, so that it may delete
   * @param onKubernetes whether the job runs in a Kubernetes pod
   * @param accessorSupplier creates the Kubernetes client; called once, and only on Kubernetes
   * @param namespaceSupplier the namespace of the Deployments; called once, and only on Kubernetes
   */
  @Builder
  public RolloutFinishedCheck(
      @Nonnull final List<String> deploymentSelectors,
      @Nonnull final List<String> requiredDeploymentSelectors,
      final long waitMs,
      final long pollMs,
      final long progressLogIntervalMs,
      final boolean inCombinedJob,
      final boolean onKubernetes,
      @Nonnull final Supplier<Optional<KubernetesApiAccessor>> accessorSupplier,
      @Nonnull final Supplier<String> namespaceSupplier,
      @Nonnull final LongSupplier clock,
      @Nonnull final Sleeper sleeper) {
    if (waitMs < 0) {
      throw new IllegalArgumentException("The rollout wait can't be negative, got " + waitMs);
    }
    if (pollMs <= 0) {
      throw new IllegalArgumentException(
          "The rollout poll interval must be positive, got " + pollMs);
    }
    if (progressLogIntervalMs <= 0) {
      throw new IllegalArgumentException(
          "The rollout progress log interval must be positive, got " + progressLogIntervalMs);
    }
    final Set<String> selectors = new LinkedHashSet<>(requiredDeploymentSelectors);
    selectors.addAll(deploymentSelectors);
    this.deploymentSelectors = List.copyOf(selectors);
    this.requiredDeploymentSelectors = List.copyOf(requiredDeploymentSelectors);
    this.waitMs = waitMs;
    this.pollMs = pollMs;
    this.progressLogIntervalMs = progressLogIntervalMs;
    this.inCombinedJob = inCombinedJob;
    this.onKubernetes = onKubernetes;
    this.accessorSupplier = Objects.requireNonNull(accessorSupplier, "accessorSupplier");
    this.namespaceSupplier = Objects.requireNonNull(namespaceSupplier, "namespaceSupplier");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  /**
   * The first call of a run waits for the rollouts to finish; later calls look once. See the class
   * description.
   *
   * @throws IllegalStateException or a Kubernetes client exception if the rollout state can't be
   *     read
   */
  @Nonnull
  @Override
  public Optional<String> skipReason(@Nonnull final RetiredTombstoneRun run) {
    return check(run, true);
  }

  /**
   * Looks once, without waiting, whether the Deployments are still as the wait in this run found
   * them. For a handler about to do something that can't be undone, such as dropping indices.
   * Returns why to stop, which also stops every later tombstone in the run. Returns a reason too if
   * no wait has passed in this run yet. In report-only mode records the state and returns empty.
   *
   * @throws IllegalStateException or a Kubernetes client exception if the rollout state can't be
   *     read
   */
  /**
   * Whether the step may delete in the combined system-update job. Only off Kubernetes with {@code
   * inCombinedJob} set: there the deployment starts that job after it has removed the old
   * containers. On Kubernetes the combined job runs before the rollout, so it never deletes.
   */
  public boolean deletesInCombinedJob() {
    return !onKubernetes && inCombinedJob;
  }

  @Nonnull
  public Optional<String> recheck(@Nonnull final RetiredTombstoneRun run) {
    return check(run, false);
  }

  /**
   * {@link #recheck} for a handler about to do something that can't be undone: returns if the
   * Deployments are still as the wait in this run found them, and otherwise skips the tombstone
   * with the reason, as the check itself does. In report-only mode records the state and returns.
   *
   * @throws RetiredTombstoneSkippedException if the rollout changed, or no wait has passed in this
   *     run
   * @throws IllegalStateException or a Kubernetes client exception if the rollout state can't be
   *     read
   */
  public void requireStillFinished(@Nonnull final RetiredTombstoneRun run) {
    final Optional<String> reason = recheck(run);
    if (reason.isPresent()) {
      throw new RetiredTombstoneSkippedException(reason.get());
    }
  }

  @Nonnull
  private Optional<String> check(@Nonnull final RetiredTombstoneRun run, final boolean mayWait) {
    if (run.isReportOnly()) {
      recordState(run);
      return Optional.empty();
    }
    startRun(run.getRunId());
    if (!onKubernetes) {
      if (inCombinedJob) {
        run.report(ROLLOUT_KEY, ROLLOUT_UNKNOWN);
        run.report(
            ROLLOUT_DETAIL_KEY, "not running on Kubernetes; passed because inCombinedJob is set");
        return Optional.empty();
      }
      return Optional.of(NOT_ON_KUBERNETES_REASON);
    }
    if (stopReason != null) {
      return Optional.of(stopReason);
    }
    if (failure != null) {
      throw new IllegalStateException(
          "The rollout check failed earlier in this run, so nothing more is deleted in it",
          failure);
    }
    try {
      if (finishedRollouts != null) {
        return compareWithWait(run);
      }
      if (mayWait) {
        return waitForRollouts(run);
      }
      return Optional.of("no wait for the rollouts has passed in this run");
    } catch (RetiredEntitiesLockLostException e) {
      throw e;
    } catch (RuntimeException e) {
      failure = e;
      throw e;
    }
  }

  private void startRun(@Nonnull final String newRunId) {
    if (!newRunId.equals(runId)) {
      runId = newRunId;
      finishedRollouts = null;
      stopReason = null;
      failure = null;
    }
  }

  @Nonnull
  private Optional<String> waitForRollouts(@Nonnull final RetiredTombstoneRun run) {
    final KubernetesApiAccessor kubernetes = kubernetes();
    final long start = clock.getAsLong();
    long lastProgressLogMs = start;
    log.info(
        "{}: waiting up to {}s for the rollouts of the Deployments matching {} to finish",
        ID,
        TimeUnit.MILLISECONDS.toSeconds(waitMs),
        deploymentSelectors);
    while (true) {
      run.renewLock();
      final RolloutSnapshot snapshot = read(kubernetes);
      if (snapshot.deployments().isEmpty()) {
        return stop("no Deployment matches any of " + deploymentSelectors);
      }
      final Optional<String> missing = missingRequired(snapshot);
      if (missing.isPresent()) {
        return stop(missing.get());
      }
      final long elapsedMs = clock.getAsLong() - start;
      if (snapshot.isFinished()) {
        logUnmatched(snapshot);
        log.info(
            "{}: the rollouts finished after {}s: {}",
            ID,
            TimeUnit.MILLISECONDS.toSeconds(elapsedMs),
            snapshot.describe());
        finishedRollouts = snapshot.deployments();
        run.report(ROLLOUT_KEY, ROLLOUT_FINISHED);
        run.report(ROLLOUT_DETAIL_KEY, snapshot.describe());
        return Optional.empty();
      }
      if (elapsedMs >= waitMs) {
        logUnmatched(snapshot);
        return stop(
            "the rollouts didn't finish within "
                + TimeUnit.MILLISECONDS.toSeconds(waitMs)
                + "s: "
                + snapshot.describeUnfinished());
      }
      if (clock.getAsLong() - lastProgressLogMs >= progressLogIntervalMs) {
        log.info("{}: still waiting for {}", ID, snapshot.describeUnfinished());
        lastProgressLogMs = clock.getAsLong();
      }
      try {
        sleeper.sleep(Math.min(pollMs, waitMs - elapsedMs));
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IllegalStateException("Interrupted while waiting for the rollouts to finish", e);
      }
    }
  }

  @Nonnull
  private Optional<String> compareWithWait(@Nonnull final RetiredTombstoneRun run) {
    final Map<String, DeploymentRollout> before = Objects.requireNonNull(finishedRollouts);
    final RolloutSnapshot snapshot = read(kubernetes());
    final Set<String> names = new LinkedHashSet<>(before.keySet());
    names.addAll(snapshot.deployments().keySet());
    final List<String> changes = new ArrayList<>();
    for (String name : names) {
      final DeploymentRollout then = before.get(name);
      final DeploymentRollout now = snapshot.deployments().get(name);
      if (then == null) {
        changes.add(name + ": a new Deployment");
      } else if (now == null) {
        changes.add(name + ": no longer matched");
      } else if (!now.finished()) {
        changes.add(now.description());
      } else if (now.templateHash() != null && !now.templateHash().equals(then.templateHash())) {
        // No pods at all is fine: nothing can write. Pods of any other template are not.
        changes.add(
            name
                + ": the pod template changed from "
                + Objects.requireNonNullElse(then.templateHash(), "no pods")
                + " to "
                + now.templateHash());
      }
    }
    if (!changes.isEmpty()) {
      return stop(
          "the Deployments changed after their rollouts finished earlier in this run: "
              + String.join("; ", changes));
    }
    run.report(ROLLOUT_KEY, ROLLOUT_FINISHED);
    run.report(ROLLOUT_DETAIL_KEY, snapshot.describe());
    return Optional.empty();
  }

  /** Why the snapshot can't be trusted: a required selector matches no Deployment. */
  @Nonnull
  private Optional<String> missingRequired(@Nonnull final RolloutSnapshot snapshot) {
    final List<String> missing =
        requiredDeploymentSelectors.stream()
            .filter(snapshot.unmatchedSelectors()::contains)
            .toList();
    if (missing.isEmpty()) {
      return Optional.empty();
    }
    return Optional.of(
        "no Deployment matches the required selectors "
            + missing
            + ", so the check can't see whether pods of the previous version are still running");
  }

  @Nonnull
  private Optional<String> stop(@Nonnull final String reason) {
    log.warn("{}: deleting nothing more in this run: {}", ID, reason);
    stopReason = reason;
    return Optional.of(reason);
  }

  /** Report-only: one look, recorded, never a skip or a failure. */
  private void recordState(@Nonnull final RetiredTombstoneRun run) {
    if (!onKubernetes) {
      run.report(ROLLOUT_KEY, ROLLOUT_UNKNOWN);
      run.report(
          ROLLOUT_DETAIL_KEY,
          inCombinedJob
              ? "not running on Kubernetes; a run that deletes would pass, since inCombinedJob is"
                  + " set"
              : "not running on Kubernetes; a run that deletes would skip, since inCombinedJob"
                  + " isn't set");
      return;
    }
    try {
      final RolloutSnapshot snapshot = read(kubernetes());
      if (snapshot.deployments().isEmpty()) {
        run.report(ROLLOUT_KEY, ROLLOUT_UNKNOWN);
        run.report(ROLLOUT_DETAIL_KEY, "no Deployment matches any of " + deploymentSelectors);
        return;
      }
      final Optional<String> missing = missingRequired(snapshot);
      if (missing.isPresent()) {
        run.report(ROLLOUT_KEY, ROLLOUT_UNKNOWN);
        run.report(ROLLOUT_DETAIL_KEY, missing.get());
        return;
      }
      run.report(ROLLOUT_KEY, snapshot.isFinished() ? ROLLOUT_FINISHED : ROLLOUT_NOT_FINISHED);
      run.report(ROLLOUT_DETAIL_KEY, snapshot.describe());
    } catch (RuntimeException e) {
      log.warn("{}: couldn't read the rollout state for the report", ID, e);
      run.report(ROLLOUT_KEY, ROLLOUT_UNKNOWN);
      run.report(
          ROLLOUT_DETAIL_KEY,
          "couldn't read the rollout state: " + DeleteRetiredEntitiesStep.describe(e));
    }
  }

  @Nonnull
  private KubernetesApiAccessor kubernetes() {
    if (accessor == null) {
      accessor =
          accessorSupplier
              .get()
              .orElseThrow(
                  () ->
                      new IllegalStateException(
                          "Running on Kubernetes, but couldn't create a Kubernetes client to read"
                              + " the rollout state"));
      namespace = namespaceSupplier.get();
    }
    return accessor;
  }

  @Nonnull
  private RolloutSnapshot read(@Nonnull final KubernetesApiAccessor kubernetes) {
    final String ns = Objects.requireNonNull(namespace);
    final Map<String, DeploymentRollout> deployments = new LinkedHashMap<>();
    final List<String> unmatched = new ArrayList<>();
    for (String selector : deploymentSelectors) {
      final List<Deployment> matched = kubernetes.listDeployments(selector, ns);
      if (matched.isEmpty()) {
        unmatched.add(selector);
      }
      for (Deployment deployment : matched) {
        final String name = deployment.getMetadata().getName();
        if (!deployments.containsKey(name)) {
          final LabelSelector podSelector =
              Objects.requireNonNull(
                  deployment.getSpec().getSelector(), "Deployment " + name + " has no selector");
          deployments.put(name, rolloutOf(deployment, kubernetes.listPods(podSelector, ns)));
        }
      }
    }
    return new RolloutSnapshot(deployments, unmatched);
  }

  private void logUnmatched(@Nonnull final RolloutSnapshot snapshot) {
    snapshot
        .unmatchedSelectors()
        .forEach(
            selector ->
                log.info(
                    "{}: no Deployment matches {}, so there is nothing to wait for there",
                    ID,
                    selector));
  }

  @Nonnull
  static DeploymentRollout rolloutOf(
      @Nonnull final Deployment deployment, @Nonnull final List<Pod> pods) {
    final String name = deployment.getMetadata().getName();
    final boolean complete = KubernetesApiAccessor.isDeploymentRolloutComplete(deployment);
    final SortedMap<String, Integer> running = new TreeMap<>();
    final SortedMap<String, Integer> terminating = new TreeMap<>();
    for (Pod pod : pods) {
      if (pod.getStatus() != null && STOPPED_POD_PHASES.contains(pod.getStatus().getPhase())) {
        continue;
      }
      final String hash = templateHash(pod);
      if (pod.getMetadata().getDeletionTimestamp() == null) {
        running.merge(hash, 1, Integer::sum);
      } else {
        terminating.merge(hash, 1, Integer::sum);
      }
    }
    // Every pod, terminating ones included, must have the one template of the running pods. With
    // no running pod, any terminating pod is left over from a template that is going away.
    final boolean podsMatch =
        running.size() <= 1 && running.keySet().containsAll(terminating.keySet());
    final String templateHash = running.size() == 1 ? running.firstKey() : null;
    final StringBuilder description = new StringBuilder(name).append(": ");
    description.append(
        complete
            ? "rollout complete"
            : "rolling out ("
                + KubernetesApiAccessor.formatRolloutProgressSnapshot(deployment)
                + ")");
    description.append(running.isEmpty() ? ", no running pods" : ", running pods " + running);
    if (!terminating.isEmpty()) {
      description.append(", terminating pods ").append(terminating);
    }
    return new DeploymentRollout(complete && podsMatch, templateHash, description.toString());
  }

  @Nonnull
  private static String templateHash(@Nonnull final Pod pod) {
    final Map<String, String> labels = pod.getMetadata().getLabels();
    final String hash = labels == null ? null : labels.get(POD_TEMPLATE_HASH_LABEL);
    return hash == null || hash.isEmpty() ? NO_TEMPLATE_HASH : hash;
  }

  /**
   * One Deployment at one look.
   *
   * @param finished the rollout is complete and every pod has the running pods' template
   * @param templateHash the template hash of the running pods, or null with none or several
   * @param description what was seen, for logs and records
   */
  record DeploymentRollout(
      boolean finished, @Nullable String templateHash, @Nonnull String description) {}

  /** Every matched Deployment at one look. */
  private record RolloutSnapshot(
      @Nonnull Map<String, DeploymentRollout> deployments,
      @Nonnull List<String> unmatchedSelectors) {

    boolean isFinished() {
      return deployments.values().stream().allMatch(DeploymentRollout::finished);
    }

    @Nonnull
    String describe() {
      return deployments.values().stream()
          .map(DeploymentRollout::description)
          .collect(Collectors.joining("; "));
    }

    @Nonnull
    String describeUnfinished() {
      return deployments.values().stream()
          .filter(rollout -> !rollout.finished())
          .map(DeploymentRollout::description)
          .collect(Collectors.joining("; "));
    }
  }
}
