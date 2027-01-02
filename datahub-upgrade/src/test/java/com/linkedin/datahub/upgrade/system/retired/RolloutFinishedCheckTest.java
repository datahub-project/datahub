package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.datahub.upgrade.kubernetes.KubernetesApiAccessor;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.fabric8.kubernetes.api.model.LabelSelector;
import io.fabric8.kubernetes.api.model.Pod;
import io.fabric8.kubernetes.api.model.PodBuilder;
import io.fabric8.kubernetes.api.model.apps.Deployment;
import io.fabric8.kubernetes.api.model.apps.DeploymentBuilder;
import io.fabric8.kubernetes.client.KubernetesClientException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class RolloutFinishedCheckTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final String NAMESPACE = "datahub";
  private static final String GMS = "app.kubernetes.io/name=datahub-gms";
  private static final String MCE = "app.kubernetes.io/name=datahub-mce-consumer";
  private static final String MAE = "app.kubernetes.io/name=datahub-mae-consumer";
  private static final List<String> SELECTORS = List.of(GMS, MCE, MAE);
  private static final long WAIT_MS = 600_000;
  private static final long POLL_MS = 5_000;
  private static final String NEW = "new5f7";
  private static final String OLD = "old4c2";

  /** Deployments by selector, and pods by the Deployment they belong to. */
  private Map<String, Deployment> deployments;

  private Map<String, List<Pod>> pods;
  private KubernetesClientException apiFailure;

  /** Fails only the pod list, after the deployment list has answered. */
  private KubernetesClientException podsFailure;

  private KubernetesApiAccessor accessor;
  private long now;
  private int sleeps;
  private Runnable onSleep;
  private int lockRenewals;

  @BeforeMethod
  public void setUp() {
    deployments = new HashMap<>();
    pods = new HashMap<>();
    apiFailure = null;
    podsFailure = null;
    now = 1_000_000;
    sleeps = 0;
    onSleep = () -> {};
    lockRenewals = 0;
    accessor = mock(KubernetesApiAccessor.class);
    when(accessor.listDeployments(anyString(), eq(NAMESPACE)))
        .thenAnswer(
            invocation -> {
              failIfAsked();
              final Deployment deployment = deployments.get(invocation.<String>getArgument(0));
              return deployment == null ? List.of() : List.of(deployment);
            });
    when(accessor.listPods(any(LabelSelector.class), eq(NAMESPACE)))
        .thenAnswer(
            invocation -> {
              failIfAsked();
              if (podsFailure != null) {
                throw podsFailure;
              }
              final String app =
                  invocation.<LabelSelector>getArgument(0).getMatchLabels().get("app");
              return List.copyOf(pods.getOrDefault(app, List.of()));
            });
  }

  @Test
  public void testPassesAtOnceWhenEveryRolloutHasFinished() {
    finished("gms", 2, NEW);
    finished("mce", 1, NEW);
    finished("mae", 1, NEW);
    // An evicted pod of the old template has stopped and can't write.
    addPod("gms", pod(OLD, false, "Failed"));
    RetiredTombstoneRun run = run("run-1", false);

    assertTrue(check(false).skipReason(run).isEmpty());

    assertEquals(sleeps, 0);
    assertEquals(lockRenewals, 1);
    assertEquals(run.getReport().get(RolloutFinishedCheck.ROLLOUT_KEY), "FINISHED");
  }

  @Test
  public void testWaitsForARolloutStillInProgressAndRenewsTheLock() {
    rollingOut("gms", 2, NEW, OLD);
    finished("mce", 1, NEW);
    finished("mae", 1, NEW);
    onSleep =
        () -> {
          if (sleeps == 3) {
            finished("gms", 2, NEW);
          }
        };

    assertTrue(check(false).skipReason(run("run-1", false)).isEmpty());

    assertEquals(sleeps, 3);
    assertEquals(lockRenewals, 4);
  }

  @Test
  public void testWaitsForTerminatingPodsOfAnOlderTemplate() {
    // Deployment status is complete: it doesn't count the terminating pod.
    finished("gms", 2, NEW);
    addPod("gms", pod(OLD, true, "Running"));
    finished("mce", 1, NEW);
    // A terminating pod of the current template is fine.
    addPod("mce", pod(NEW, true, "Running"));
    finished("mae", 1, NEW);
    onSleep =
        () -> {
          if (sleeps == 2) {
            finished("gms", 2, NEW);
          }
        };

    assertTrue(check(false).skipReason(run("run-1", false)).isEmpty());

    assertEquals(sleeps, 2);
  }

  @Test
  public void testTimesOutAndSkipsTheRestOfTheRunEvenWithInCombinedJobSet() {
    finished("gms", 2, NEW);
    addPod("gms", pod(OLD, true, "Running"));
    RolloutFinishedCheck check = check(true);

    Optional<String> reason = check.skipReason(run("run-1", false));

    assertTrue(reason.isPresent());
    assertTrue(reason.get().contains("didn't finish within 600s"), reason.get());
    assertTrue(reason.get().contains(OLD), reason.get());
    assertEquals(sleeps, (int) (WAIT_MS / POLL_MS));

    // The pod is gone, but the run doesn't wait or delete again.
    finished("gms", 2, NEW);
    assertEquals(check.skipReason(run("run-1", false)), reason);
    assertEquals(sleeps, (int) (WAIT_MS / POLL_MS));

    // The next run tries again.
    assertTrue(check.skipReason(run("run-2", false)).isEmpty());
  }

  @Test
  public void testAnOldPodReappearingSkipsTheRestOfTheRun() {
    finished("gms", 2, NEW);
    RolloutFinishedCheck check = check(false);
    assertTrue(check.skipReason(run("run-1", false)).isEmpty());

    addPod("gms", pod(OLD, false, "Running"));
    Optional<String> reason = check.skipReason(run("run-1", false));

    assertTrue(reason.isPresent());
    assertTrue(reason.get().contains("changed after their rollouts finished"), reason.get());
    removePods("gms", OLD);
    assertEquals(check.skipReason(run("run-1", false)), reason);
    assertEquals(sleeps, 0);
  }

  @Test
  public void testRecheckStopsWhenTheTemplateChanged() {
    finished("gms", 2, NEW);
    RolloutFinishedCheck check = check(false);
    assertTrue(check.recheck(run("run-1", false)).isPresent(), "no wait has passed yet");
    assertTrue(check.skipReason(run("run-1", false)).isEmpty());
    assertTrue(check.recheck(run("run-1", false)).isEmpty());

    // A rollback to the previous version that finished between two looks.
    finished("gms", 2, OLD);
    Optional<String> reason = check.recheck(run("run-1", false));

    assertTrue(reason.isPresent());
    assertTrue(reason.get().contains("from " + NEW + " to " + OLD), reason.get());
    assertEquals(check.skipReason(run("run-1", false)), reason);
  }

  @Test
  public void testRequireStillFinishedSkipsTheTombstoneWhenTheTemplateChanged() {
    finished("gms", 2, NEW);
    RolloutFinishedCheck check = check(false);
    assertTrue(check.skipReason(run("run-1", false)).isEmpty());
    check.requireStillFinished(run("run-1", false));

    finished("gms", 2, OLD);
    RetiredTombstoneSkippedException e =
        expectThrows(
            RetiredTombstoneSkippedException.class,
            () -> check.requireStillFinished(run("run-1", false)));

    assertTrue(e.getReason().contains("from " + NEW + " to " + OLD), e.getReason());
    assertEquals(check.skipReason(run("run-1", false)), Optional.of(e.getReason()));
  }

  @Test
  public void testAForbiddenPodListFailsTheRestOfTheRun() {
    finished("gms", 2, NEW);
    podsFailure = new KubernetesClientException("pods is forbidden", 403, null);
    RolloutFinishedCheck check = check(false);

    assertThrows(KubernetesClientException.class, () -> check.skipReason(run("run-1", false)));
    // The deployments were listed; only the pod list was refused.
    verify(accessor).listDeployments(anyString(), eq(NAMESPACE));

    podsFailure = null;
    IllegalStateException later =
        expectThrows(IllegalStateException.class, () -> check.skipReason(run("run-1", false)));
    assertTrue(later.getCause() instanceof KubernetesClientException);
    assertEquals(sleeps, 0);
  }

  @Test
  public void testAnApiErrorAfterTheWaitFailsTheTombstone() {
    finished("gms", 2, NEW);
    RolloutFinishedCheck check = check(false);
    assertTrue(check.skipReason(run("run-1", false)).isEmpty());

    apiFailure = new KubernetesClientException("etcd unavailable", 500, null);

    assertThrows(KubernetesClientException.class, () -> check.recheck(run("run-1", false)));
  }

  @Test
  public void testOffKubernetesSkipsUnlessInCombinedJobIsSet() {
    Supplier<Optional<KubernetesApiAccessor>> accessorSupplier = noAccessorExpected();

    Optional<String> reason =
        check(false, false, accessorSupplier, SELECTORS, List.of(GMS))
            .skipReason(run("run-1", false));
    assertEquals(reason, Optional.of(RolloutFinishedCheck.NOT_ON_KUBERNETES_REASON));

    assertTrue(
        check(false, true, accessorSupplier, SELECTORS, List.of(GMS))
            .skipReason(run("run-1", false))
            .isEmpty());
  }

  @Test
  public void testOnlyOffKubernetesMayTheCombinedJobDelete() {
    Supplier<Optional<KubernetesApiAccessor>> accessorSupplier = noAccessorExpected();

    assertTrue(
        check(false, true, accessorSupplier, SELECTORS, List.of(GMS)).deletesInCombinedJob());
    assertFalse(
        check(false, false, accessorSupplier, SELECTORS, List.of(GMS)).deletesInCombinedJob());
    assertFalse(
        check(true, true, accessorSupplier, SELECTORS, List.of(GMS)).deletesInCombinedJob());
  }

  @Test
  public void testOnKubernetesWithoutAClientFails() {
    RolloutFinishedCheck check = check(true, true, Optional::empty, SELECTORS, List.of(GMS));

    assertThrows(IllegalStateException.class, () -> check.skipReason(run("run-1", false)));
  }

  @Test
  public void testASelectorThatMatchesNoDeploymentHasNothingToWaitFor() {
    // The consumers run inside GMS, so only GMS has a Deployment.
    finished("gms", 2, NEW);

    assertTrue(check(false).skipReason(run("run-1", false)).isEmpty());
    assertEquals(sleeps, 0);
  }

  @Test
  public void testSkipsWhenGmsMatchesNoDeploymentButTheConsumersDo() {
    // GMS's labels differ from the selector, for example after a nameOverride: without it the
    // finished consumers alone would let the delete through while old GMS pods still serve.
    finished("mce", 1, NEW);
    finished("mae", 1, NEW);

    Optional<String> reason = check(false).skipReason(run("run-1", false));

    assertTrue(reason.isPresent());
    assertTrue(reason.get().contains(GMS), reason.get());
    assertEquals(sleeps, 0);
  }

  @Test
  public void testWaitsForARequiredSelectorTheListLeavesOut() {
    rollingOut("gms", 2, NEW, OLD);
    finished("mce", 1, NEW);
    onSleep =
        () -> {
          if (sleeps == 2) {
            finished("gms", 2, NEW);
          }
        };

    assertTrue(
        check(true, false, () -> Optional.of(accessor), List.of(MCE), List.of(GMS))
            .skipReason(run("run-1", false))
            .isEmpty());

    assertEquals(sleeps, 2);
  }

  @Test
  public void testReportOnlyRecordsAMissingRequiredDeployment() {
    finished("mce", 1, NEW);
    RetiredTombstoneRun run = run("run-1", true);

    assertTrue(check(false).skipReason(run).isEmpty());

    assertEquals(run.getReport().get(RolloutFinishedCheck.ROLLOUT_KEY), "UNKNOWN");
    assertTrue(run.getReport().get(RolloutFinishedCheck.ROLLOUT_DETAIL_KEY).contains(GMS));
  }

  @Test
  public void testSkipsWhenNoSelectorMatchesAnyDeployment() {
    Optional<String> reason = check(false).skipReason(run("run-1", false));

    assertTrue(reason.isPresent());
    assertTrue(reason.get().contains("no Deployment matches"), reason.get());
    assertEquals(sleeps, 0);
  }

  @Test
  public void testReportOnlyRecordsTheStateWithoutWaiting() {
    rollingOut("gms", 2, NEW, OLD);
    RolloutFinishedCheck check = check(false);
    RetiredTombstoneRun run = run("run-1", true);

    assertTrue(check.skipReason(run).isEmpty());

    assertEquals(sleeps, 0);
    assertEquals(lockRenewals, 0);
    assertEquals(run.getReport().get(RolloutFinishedCheck.ROLLOUT_KEY), "NOT_FINISHED");
    assertTrue(run.getReport().get(RolloutFinishedCheck.ROLLOUT_DETAIL_KEY).contains(OLD));
  }

  @Test
  public void testReportOnlyRecordsWhyTheStateCouldNotBeRead() {
    apiFailure = new KubernetesClientException("pods is forbidden", 403, null);
    RetiredTombstoneRun run = run("run-1", true);

    assertTrue(check(false).skipReason(run).isEmpty());

    assertEquals(run.getReport().get(RolloutFinishedCheck.ROLLOUT_KEY), "UNKNOWN");
    assertTrue(
        run.getReport().get(RolloutFinishedCheck.ROLLOUT_DETAIL_KEY).contains("forbidden"),
        run.getReport().toString());

    RetiredTombstoneRun offKubernetes = run("run-1", true);
    assertTrue(
        check(false, false, noAccessorExpected(), SELECTORS, List.of(GMS))
            .skipReason(offKubernetes)
            .isEmpty());
    assertEquals(offKubernetes.getReport().get(RolloutFinishedCheck.ROLLOUT_KEY), "UNKNOWN");
  }

  @Test
  public void testOnlyTerminatingOrUnlabelledPodsAreNotFinished() {
    Deployment deployment = deployment("gms", 1, 1, 1);

    RolloutFinishedCheck.DeploymentRollout noPods =
        RolloutFinishedCheck.rolloutOf(deployment("gms", 0, 0, 0), List.of());
    assertTrue(noPods.finished());
    assertNull(noPods.templateHash());

    RolloutFinishedCheck.DeploymentRollout onlyTerminating =
        RolloutFinishedCheck.rolloutOf(deployment, List.of(pod(NEW, true, "Running")));
    assertFalse(onlyTerminating.finished());

    RolloutFinishedCheck.DeploymentRollout unlabelled =
        RolloutFinishedCheck.rolloutOf(
            deployment, List.of(pod(NEW, false, "Running"), pod(null, false, "Running")));
    assertFalse(unlabelled.finished());
  }

  private RolloutFinishedCheck check(final boolean inCombinedJob) {
    return check(true, inCombinedJob, () -> Optional.of(accessor), SELECTORS, List.of(GMS));
  }

  private RolloutFinishedCheck check(
      final boolean onKubernetes,
      final boolean inCombinedJob,
      final Supplier<Optional<KubernetesApiAccessor>> accessorSupplier,
      final List<String> selectors,
      final List<String> requiredSelectors) {
    return RolloutFinishedCheck.builder()
        .deploymentSelectors(selectors)
        .requiredDeploymentSelectors(requiredSelectors)
        .waitMs(WAIT_MS)
        .pollMs(POLL_MS)
        .progressLogIntervalMs(60_000)
        .inCombinedJob(inCombinedJob)
        .onKubernetes(onKubernetes)
        .accessorSupplier(accessorSupplier)
        .namespaceSupplier(() -> NAMESPACE)
        .clock(() -> now)
        .sleeper(
            millis -> {
              now += millis;
              sleeps++;
              onSleep.run();
            })
        .build();
  }

  private RetiredTombstoneRun run(final String runId, final boolean reportOnly) {
    return new RetiredTombstoneRun(
        OP_CONTEXT,
        runId,
        RetiredTombstone.ofEntityType("constraint", false),
        reportOnly,
        Map.of(),
        () -> {
          lockRenewals++;
          return true;
        });
  }

  private static Supplier<Optional<KubernetesApiAccessor>> noAccessorExpected() {
    return () -> {
      throw new AssertionError("Off Kubernetes the check must not create a client");
    };
  }

  private void failIfAsked() {
    if (apiFailure != null) {
      throw apiFailure;
    }
  }

  /** A complete rollout whose running pods all have {@code hash}. */
  private void finished(final String app, final int replicas, final String hash) {
    deployments.put(selectorOf(app), deployment(app, replicas, replicas, replicas));
    List<Pod> running = new ArrayList<>();
    for (int i = 0; i < replicas; i++) {
      running.add(pod(hash, false, "Running"));
    }
    pods.put(app, running);
  }

  /** One replica still on the old template. */
  private void rollingOut(
      final String app, final int replicas, final String newHash, final String oldHash) {
    deployments.put(selectorOf(app), deployment(app, replicas, replicas - 1, replicas));
    List<Pod> running = new ArrayList<>();
    for (int i = 0; i < replicas - 1; i++) {
      running.add(pod(newHash, false, "Running"));
    }
    running.add(pod(oldHash, false, "Running"));
    pods.put(app, running);
  }

  private void addPod(final String app, final Pod pod) {
    pods.computeIfAbsent(app, key -> new ArrayList<>()).add(pod);
  }

  private void removePods(final String app, final String hash) {
    pods.get(app)
        .removeIf(pod -> hash.equals(pod.getMetadata().getLabels().get("pod-template-hash")));
  }

  private static String selectorOf(final String app) {
    return switch (app) {
      case "gms" -> GMS;
      case "mce" -> MCE;
      case "mae" -> MAE;
      default -> throw new IllegalArgumentException(app);
    };
  }

  private static Deployment deployment(
      final String app, final int desired, final int updated, final int ready) {
    return new DeploymentBuilder()
        .withNewMetadata()
        .withName("datahub-" + app)
        .withGeneration(4L)
        .endMetadata()
        .withNewSpec()
        .withReplicas(desired)
        .withNewSelector()
        .withMatchLabels(Map.of("app", app))
        .endSelector()
        .endSpec()
        .withNewStatus()
        .withObservedGeneration(4L)
        .withReplicas(desired)
        .withUpdatedReplicas(updated)
        .withAvailableReplicas(ready)
        .withReadyReplicas(ready)
        .endStatus()
        .build();
  }

  private static Pod pod(final String hash, final boolean terminating, final String phase) {
    Map<String, String> labels = new HashMap<>();
    if (hash != null) {
      labels.put("pod-template-hash", hash);
    }
    return new PodBuilder()
        .withNewMetadata()
        .withName("pod-" + hash)
        .withLabels(labels)
        .withDeletionTimestamp(terminating ? "2026-12-11T10:00:00Z" : null)
        .endMetadata()
        .withNewStatus()
        .withPhase(phase)
        .endStatus()
        .build();
  }
}
