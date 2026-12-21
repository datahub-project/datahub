package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.PLATFORM;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.holders;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.instance;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.name;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class PlatformInstanceClaimServiceTest {

  private static final OperationContext SYSTEM =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final Urn CALLER_URN = UrnUtils.getUrn("urn:li:corpuser:ingestion");
  private static final OperationContext CALLER =
      TestOperationContexts.userContextNoSearchAuthorization(CALLER_URN);
  private static final Urn OTHER_URN = UrnUtils.getUrn("urn:li:corpuser:someone_else");
  private static final OperationContext OTHER =
      TestOperationContexts.userContextNoSearchAuthorization(OTHER_URN);

  /** May update and read every connection, and manage claims. */
  private static final ClaimAuthorizer ANYONE =
      new ClaimAuthorizer() {
        @Override
        public boolean mayUpdate(OperationContext caller, Urn connection, boolean exists) {
          return true;
        }

        @Override
        public boolean mayManage(OperationContext caller) {
          return true;
        }
      };

  /** An ingestion token: may update every connection, but not manage claims. */
  private static final ClaimAuthorizer INGESTION = (caller, connection, exists) -> true;

  private static final String OTHER_NAMESPACE = "postgres://pg-replica.internal:5432";
  private static final String UNPRESENTED_NAMESPACE = "postgres://pg-old.internal:5432";

  private Map<Urn, DataPlatformConnectionInfo> stored;
  private EntityService<?> entityService;
  private Map<Urn, Long> versions;
  private Set<Urn> removed;
  private List<MetadataChangeProposal> writes;
  private List<AuditStamp> stamps;
  private List<OperationContext> writeContexts;
  @Nullable private Runnable beforeNextWrite;
  private ConnectionClaimStore claimStore;
  private PlatformInstanceClaimService service;

  @BeforeMethod
  public void setUp() throws Exception {
    stored = new HashMap<>();
    versions = new HashMap<>();
    removed = new HashSet<>();
    writes = new ArrayList<>();
    stamps = new ArrayList<>();
    writeContexts = new ArrayList<>();
    beforeNextWrite = null;

    entityService = mock(EntityService.class);
    when(entityService.getLatestEnvelopedAspects(any(), any(), any(), anyBoolean()))
        .thenAnswer(
            invocation -> {
              Set<Urn> urns = invocation.getArgument(1);
              Map<Urn, List<EnvelopedAspect>> found = new HashMap<>();
              for (Urn urn : urns) {
                List<EnvelopedAspect> aspects = new ArrayList<>();
                DataPlatformConnectionInfo info = stored.get(urn);
                if (info != null) {
                  aspects.add(
                      new EnvelopedAspect()
                          .setName(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME)
                          .setValue(new Aspect(ClaimPlanner.copy(info).data()))
                          .setSystemMetadata(
                              new SystemMetadata().setVersion(String.valueOf(versions.get(urn)))));
                }
                if (removed.contains(urn)) {
                  aspects.add(
                      new EnvelopedAspect()
                          .setName(STATUS_ASPECT_NAME)
                          .setValue(new Aspect(new Status().setRemoved(true).data())));
                }
                if (!aspects.isEmpty()) {
                  found.put(urn, aspects);
                }
              }
              return found;
            });
    when(entityService.getLatestEnvelopedAspect(
            any(),
            eq(DATA_PLATFORM_CONNECTION_ENTITY_NAME),
            any(),
            eq(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME)))
        .thenAnswer(
            invocation -> {
              Urn urn = invocation.getArgument(2);
              DataPlatformConnectionInfo info = stored.get(urn);
              return info == null
                  ? null
                  : new EnvelopedAspect()
                      .setValue(new Aspect(ClaimPlanner.copy(info).data()))
                      .setSystemMetadata(
                          new SystemMetadata().setVersion(String.valueOf(versions.get(urn))));
            });
    when(entityService.getLatestAspect(any(), any(), eq(STATUS_ASPECT_NAME)))
        .thenAnswer(
            invocation ->
                removed.contains((Urn) invocation.getArgument(1))
                    ? new Status().setRemoved(true)
                    : null);
    // Both overloads behave as GMS does: a write that loses the version check is dropped without
    // an error unless its batch fails on rejection. The single-proposal overload never does.
    when(entityService.ingestProposal(
            any(OperationContext.class), any(MetadataChangeProposal.class), any(), anyBoolean()))
        .thenAnswer(
            invocation -> {
              apply(
                  invocation.getArgument(0),
                  invocation.getArgument(1),
                  invocation.getArgument(2),
                  false);
              return null;
            });
    when(entityService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), anyBoolean()))
        .thenAnswer(
            invocation -> {
              AspectsBatch batch = invocation.getArgument(1);
              for (MCPItem item : batch.getMCPItems()) {
                apply(
                    invocation.getArgument(0),
                    item.getMetadataChangeProposal(),
                    item.getAuditStamp(),
                    batch.failsOnRejection());
              }
              return List.of();
            });
    claimStore = mock(ConnectionClaimStore.class);
    when(claimStore.load()).thenAnswer(invocation -> listStored());
    when(claimStore.load(any(Urn.class)))
        .thenAnswer(
            invocation ->
                ConnectionClaimStore.resolveAliases(listStored()).stream()
                    .filter(claim -> claim.getUrn().equals(invocation.getArgument(0)))
                    .findFirst()
                    .orElse(null));
    service =
        new PlatformInstanceClaimService(
            SYSTEM,
            entityService,
            claimStore,
            (platform, namespace) -> !namespace.contains("UPPER"));
  }

  private void apply(
      OperationContext context,
      MetadataChangeProposal proposal,
      AuditStamp stamp,
      boolean failsOnRejection) {
    if (beforeNextWrite != null) {
      Runnable interleaved = beforeNextWrite;
      beforeNextWrite = null;
      interleaved.run();
    }
    Urn urn = proposal.getEntityUrn();
    String expected = proposal.getHeaders().get(HTTP_HEADER_IF_VERSION_MATCH);
    String actual = versions.containsKey(urn) ? String.valueOf(versions.get(urn)) : "-1";
    if (!actual.equals(expected)) {
      if (failsOnRejection) {
        throw new ValidationException(
            "Expected version " + expected + ", actual version " + actual);
      }
      return;
    }
    store(
        urn,
        GenericRecordUtils.deserializeAspect(
            proposal.getAspect().getValue(),
            proposal.getAspect().getContentType(),
            DataPlatformConnectionInfo.class));
    writes.add(proposal);
    stamps.add(stamp);
    writeContexts.add(context);
  }

  private void store(Urn urn, DataPlatformConnectionInfo info) {
    stored.put(urn, info);
    versions.merge(urn, 1L, Long::sum);
  }

  /** What the claim store lists: every claim whose connection is not soft-deleted. */
  private List<ConnectionClaim> listStored() {
    return stored.entrySet().stream()
        .filter(e -> !removed.contains(e.getKey()))
        .map(e -> ConnectionClaim.of(e.getKey(), e.getValue()))
        .toList();
  }

  private static ClaimIntent intent(String namespace, @Nullable String instance) {
    return new ClaimIntent(PLATFORM, namespace, instance(instance), "PROD", List.of());
  }

  private RunResult run(String pipeline, boolean complete, ClaimIntent... claims) {
    return service.reportRun(CALLER, ANYONE, pipeline, List.of(claims), complete, null, null);
  }

  private static List<String> namespaces(List<ClaimRelease> connections) {
    return connections.stream().map(ClaimRelease::namespace).toList();
  }

  private static List<String> urns(List<ClaimRelease> connections) {
    return connections.stream().map(ClaimRelease::urn).toList();
  }

  @Test
  public void testARunCreatesAndReportsItsClaims() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");

    RunResult result = run("sf-prod", true, claim);

    assertEquals(result.claims().size(), 1);
    ClaimOutcome outcome = result.claims().get(0);
    assertEquals(outcome.transition(), ClaimTransition.CREATE);
    assertEquals(outcome.status(), ClaimStatus.WRITTEN);
    assertEquals(writes.size(), 1);
    assertEquals(writes.get(0).getHeaders().get(HTTP_HEADER_IF_VERSION_MATCH), "-1");
    assertEquals(holders(stored.get(claim.connectionUrn())), List.of("sf-prod"));
  }

  @Test
  public void testAVersionConflictDecidesAgain() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    beforeNextWrite = () -> run("other", true, claim);

    RunResult result = run("sf-prod", true, claim);

    assertEquals(result.claims().get(0).transition(), ClaimTransition.JOIN);
    assertEquals(holders(stored.get(claim.connectionUrn())), List.of("other", "sf-prod"));
  }

  @Test
  public void testANonCanonicalNamespaceIsRefused() {
    RunResult result = run("sf-prod", true, intent("postgres://UPPER.internal:5432", "prod_a"));

    assertEquals(result.claims().get(0).status(), ClaimStatus.REJECTED_KEY);
    assertTrue(writes.isEmpty());
  }

  @Test
  public void testAnIncompleteRunReleasesNothing() {
    run("sf-prod", true, intent(OTHER_NAMESPACE, "prod_a"));
    int written = writes.size();

    RunResult result = run("sf-prod", false, intent(ClaimFixtures.NAMESPACE, "prod_a"));

    assertNotNull(result.notReleased());
    assertTrue(result.released().isEmpty() && result.retired().isEmpty());
    assertEquals(writes.size(), written + 1);
  }

  @Test
  public void testUnpresentedClaimsAreReleasedOrRetired() {
    run(
        "sf-prod",
        true,
        intent(ClaimFixtures.NAMESPACE, "prod_a"),
        intent(OTHER_NAMESPACE, "prod_a"));
    run("sf-usage", true, intent(OTHER_NAMESPACE, "prod_a"));

    RunResult result = run("sf-prod", true, intent("postgres://pg-third.internal:5432", "prod_a"));

    assertNull(result.notReleased());
    assertEquals(namespaces(result.retired()), List.of(ClaimFixtures.NAMESPACE));
    assertEquals(namespaces(result.released()), List.of(OTHER_NAMESPACE));
  }

  @Test
  public void testARunThatCannotListTheClaimsStillReportsTheOnesItWrote() {
    when(claimStore.load()).thenThrow(new IllegalStateException("storage is down"));

    RunResult result = run("sf-prod", true, intent(ClaimFixtures.NAMESPACE, "prod_a"));

    assertEquals(result.claims().get(0).transition(), ClaimTransition.CREATE);
    assertNotNull(result.notReleased());
    assertFalse(result.notReleased().contains("storage is down"));
  }

  @Test
  public void testASoftDeletedConnectionIsNotReclaimed() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    removed.add(claim.connectionUrn());

    RunResult result = run("sf-prod", true, claim);

    assertEquals(result.claims().get(0).status(), ClaimStatus.DELETED);
    assertTrue(writes.isEmpty());
  }

  @Test
  public void testAClaimTheCallerMayNotUpdateIsReportedAndNothingIsReleased() {
    ClaimIntent allowed = intent(ClaimFixtures.NAMESPACE, "prod_a");
    ClaimIntent refused = intent(OTHER_NAMESPACE, "prod_a");

    RunResult result =
        service.reportRun(
            CALLER,
            (caller, connection, exists) -> !connection.equals(refused.connectionUrn()),
            "sf-prod",
            List.of(allowed, refused),
            true,
            null,
            null);

    assertEquals(result.claims().get(0).transition(), ClaimTransition.CREATE);
    assertEquals(result.claims().get(1).status(), ClaimStatus.UNAUTHORIZED);
    // Listed once, among the claims, not again with the releases.
    assertTrue(result.unauthorized().isEmpty());
    assertNotNull(result.notReleased());
    assertEquals(writes.size(), 1);
  }

  @Test
  public void testARecipeThatLeavesAManualClaimsInstanceIsListedWithTheOneItUses() {
    ClaimIntent pinned = intent(ClaimFixtures.NAMESPACE, "prod_a");
    service.claimManually(CALLER, ANYONE, pinned);
    run("sf-prod", true, pinned);

    RunResult result = run("sf-prod", true, intent(ClaimFixtures.NAMESPACE, "prod_b"));

    assertEquals(result.claims().get(0).transition(), ClaimTransition.REJECTED);
    assertTrue(result.released().isEmpty());
    DataPlatformConnectionInfo claim = stored.get(pinned.connectionUrn());
    assertEquals(name(claim.getInstance()), "prod_a");
    assertEquals(ClaimFixtures.disagreeing(claim), List.of("sf-prod=prod_b"));
  }

  @Test
  public void testASoftDeletedConnectionDoesNotStopTheRunReleasing() {
    ClaimIntent deleted = intent(OTHER_NAMESPACE, "prod_a");
    ClaimIntent unpresented = intent(UNPRESENTED_NAMESPACE, "prod_a");
    run("sf-prod", true, deleted, unpresented);
    removed.add(deleted.connectionUrn());
    DataPlatformConnectionInfo deletedClaim = stored.get(deleted.connectionUrn());

    // The run still presents the soft-deleted connection, so its claim set is known.
    RunResult result = run("sf-prod", true, deleted);

    assertEquals(result.claims().get(0).status(), ClaimStatus.DELETED);
    assertNull(result.notReleased());
    assertEquals(namespaces(result.retired()), List.of(UNPRESENTED_NAMESPACE));
    assertEquals(stored.get(deleted.connectionUrn()), deletedClaim);
  }

  @Test
  public void testASoftDeletedConnectionTheRunOmitsIsNotReleased() {
    ClaimIntent deleted = intent(OTHER_NAMESPACE, "prod_a");
    ClaimIntent kept = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, deleted, kept);
    DataPlatformConnectionInfo deletedClaim = stored.get(deleted.connectionUrn());
    // Deleted right after the claims are listed: a release would change a claim nobody can see,
    // and restoring the connection would not bring it back.
    when(claimStore.load())
        .thenAnswer(
            invocation -> {
              List<ConnectionClaim> listed = listStored();
              removed.add(deleted.connectionUrn());
              return listed;
            });

    RunResult result = run("sf-prod", true, kept);

    assertTrue(result.released().isEmpty());
    assertTrue(result.retired().isEmpty());
    assertEquals(stored.get(deleted.connectionUrn()), deletedClaim);
  }

  @Test
  public void testAReleaseRefusedOnAClaimTheCallerMayNotReadDoesNotNameIt() {
    ClaimIntent hidden = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, hidden);
    int written = writes.size();

    // May update every connection but read none: the participant was reported by another actor,
    // so the release is refused, and naming the claim would reveal it.
    RunResult result =
        service.reportRun(
            OTHER,
            new ClaimAuthorizer() {
              @Override
              public boolean mayUpdate(OperationContext caller, Urn connection, boolean exists) {
                return true;
              }

              @Override
              public boolean mayRead(OperationContext caller, Urn connection) {
                return false;
              }
            },
            "sf-prod",
            List.of(),
            true,
            null,
            null);

    assertTrue(result.unauthorized().isEmpty());
    assertEquals(writes.size(), written);
  }

  @Test
  public void testWritesKeepTheCallerInTheAuditStamp() {
    run("sf-prod", true, intent(ClaimFixtures.NAMESPACE, "prod_a"));

    assertEquals(stamps.get(0).getActor(), CALLER_URN);
    assertTrue(writeContexts.get(0).isSystemAuth());
  }

  @Test
  public void testUnclaimWithdrawsAManualClaimNoRecipeHolds() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    service.claimManually(CALLER, ANYONE, claim);

    ClaimOutcome outcome = service.unclaim(CALLER, ANYONE, claim.connectionUrn()).outcome();

    assertEquals(outcome.transition(), ClaimTransition.WITHDRAW);
    assertEquals(outcome.status(), ClaimStatus.WRITTEN);
    assertFalse(stored.get(claim.connectionUrn()).hasInstance());
  }

  @Test
  public void testAManualClaimTheCallerMayNotUpdateIsRefused() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");

    ClaimOutcome outcome =
        service.claimManually(CALLER, (c, urn, exists) -> false, claim).outcome();

    assertEquals(outcome.status(), ClaimStatus.UNAUTHORIZED);
    assertTrue(writes.isEmpty());
  }

  @Test
  public void testAnUnclaimTheCallerMayNotUpdateIsRefused() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    service.claimManually(CALLER, ANYONE, claim);
    int written = writes.size();

    ClaimOutcome outcome =
        service.unclaim(CALLER, (c, urn, exists) -> false, claim.connectionUrn()).outcome();

    assertEquals(outcome.status(), ClaimStatus.UNAUTHORIZED);
    assertEquals(writes.size(), written);
  }

  @Test
  public void testAClaimUnderAnotherPlatformsNamespaceIsRefused() {
    ClaimIntent mismatched =
        new ClaimIntent(
            UrnUtils.getUrn("urn:li:dataPlatform:postgresql"),
            ClaimFixtures.NAMESPACE,
            null,
            "PROD",
            List.of());

    RunResult result = run("sf-prod", true, mismatched);
    ClaimOutcome manual = service.claimManually(CALLER, ANYONE, mismatched).outcome();

    assertEquals(result.claims().get(0).status(), ClaimStatus.REJECTED_KEY);
    assertEquals(manual.status(), ClaimStatus.REJECTED_KEY);
    assertTrue(writes.isEmpty());
  }

  @Test
  public void testAManualClaimOnASoftDeletedConnectionIsRefused() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    removed.add(claim.connectionUrn());

    ClaimOutcome outcome = service.claimManually(CALLER, ANYONE, claim).outcome();

    assertEquals(outcome.status(), ClaimStatus.DELETED);
    assertTrue(writes.isEmpty());
  }

  @Test
  public void testACallerWhoMayNotUpdateIsNotToldAConnectionIsSoftDeleted() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    removed.add(claim.connectionUrn());

    RunResult result =
        service.reportRun(
            CALLER,
            (caller, connection, exists) -> false,
            "sf-prod",
            List.of(claim),
            true,
            null,
            null);
    ClaimOutcome manual =
        service.claimManually(CALLER, (caller, connection, exists) -> false, claim).outcome();

    assertEquals(result.claims().get(0).status(), ClaimStatus.UNAUTHORIZED);
    assertEquals(manual.status(), ClaimStatus.UNAUTHORIZED);
  }

  @Test
  public void testARunRecordsWhoReportedItsPipeline() {
    run("sf-prod", true, intent(ClaimFixtures.NAMESPACE, "prod_a"));

    DataPlatformConnectionInfo claim =
        stored.get(intent(ClaimFixtures.NAMESPACE, null).connectionUrn());
    assertEquals(claim.getParticipants().get(0).getReportedBy(), CALLER_URN);
  }

  @Test
  public void testAnotherActorCannotMoveAPipelineItDoesNotRun() {
    run("sf-prod", true, intent(ClaimFixtures.NAMESPACE, "prod_a"));
    int written = writes.size();

    RunResult result =
        service.reportRun(
            OTHER,
            INGESTION,
            "sf-prod",
            List.of(intent(ClaimFixtures.NAMESPACE, "attacker")),
            true,
            null,
            null);

    assertEquals(result.claims().get(0).status(), ClaimStatus.UNAUTHORIZED);
    assertEquals(writes.size(), written);
    assertEquals(
        name(stored.get(intent(ClaimFixtures.NAMESPACE, null).connectionUrn()).getInstance()),
        "prod_a");
    // The usual cause is a recipe moved to a new token, which no entity privilege fixes.
    assertNotNull(result.claims().get(0).notice(ClaimNotice.Kind.ERROR));
  }

  @Test
  public void testARefusalSaysNothingAboutAClaimTheCallerMayNotRead() {
    run("sf-prod", true, intent(ClaimFixtures.NAMESPACE, "prod_a"));
    ClaimAuthorizer writeOnly =
        new ClaimAuthorizer() {
          @Override
          public boolean mayUpdate(OperationContext caller, Urn connection, boolean exists) {
            return true;
          }

          @Override
          public boolean mayRead(OperationContext caller, Urn connection) {
            return false;
          }
        };

    RunResult result =
        service.reportRun(
            OTHER,
            writeOnly,
            "sf-prod",
            List.of(intent(ClaimFixtures.NAMESPACE, "prod_a")),
            true,
            null,
            null);

    // Otherwise a caller could find out which pipelines are on a connection by trying names.
    assertEquals(result.claims().get(0).status(), ClaimStatus.UNAUTHORIZED);
    assertEquals(result.claims().get(0).notices(), List.of());
  }

  @Test
  public void testAnotherActorCannotReleaseAPipelineItDoesNotRun() {
    run("sf-prod", true, intent(ClaimFixtures.NAMESPACE, "prod_a"));
    int written = writes.size();

    RunResult result = service.reportRun(OTHER, INGESTION, "sf-prod", List.of(), true, null, null);

    assertEquals(writes.size(), written);
    assertEquals(result.released(), List.of());
    assertEquals(result.retired(), List.of());
    assertNotNull(result.unauthorized().get(0).reason());
  }

  @Test
  public void testAManagerMayReportForAPipelineAnotherActorRan() {
    run("sf-prod", true, intent(ClaimFixtures.NAMESPACE, "prod_a"));

    RunResult result =
        service.reportRun(
            OTHER,
            ANYONE,
            "sf-prod",
            List.of(intent(ClaimFixtures.NAMESPACE, "prod_b")),
            true,
            null,
            null);

    assertEquals(result.claims().get(0).transition(), ClaimTransition.MOVE);
    DataPlatformConnectionInfo claim =
        stored.get(intent(ClaimFixtures.NAMESPACE, null).connectionUrn());
    assertEquals(claim.getParticipants().get(0).getReportedBy(), OTHER_URN);
  }

  @Test
  public void testAWriterWhoMayNotReadIsNotToldWhatTheClaimSays() {
    run("team-secret", true, intent(ClaimFixtures.NAMESPACE, "secret_instance"));
    ClaimAuthorizer writeOnly =
        new ClaimAuthorizer() {
          @Override
          public boolean mayUpdate(OperationContext caller, Urn connection, boolean exists) {
            return true;
          }

          @Override
          public boolean mayRead(OperationContext caller, Urn connection) {
            return false;
          }
        };

    ClaimOutcome outcome =
        service
            .reportRun(
                CALLER,
                writeOnly,
                "sf-prod",
                List.of(intent(ClaimFixtures.NAMESPACE, "prod_a")),
                true,
                null,
                null)
            .claims()
            .get(0);

    // It still learns that recipes disagree, since its own instance does not resolve.
    String text = outcome.notice(ClaimNotice.Kind.CONFLICTED);
    assertNotNull(text);
    assertFalse(text.contains("team-secret") || text.contains("secret_instance"), text);
  }

  @Test
  public void testAnOperatorsWriteReturnsTheClaimAsItNowStands() {
    run("sf-prod", true, intent(ClaimFixtures.NAMESPACE, "prod_a"));
    ClaimIntent pin = intent(ClaimFixtures.NAMESPACE, "prod_b");

    ClaimChange pinned = service.claimManually(CALLER, ANYONE, pin);
    ClaimChange again = service.claimManually(CALLER, ANYONE, pin);
    ClaimChange removed = service.unclaim(CALLER, ANYONE, pin.connectionUrn());

    assertEquals(pinned.claim().getInstance(), "prod_b");
    assertEquals(pinned.claim().getOrigin(), "MANUAL");
    assertEquals(again.outcome().status(), ClaimStatus.UNCHANGED);
    assertEquals(again.claim(), pinned.claim());
    assertEquals(removed.claim().getInstance(), "prod_a");
    assertTrue(removed.claim().getParticipants().get(0).isHolds());
  }

  @Test
  public void testAManualClaimNeedsTheManagePrivilege() {
    ClaimOutcome outcome =
        service
            .claimManually(CALLER, INGESTION, intent(ClaimFixtures.NAMESPACE, "prod_a"))
            .outcome();

    assertEquals(outcome.status(), ClaimStatus.UNAUTHORIZED);
    assertTrue(stored.isEmpty());
  }

  @Test
  public void testARejectedKeySaysWhichSideHasOlderKeyRules() {
    ClaimIntent stale = intent("postgres://UPPER.internal:5432", "prod_a");
    int server = com.linkedin.metadata.connectionregistry.ConnectionKeys.NORMALIZER_VERSION;

    String newerClient =
        service
            .reportRun(CALLER, ANYONE, "sf-prod", List.of(stale), true, null, server + 1)
            .claims()
            .get(0)
            .notice(ClaimNotice.Kind.ERROR);
    String olderClient =
        service
            .reportRun(CALLER, ANYONE, "sf-prod", List.of(stale), true, null, server - 1)
            .claims()
            .get(0)
            .notice(ClaimNotice.Kind.ERROR);

    assertTrue(newerClient.contains("upgrade DataHub"));
    assertTrue(olderClient.contains("upgrade the client"));
  }

  @Test
  public void testARunCountsItsClaimsAndReleasesByStatus() {
    MeterRegistry registry = SYSTEM.getMetricUtils().orElseThrow().getRegistry();
    double written = count(registry, "datahub.platform_instance.claims", "WRITTEN");
    double rejected = count(registry, "datahub.platform_instance.claims", "REJECTED_KEY");
    run("sf-prod", true, intent(ClaimFixtures.NAMESPACE, "prod_a"));
    double released = count(registry, "datahub.platform_instance.releases", "RETIRED");

    run("sf-prod", true, intent("snowflake://UPPER", "prod_a"));
    run("sf-prod", true);

    assertEquals(count(registry, "datahub.platform_instance.claims", "WRITTEN"), written + 1);
    assertEquals(count(registry, "datahub.platform_instance.claims", "REJECTED_KEY"), rejected + 1);
    assertEquals(count(registry, "datahub.platform_instance.releases", "RETIRED"), released + 1);
  }

  private static double count(MeterRegistry registry, String name, String status) {
    Counter counter = registry.find(name).tag("status", status).counter();
    return counter == null ? 0 : counter.count();
  }

  @Test
  public void testARunReadsItsClaimsInOneBatch() throws Exception {
    run("sf-prod", true, intent(ClaimFixtures.NAMESPACE, "prod_a"));
    clearInvocations(entityService);

    run(
        "sf-prod",
        true,
        intent(ClaimFixtures.NAMESPACE, "prod_a"),
        intent(OTHER_NAMESPACE, "prod_a"));

    verify(entityService, never())
        .getLatestEnvelopedAspect(
            any(), any(), any(), eq(DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME));
    verify(entityService, never()).getLatestAspect(any(), any(), eq(STATUS_ASPECT_NAME));
  }

  @Test
  public void testAFailedWriteDoesNotTellTheClientWhy() {
    beforeNextWrite =
        () -> {
          throw new IllegalStateException("jdbc:mysql://db-internal:3306 refused the write");
        };

    RunResult result = run("sf-prod", true, intent(ClaimFixtures.NAMESPACE, "prod_a"));

    ClaimOutcome outcome = result.claims().get(0);
    assertEquals(outcome.status(), ClaimStatus.FAILED);
    assertNotNull(outcome.notice(ClaimNotice.Kind.ERROR));
    assertFalse(outcome.notice(ClaimNotice.Kind.ERROR).contains("jdbc"));
    assertTrue(
        result.failed().stream()
            .noneMatch(failure -> String.valueOf(failure.reason()).contains("jdbc")));
  }

  @Test
  public void testAReleaseNamesOnlyTheClaimsTheCallerMayRead() {
    ClaimIntent readable = intent(ClaimFixtures.NAMESPACE, "prod_a");
    ClaimIntent hidden = intent(OTHER_NAMESPACE, "prod_a");
    run("sf-prod", true, readable, hidden);
    int written = writes.size();

    RunResult result =
        service.reportRun(
            CALLER,
            new ClaimAuthorizer() {
              @Override
              public boolean mayUpdate(OperationContext caller, Urn connection, boolean exists) {
                return false;
              }

              @Override
              public boolean mayRead(OperationContext caller, Urn connection) {
                return connection.equals(readable.connectionUrn());
              }
            },
            "sf-prod",
            List.of(),
            true,
            null,
            null);

    // Not even a count of the others: any caller may name any pipeline, so a count would tell
    // them that claims they cannot read exist.
    assertEquals(urns(result.unauthorized()), List.of(readable.connectionUrn().toString()));
    assertFalse(urns(result.unauthorized()).contains(hidden.connectionUrn().toString()));
    assertEquals(writes.size(), written);
  }

  @Test
  public void testAWriteThatKeepsLosingTheRaceIsReportedAsFailed() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, claim);
    keepLosingTheRace(claim.connectionUrn());

    RunResult result = run("other", true, claim);

    assertEquals(result.claims().get(0).status(), ClaimStatus.FAILED);
    assertNotEquals(result.claims().get(0).status(), ClaimStatus.WRITTEN);
    assertEquals(holders(stored.get(claim.connectionUrn())), List.of("sf-prod"));
    assertNotNull(result.notReleased());
  }

  @Test
  public void testAFailedWriteKeepsTheWarningItsPlanComputed() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, claim);
    keepLosingTheRace(claim.connectionUrn());

    RunResult result = run("other", true, intent(ClaimFixtures.NAMESPACE, "prod_b"));

    ClaimOutcome outcome = result.claims().get(0);
    assertEquals(outcome.status(), ClaimStatus.FAILED);
    assertNotNull(outcome.notice(ClaimNotice.Kind.CONFLICTED));
  }

  /** Another writer changes the claim before each of this run's writes. */
  private void keepLosingTheRace(Urn urn) {
    beforeNextWrite =
        new Runnable() {
          @Override
          public void run() {
            versions.merge(urn, 1L, Long::sum);
            beforeNextWrite = this;
          }
        };
  }

  @Test
  public void testACallerWhoMayOnlyCreateCannotJoinAClaimMadeMeanwhile() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    // Another recipe creates the claim between this run's check and its write.
    beforeNextWrite = () -> run("other", true, claim);

    RunResult result =
        service.reportRun(
            CALLER,
            (caller, connection, exists) -> !exists,
            "sf-prod",
            List.of(claim),
            true,
            null,
            null);

    assertEquals(result.claims().get(0).status(), ClaimStatus.UNAUTHORIZED);
    assertEquals(holders(stored.get(claim.connectionUrn())), List.of("other"));
  }

  @Test
  public void testAnOversizedOrUnnamedRunIsRefusedBeforeStorageIsRead() {
    List<ClaimIntent> tooMany =
        java.util.stream.IntStream.range(0, 1_001)
            .mapToObj(
                i -> ClaimIntent.of("postgres", "postgres://h" + i + ":5432", "a", null, null))
            .toList();
    Set<Urn> tooManyPlatforms =
        java.util.stream.IntStream.range(0, 101)
            .mapToObj(i -> ClaimIntent.platformUrn("p" + i))
            .collect(java.util.stream.Collectors.toSet());
    org.mockito.Mockito.clearInvocations(entityService);

    for (org.testng.Assert.ThrowingRunnable run :
        List.<org.testng.Assert.ThrowingRunnable>of(
            () -> service.reportRun(CALLER, ANYONE, " ", List.of(), true, null, null),
            () -> service.reportRun(CALLER, ANYONE, null, List.of(), true, null, null),
            () -> service.reportRun(CALLER, ANYONE, "p".repeat(2_000), List.of(), true, null, null),
            () -> service.reportRun(CALLER, ANYONE, "sf-prod", tooMany, true, null, null),
            () ->
                service.reportRun(
                    CALLER, ANYONE, "sf-prod", List.of(), true, tooManyPlatforms, null))) {
      org.testng.Assert.assertThrows(InvalidClaimRequest.class, run);
    }
    org.mockito.Mockito.verifyNoInteractions(entityService);
  }

  /** May update every connection and read none. */
  private static final ClaimAuthorizer BLIND =
      new ClaimAuthorizer() {
        @Override
        public boolean mayUpdate(OperationContext caller, Urn connection, boolean exists) {
          return true;
        }

        @Override
        public boolean mayRead(OperationContext caller, Urn connection) {
          return false;
        }
      };

  @Test
  public void testAReleaseTheCallerMayNotReadIsWrittenButNotNamed() {
    ClaimIntent retired = intent(ClaimFixtures.NAMESPACE, "prod_a");
    ClaimIntent shared = intent(OTHER_NAMESPACE, "prod_a");
    run("sf-prod", true, retired, shared);
    run("other", true, shared);
    MeterRegistry registry = SYSTEM.getMetricUtils().orElseThrow().getRegistry();
    double counted = count(registry, "datahub.platform_instance.releases", "RETIRED");

    RunResult result = service.reportRun(CALLER, BLIND, "sf-prod", List.of(), true, null, null);

    assertTrue(holders(stored.get(retired.connectionUrn())).isEmpty());
    assertEquals(holders(stored.get(shared.connectionUrn())), List.of("other"));
    assertTrue(result.retired().isEmpty());
    assertTrue(result.released().isEmpty());
    // GMS's own metrics are for its operator and still count it.
    assertEquals(count(registry, "datahub.platform_instance.releases", "RETIRED"), counted + 1);
  }

  @Test
  public void testAFailedReleaseTheCallerMayNotReadIsNotNamed() {
    run("sf-prod", true, intent(ClaimFixtures.NAMESPACE, "prod_a"));
    beforeNextWrite =
        () -> {
          throw new IllegalStateException("storage is down");
        };

    RunResult result = service.reportRun(CALLER, BLIND, "sf-prod", List.of(), true, null, null);

    assertTrue(result.failed().isEmpty());
  }

  @Test
  public void testReleasingAPipelineTakesItOffOnlyTheNamedClaims() {
    ClaimIntent only = intent(ClaimFixtures.NAMESPACE, "prod_a");
    ClaimIntent shared = intent(OTHER_NAMESPACE, "prod_a");
    run("sf-prod", true, only, shared);
    run("sf-usage", true, shared);

    RunResult result =
        service.releasePipeline(CALLER, ANYONE, "sf-prod", List.of(only.connectionUrn()), false);

    assertEquals(namespaces(result.retired()), List.of(ClaimFixtures.NAMESPACE));
    assertTrue(result.released().isEmpty());
    assertEquals(holders(stored.get(shared.connectionUrn())), List.of("sf-prod", "sf-usage"));
  }

  @Test
  public void testReleasingTheLastHolderHandsTheClaimToTheRecipesThatDisagreed() {
    // A wrong recipe claimed first and was deleted; the right ones were listed as disagreeing.
    ClaimIntent wrong = intent(ClaimFixtures.NAMESPACE, "wrong");
    ClaimIntent right = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("deleted", true, wrong);
    run("sf-prod", true, right);
    run("sf-usage", true, right);
    List<Urn> connection = List.of(right.connectionUrn());

    RunResult planned = service.releasePipeline(CALLER, ANYONE, "deleted", connection, true);
    RunResult result = service.releasePipeline(CALLER, ANYONE, "deleted", connection, false);

    DataPlatformConnectionInfo claim = stored.get(right.connectionUrn());
    assertEquals(claim.getInstance(), right.instance());
    assertEquals(claim.getState(), DataPlatformConnectionClaimState.ACTIVE);
    assertEquals(holders(claim), List.of("sf-prod", "sf-usage"));
    assertTrue(claim.isEstablished());
    assertEquals(namespaces(result.released()), List.of(ClaimFixtures.NAMESPACE));
    assertEquals(namespaces(planned.released()), namespaces(result.released()));
  }

  @Test
  public void testARunThatStopsPresentingAServerLeavesTheClaimRetired() {
    // Unlike an operator's release, a run may miss a server for one day: consumers keep the
    // instance they resolve until the recipe that disagrees runs again.
    run("first", true, intent(ClaimFixtures.NAMESPACE, "prod_a"));
    run("second", true, intent(ClaimFixtures.NAMESPACE, "prod_b"));

    run("first", true);

    DataPlatformConnectionInfo claim =
        stored.get(intent(ClaimFixtures.NAMESPACE, "prod_a").connectionUrn());
    assertEquals(claim.getState(), DataPlatformConnectionClaimState.RETIRED);
    assertEquals(claim.getInstance(), intent(ClaimFixtures.NAMESPACE, "prod_a").instance());
  }

  @Test
  public void testReleasingTheLastHolderPicksNoWinnerAmongRecipesThatDisagree() {
    ClaimIntent wrong = intent(ClaimFixtures.NAMESPACE, "wrong");
    run("deleted", true, wrong);
    run("sf-prod", true, intent(ClaimFixtures.NAMESPACE, "prod_a"));
    run("sf-usage", true, intent(ClaimFixtures.NAMESPACE, "prod_b"));

    RunResult result =
        service.releasePipeline(CALLER, ANYONE, "deleted", List.of(wrong.connectionUrn()), false);

    assertEquals(namespaces(result.retired()), List.of(ClaimFixtures.NAMESPACE));
    assertEquals(stored.get(wrong.connectionUrn()).getInstance(), wrong.instance());
  }

  @Test
  public void testReleasingAPipelineEverywhereUsesTheClaimsListingIt() {
    ClaimIntent only = intent(ClaimFixtures.NAMESPACE, "prod_a");
    ClaimIntent shared = intent(OTHER_NAMESPACE, "prod_a");
    run("sf-prod", true, only, shared);
    run("sf-usage", true, shared);

    RunResult result = service.releasePipeline(CALLER, ANYONE, "sf-prod", null, false);

    assertEquals(namespaces(result.retired()), List.of(ClaimFixtures.NAMESPACE));
    assertEquals(namespaces(result.released()), List.of(OTHER_NAMESPACE));
    assertEquals(holders(stored.get(shared.connectionUrn())), List.of("sf-usage"));
  }

  @Test
  public void testAReleaseTheCallerMayNotUpdateIsRefused() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, claim);
    int written = writes.size();

    RunResult result =
        service.releasePipeline(
            CALLER,
            new ClaimAuthorizer() {
              @Override
              public boolean mayUpdate(OperationContext caller, Urn connection, boolean exists) {
                return false;
              }

              @Override
              public boolean mayRead(OperationContext caller, Urn connection) {
                return true;
              }
            },
            "sf-prod",
            List.of(claim.connectionUrn()),
            false);

    assertEquals(
        result.unauthorized().stream().map(ClaimRelease::urn).toList(),
        List.of(claim.connectionUrn().toString()));
    assertEquals(writes.size(), written);
  }

  @Test
  public void testADryRunReleaseReportsWhatItWouldReleaseAndWritesNothing() {
    ClaimIntent only = intent(ClaimFixtures.NAMESPACE, "prod_a");
    ClaimIntent shared = intent(OTHER_NAMESPACE, "prod_a");
    run("sf-prod", true, only, shared);
    run("sf-usage", true, shared);
    int written = writes.size();

    RunResult result =
        service.releasePipeline(
            CALLER, ANYONE, "sf-prod", List.of(only.connectionUrn(), shared.connectionUrn()), true);

    assertEquals(namespaces(result.retired()), List.of(ClaimFixtures.NAMESPACE));
    assertEquals(namespaces(result.released()), List.of(OTHER_NAMESPACE));
    assertEquals(writes.size(), written);
    assertEquals(holders(stored.get(only.connectionUrn())), List.of("sf-prod"));
    assertEquals(holders(stored.get(shared.connectionUrn())), List.of("sf-prod", "sf-usage"));
  }

  @Test
  public void testAPipelineReleaseTheCallerMayNotReadIsWrittenButNotNamed() {
    ClaimIntent retired = intent(ClaimFixtures.NAMESPACE, "prod_a");
    ClaimIntent shared = intent(OTHER_NAMESPACE, "prod_a");
    run("sf-prod", true, retired, shared);
    run("other", true, shared);

    for (boolean dryRun : List.of(true, false)) {
      RunResult result = service.releasePipeline(CALLER, BLIND, "sf-prod", null, dryRun);

      assertTrue(result.retired().isEmpty(), "dryRun=" + dryRun);
      assertTrue(result.released().isEmpty(), "dryRun=" + dryRun);
    }
    assertTrue(holders(stored.get(retired.connectionUrn())).isEmpty());
    assertEquals(holders(stored.get(shared.connectionUrn())), List.of("other"));
  }

  @Test
  public void testAPipelineReleaseNamesOnlyTheClaimsTheCallerMayRead() {
    ClaimIntent readable = intent(ClaimFixtures.NAMESPACE, "prod_a");
    ClaimIntent hidden = intent(OTHER_NAMESPACE, "prod_a");
    run("sf-prod", true, readable, hidden);

    RunResult result =
        service.releasePipeline(
            CALLER,
            new ClaimAuthorizer() {
              @Override
              public boolean mayUpdate(OperationContext caller, Urn connection, boolean exists) {
                return false;
              }

              @Override
              public boolean mayRead(OperationContext caller, Urn connection) {
                return connection.equals(readable.connectionUrn());
              }
            },
            "sf-prod",
            null,
            false);

    assertEquals(urns(result.unauthorized()), List.of(readable.connectionUrn().toString()));
  }

  @Test
  public void testAnOversizedOrUnnamedReleaseIsRefusedBeforeStorageIsRead() {
    List<Urn> tooMany =
        java.util.stream.IntStream.range(0, 1_001)
            .mapToObj(i -> Urn.createFromTuple("dataPlatformConnection", "c" + i))
            .toList();
    org.mockito.Mockito.clearInvocations(entityService);

    for (org.testng.Assert.ThrowingRunnable release :
        List.<org.testng.Assert.ThrowingRunnable>of(
            () -> service.releasePipeline(CALLER, ANYONE, " ", null, false),
            () -> service.releasePipeline(CALLER, ANYONE, "p".repeat(2_000), null, false),
            () -> service.releasePipeline(CALLER, ANYONE, "sf-prod", tooMany, false))) {
      org.testng.Assert.assertThrows(InvalidClaimRequest.class, release);
    }
    org.mockito.Mockito.verifyNoInteractions(entityService);
  }

  @Test
  public void testAnAliasOfAClaimedServerIsWritten() {
    ClaimIntent target = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, target);
    Urn alias = intent(OTHER_NAMESPACE, null).connectionUrn();

    ClaimChange change =
        service.addAlias(CALLER, ANYONE, PLATFORM, OTHER_NAMESPACE, target.connectionUrn());

    assertEquals(change.outcome().transition(), ClaimTransition.CREATE);
    assertEquals(change.outcome().status(), ClaimStatus.WRITTEN);
    // The answer shows the alias as it resolves, not as an empty claim.
    assertEquals(change.claim().getAliasOf(), target.connectionUrn());
    assertEquals(change.claim().getInstance(), "prod_a");
    assertEquals(stored.get(alias).getAliasOf(), target.connectionUrn());
  }

  @Test
  public void testAnAliasOfAnUnclaimedOrSoftDeletedServerIsRefused() {
    ClaimIntent target = intent(ClaimFixtures.NAMESPACE, "prod_a");

    ClaimOutcome unclaimed =
        service
            .addAlias(CALLER, ANYONE, PLATFORM, OTHER_NAMESPACE, target.connectionUrn())
            .outcome();
    run("sf-prod", true, target);
    removed.add(target.connectionUrn());
    int written = writes.size();
    ClaimOutcome softDeleted =
        service
            .addAlias(CALLER, ANYONE, PLATFORM, OTHER_NAMESPACE, target.connectionUrn())
            .outcome();

    assertEquals(unclaimed.transition(), ClaimTransition.REJECTED);
    assertEquals(softDeleted.status(), ClaimStatus.DELETED);
    assertEquals(writes.size(), written);
  }

  @Test
  public void testRemovingAnAliasWithdrawsIt() {
    ClaimIntent target = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, target);
    Urn alias = intent(OTHER_NAMESPACE, null).connectionUrn();
    service.addAlias(CALLER, ANYONE, PLATFORM, OTHER_NAMESPACE, target.connectionUrn());

    ClaimOutcome outcome = service.removeAlias(CALLER, ANYONE, alias).outcome();

    assertEquals(outcome.transition(), ClaimTransition.WITHDRAW);
    assertFalse(stored.get(alias).hasAliasOf());
  }

  @Test
  public void testAnAliasTheCallerMayNotUpdateIsRefused() {
    ClaimIntent target = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, target);
    int written = writes.size();
    ClaimAuthorizer nobody = (c, urn, exists) -> false;

    ClaimOutcome added =
        service
            .addAlias(CALLER, nobody, PLATFORM, OTHER_NAMESPACE, target.connectionUrn())
            .outcome();
    ClaimOutcome removedAlias =
        service
            .removeAlias(CALLER, nobody, intent(OTHER_NAMESPACE, null).connectionUrn())
            .outcome();

    assertEquals(added.status(), ClaimStatus.UNAUTHORIZED);
    assertEquals(removedAlias.status(), ClaimStatus.UNAUTHORIZED);
    assertEquals(writes.size(), written);
  }

  @Test
  public void testAnAliasOfAServerTheCallerMayNotReadLooksUnclaimed() {
    ClaimIntent target = intent(ClaimFixtures.NAMESPACE, "prod_a");
    ClaimIntent missing = intent("postgres://pg-none.internal:5432", "prod_a");
    run("sf-prod", true, target);
    int written = writes.size();
    ClaimAuthorizer updateOnly =
        new ClaimAuthorizer() {
          @Override
          public boolean mayUpdate(OperationContext caller, Urn connection, boolean exists) {
            return true;
          }

          @Override
          public boolean mayRead(OperationContext caller, Urn connection) {
            return !connection.equals(target.connectionUrn());
          }

          @Override
          public boolean mayManage(OperationContext caller) {
            return true;
          }
        };

    ClaimOutcome unreadable =
        service
            .addAlias(CALLER, updateOnly, PLATFORM, OTHER_NAMESPACE, target.connectionUrn())
            .outcome();
    ClaimOutcome absent =
        service
            .addAlias(CALLER, ANYONE, PLATFORM, OTHER_NAMESPACE, missing.connectionUrn())
            .outcome();

    assertEquals(unreadable.transition(), ClaimTransition.REJECTED);
    assertEquals(
        unreadable.notices().get(0).text().replace(target.connectionUrn().toString(), "<target>"),
        absent.notices().get(0).text().replace(missing.connectionUrn().toString(), "<target>"));
    assertEquals(writes.size(), written);
  }

  @Test
  public void testAnAliasTheCallerMayNotUpdateIsNotToldTheAddressIsSoftDeleted() {
    ClaimIntent target = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, target);
    Urn alias = intent(OTHER_NAMESPACE, null).connectionUrn();
    removed.add(alias);

    ClaimOutcome outcome =
        service
            .addAlias(
                CALLER,
                (caller, connection, exists) -> false,
                PLATFORM,
                OTHER_NAMESPACE,
                target.connectionUrn())
            .outcome();

    assertEquals(outcome.status(), ClaimStatus.UNAUTHORIZED);
  }

  @Test
  public void testAnAliasIsShownOnlyWithItsTarget() {
    ClaimIntent target = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, target);
    service.addAlias(CALLER, ANYONE, PLATFORM, OTHER_NAMESPACE, target.connectionUrn());
    ClaimAuthorizer allButTheTarget =
        new ClaimAuthorizer() {
          @Override
          public boolean mayUpdate(OperationContext caller, Urn connection, boolean exists) {
            return true;
          }

          @Override
          public boolean mayRead(OperationContext caller, Urn connection) {
            return !connection.equals(target.connectionUrn());
          }

          @Override
          public boolean mayManage(OperationContext caller) {
            return true;
          }
        };

    ClaimChange refused =
        service.claimManually(CALLER, allButTheTarget, intent(OTHER_NAMESPACE, "prod_b"));

    assertEquals(refused.outcome().transition(), ClaimTransition.REJECTED);
    assertNull(refused.claim());
  }

  @Test
  public void testAnAliasUnderAnotherPlatformsNamespaceIsRefused() {
    ClaimIntent target = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, target);
    int written = writes.size();

    ClaimOutcome outcome =
        service
            .addAlias(
                CALLER,
                ANYONE,
                UrnUtils.getUrn("urn:li:dataPlatform:postgresql"),
                OTHER_NAMESPACE,
                target.connectionUrn())
            .outcome();

    assertEquals(outcome.status(), ClaimStatus.REJECTED_KEY);
    assertEquals(writes.size(), written);
  }
}
