package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.PLATFORM;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.holders;
import static com.linkedin.metadata.connectionregistry.ClaimFixtures.instance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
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
  private static final ClaimAuthorizer ANYONE = (caller, connection, exists) -> true;
  private static final String OTHER_NAMESPACE = "postgres://pg-replica.internal:5432";

  private Map<Urn, DataPlatformConnectionInfo> stored;
  private Map<Urn, Long> versions;
  private Set<Urn> removed;
  private List<MetadataChangeProposal> writes;
  private List<AuditStamp> stamps;
  private List<OperationContext> writeContexts;
  @Nullable private Runnable beforeNextWrite;
  private List<PlatformInstanceRegistryCache.Claim> cached;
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
    cached = new ArrayList<>();

    EntityService<?> entityService = mock(EntityService.class);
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
    PlatformInstanceRegistryCache cache = mock(PlatformInstanceRegistryCache.class);
    when(cache.getClaims()).thenAnswer(invocation -> cached);
    service =
        new PlatformInstanceClaimService(
            SYSTEM, entityService, cache, (platform, namespace) -> !namespace.contains("UPPER"));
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

  private static ClaimIntent intent(String namespace, @Nullable String instance) {
    return new ClaimIntent(PLATFORM, namespace, instance(instance), "PROD", List.of());
  }

  private RunResult run(String pipeline, boolean complete, ClaimIntent... claims) {
    return service.reportRun(CALLER, ANYONE, pipeline, List.of(claims), complete, null);
  }

  /** Lists the stored claims in the cache, as a refresh would. */
  private void refreshCache() {
    cached =
        stored.entrySet().stream()
            .map(e -> PlatformInstanceRegistryCache.toClaim(e.getKey(), e.getValue()))
            .toList();
  }

  @Test
  public void testARunCreatesAndReportsItsClaims() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");

    RunResult result = run("sf-prod", true, claim);

    assertEquals(result.claims().size(), 1);
    ClaimOutcome outcome = result.claims().get(0);
    assertEquals(outcome.outcome(), "CREATE");
    assertTrue(outcome.written());
    assertEquals(writes.size(), 1);
    assertEquals(writes.get(0).getHeaders().get(HTTP_HEADER_IF_VERSION_MATCH), "-1");
    assertEquals(holders(stored.get(claim.connectionUrn())), List.of("sf-prod"));
  }

  @Test
  public void testAVersionConflictDecidesAgain() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    beforeNextWrite = () -> run("other", true, claim);

    RunResult result = run("sf-prod", true, claim);

    assertEquals(result.claims().get(0).outcome(), "JOIN");
    assertEquals(holders(stored.get(claim.connectionUrn())), List.of("other", "sf-prod"));
  }

  @Test
  public void testANonCanonicalNamespaceIsRefused() {
    RunResult result = run("sf-prod", true, intent("postgres://UPPER.internal:5432", "prod_a"));

    assertEquals(result.claims().get(0).outcome(), "REJECTED_KEY");
    assertTrue(writes.isEmpty());
  }

  @Test
  public void testAnIncompleteRunReleasesNothing() {
    run("sf-prod", true, intent(OTHER_NAMESPACE, "prod_a"));
    refreshCache();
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
    run("sf-prod", true, intent("postgres://pg-third.internal:5432", "prod_a"));
    refreshCache();

    RunResult result = run("sf-prod", true, intent("postgres://pg-third.internal:5432", "prod_a"));

    assertNull(result.notReleased());
    assertEquals(result.retired(), List.of(ClaimFixtures.NAMESPACE));
    assertEquals(result.released(), List.of(OTHER_NAMESPACE));
  }

  @Test
  public void testASoftDeletedConnectionIsNotReclaimed() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    removed.add(claim.connectionUrn());

    RunResult result = run("sf-prod", true, claim);

    assertEquals(result.claims().get(0).outcome(), "DELETED");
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
            null);

    assertEquals(result.claims().get(0).outcome(), "CREATE");
    assertEquals(result.claims().get(1).outcome(), "UNAUTHORIZED");
    assertEquals(result.unauthorized(), List.of(OTHER_NAMESPACE));
    assertNotNull(result.notReleased());
    assertEquals(writes.size(), 1);
  }

  @Test
  public void testARunThatReleasesNothingKeepsItsRecipeOnAManualClaimItLeft() {
    ClaimIntent pinned = intent(ClaimFixtures.NAMESPACE, "prod_a");
    ClaimIntent refused = intent(OTHER_NAMESPACE, "prod_a");
    service.claimManually(CALLER, ANYONE, pinned);
    run("sf-prod", true, pinned);

    // The recipe now reports another instance for the pinned server, but another claim of the
    // run is refused, so the run releases nothing.
    RunResult result =
        service.reportRun(
            CALLER,
            (caller, connection, exists) -> !connection.equals(refused.connectionUrn()),
            "sf-prod",
            List.of(intent(ClaimFixtures.NAMESPACE, "prod_b"), refused),
            true,
            null);

    assertNotNull(result.notReleased());
    assertTrue(result.released().isEmpty());
    assertTrue(result.retired().isEmpty());
    assertEquals(holders(stored.get(pinned.connectionUrn())), List.of("sf-prod"));
  }

  @Test
  public void testARunWithASoftDeletedConnectionReleasesNothing() {
    ClaimIntent pinned = intent(ClaimFixtures.NAMESPACE, "prod_a");
    ClaimIntent deleted = intent(OTHER_NAMESPACE, "prod_a");
    service.claimManually(CALLER, ANYONE, pinned);
    run("sf-prod", true, pinned);
    removed.add(deleted.connectionUrn());

    RunResult result = run("sf-prod", true, intent(ClaimFixtures.NAMESPACE, "prod_b"), deleted);

    assertEquals(result.claims().get(1).outcome(), ClaimOutcome.DELETED);
    assertNotNull(result.notReleased());
    assertTrue(result.released().isEmpty());
    assertEquals(holders(stored.get(pinned.connectionUrn())), List.of("sf-prod"));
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

    ClaimOutcome outcome = service.unclaim(CALLER, ANYONE, claim.connectionUrn());

    assertEquals(outcome.outcome(), "RETIRE");
    assertTrue(outcome.written());
    assertFalse(stored.get(claim.connectionUrn()).hasInstance());
  }

  @Test
  public void testAManualClaimTheCallerMayNotUpdateIsRefused() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");

    ClaimOutcome outcome = service.claimManually(CALLER, (c, urn, exists) -> false, claim);

    assertEquals(outcome.outcome(), ClaimOutcome.UNAUTHORIZED);
    assertTrue(writes.isEmpty());
  }

  @Test
  public void testAnUnclaimTheCallerMayNotUpdateIsRefused() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    service.claimManually(CALLER, ANYONE, claim);
    int written = writes.size();

    ClaimOutcome outcome =
        service.unclaim(CALLER, (c, urn, exists) -> false, claim.connectionUrn());

    assertEquals(outcome.outcome(), ClaimOutcome.UNAUTHORIZED);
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
    ClaimOutcome manual = service.claimManually(CALLER, ANYONE, mismatched);

    assertEquals(result.claims().get(0).outcome(), ClaimOutcome.REJECTED_KEY);
    assertEquals(manual.outcome(), ClaimOutcome.REJECTED_KEY);
    assertTrue(writes.isEmpty());
  }

  @Test
  public void testAManualClaimOnASoftDeletedConnectionIsRefused() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    removed.add(claim.connectionUrn());

    ClaimOutcome outcome = service.claimManually(CALLER, ANYONE, claim);

    assertEquals(outcome.outcome(), ClaimOutcome.DELETED);
    assertTrue(writes.isEmpty());
  }

  @Test
  public void testACallerWhoMayNotUpdateIsNotToldAConnectionIsSoftDeleted() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    removed.add(claim.connectionUrn());

    RunResult result =
        service.reportRun(
            CALLER, (caller, connection, exists) -> false, "sf-prod", List.of(claim), true, null);
    ClaimOutcome manual =
        service.claimManually(CALLER, (caller, connection, exists) -> false, claim);

    assertEquals(result.claims().get(0).outcome(), ClaimOutcome.UNAUTHORIZED);
    assertEquals(manual.outcome(), ClaimOutcome.UNAUTHORIZED);
  }

  @Test
  public void testAReleaseNamesOnlyTheClaimsTheCallerMayRead() {
    ClaimIntent readable = intent(ClaimFixtures.NAMESPACE, "prod_a");
    ClaimIntent hidden = intent(OTHER_NAMESPACE, "prod_a");
    run("sf-prod", true, readable, hidden);
    refreshCache();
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
            null);

    // Not even a count of the others: any caller may name any pipeline, so a count would tell
    // them that claims they cannot read exist.
    assertEquals(result.unauthorized(), List.of(readable.connectionUrn().toString()));
    assertFalse(result.unauthorized().contains(hidden.connectionUrn().toString()));
    assertEquals(writes.size(), written);
  }

  @Test
  public void testAWriteThatKeepsLosingTheRaceIsReportedAsFailed() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, claim);
    keepLosingTheRace(claim.connectionUrn());

    RunResult result = run("other", true, claim);

    assertEquals(result.claims().get(0).outcome(), ClaimOutcome.FAILED);
    assertFalse(result.claims().get(0).written());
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
    assertEquals(outcome.outcome(), ClaimOutcome.FAILED);
    assertNotNull(outcome.conflicted());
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
            CALLER, (caller, connection, exists) -> !exists, "sf-prod", List.of(claim), true, null);

    assertEquals(result.claims().get(0).outcome(), ClaimOutcome.UNAUTHORIZED);
    assertEquals(holders(stored.get(claim.connectionUrn())), List.of("other"));
  }

  @Test
  public void testReleasingAPipelineTakesItOffOnlyTheNamedClaims() {
    ClaimIntent only = intent(ClaimFixtures.NAMESPACE, "prod_a");
    ClaimIntent shared = intent(OTHER_NAMESPACE, "prod_a");
    run("sf-prod", true, only, shared);
    run("sf-usage", true, shared);

    RunResult result =
        service.releasePipeline(CALLER, ANYONE, "sf-prod", List.of(only.connectionUrn()));

    assertEquals(result.retired(), List.of(ClaimFixtures.NAMESPACE));
    assertTrue(result.released().isEmpty());
    assertEquals(holders(stored.get(shared.connectionUrn())), List.of("sf-prod", "sf-usage"));
  }

  @Test
  public void testReleasingAPipelineEverywhereUsesTheClaimsListingIt() {
    ClaimIntent only = intent(ClaimFixtures.NAMESPACE, "prod_a");
    ClaimIntent shared = intent(OTHER_NAMESPACE, "prod_a");
    run("sf-prod", true, only, shared);
    run("sf-usage", true, shared);
    refreshCache();

    RunResult result = service.releasePipeline(CALLER, ANYONE, "sf-prod", null);

    assertEquals(result.retired(), List.of(ClaimFixtures.NAMESPACE));
    assertEquals(result.released(), List.of(OTHER_NAMESPACE));
    assertEquals(holders(stored.get(shared.connectionUrn())), List.of("sf-usage"));
  }

  @Test
  public void testAReleaseTheCallerMayNotUpdateIsRefused() {
    ClaimIntent claim = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, claim);
    int written = writes.size();

    RunResult result =
        service.releasePipeline(
            CALLER, (c, urn, exists) -> false, "sf-prod", List.of(claim.connectionUrn()));

    assertEquals(result.unauthorized(), List.of(claim.connectionUrn().toString()));
    assertEquals(writes.size(), written);
  }

  @Test
  public void testAnAliasOfAClaimedServerIsWritten() {
    ClaimIntent target = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, target);
    Urn alias = intent(OTHER_NAMESPACE, null).connectionUrn();

    ClaimOutcome outcome =
        service.addAlias(CALLER, ANYONE, PLATFORM, OTHER_NAMESPACE, target.connectionUrn());

    assertEquals(outcome.outcome(), "CREATE");
    assertTrue(outcome.written());
    assertEquals(stored.get(alias).getAliasOf(), target.connectionUrn());
  }

  @Test
  public void testAnAliasOfAnUnclaimedOrSoftDeletedServerIsRefused() {
    ClaimIntent target = intent(ClaimFixtures.NAMESPACE, "prod_a");

    ClaimOutcome unclaimed =
        service.addAlias(CALLER, ANYONE, PLATFORM, OTHER_NAMESPACE, target.connectionUrn());
    run("sf-prod", true, target);
    removed.add(target.connectionUrn());
    int written = writes.size();
    ClaimOutcome softDeleted =
        service.addAlias(CALLER, ANYONE, PLATFORM, OTHER_NAMESPACE, target.connectionUrn());

    assertEquals(unclaimed.outcome(), "REJECTED");
    assertEquals(softDeleted.outcome(), ClaimOutcome.DELETED);
    assertEquals(writes.size(), written);
  }

  @Test
  public void testRemovingAnAliasWithdrawsIt() {
    ClaimIntent target = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, target);
    Urn alias = intent(OTHER_NAMESPACE, null).connectionUrn();
    service.addAlias(CALLER, ANYONE, PLATFORM, OTHER_NAMESPACE, target.connectionUrn());

    ClaimOutcome outcome = service.removeAlias(CALLER, ANYONE, alias);

    assertEquals(outcome.outcome(), "RETIRE");
    assertFalse(stored.get(alias).hasAliasOf());
  }

  @Test
  public void testAnAliasTheCallerMayNotUpdateIsRefused() {
    ClaimIntent target = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, target);
    int written = writes.size();
    ClaimAuthorizer nobody = (c, urn, exists) -> false;

    ClaimOutcome added =
        service.addAlias(CALLER, nobody, PLATFORM, OTHER_NAMESPACE, target.connectionUrn());
    ClaimOutcome removedAlias =
        service.removeAlias(CALLER, nobody, intent(OTHER_NAMESPACE, null).connectionUrn());

    assertEquals(added.outcome(), ClaimOutcome.UNAUTHORIZED);
    assertEquals(removedAlias.outcome(), ClaimOutcome.UNAUTHORIZED);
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
            return false;
          }
        };

    ClaimOutcome unreadable =
        service.addAlias(CALLER, updateOnly, PLATFORM, OTHER_NAMESPACE, target.connectionUrn());
    ClaimOutcome absent =
        service.addAlias(CALLER, ANYONE, PLATFORM, OTHER_NAMESPACE, missing.connectionUrn());

    assertEquals(unreadable.outcome(), "REJECTED");
    assertEquals(
        unreadable.rejected().replace(target.connectionUrn().toString(), "<target>"),
        absent.rejected().replace(missing.connectionUrn().toString(), "<target>"));
    assertEquals(writes.size(), written);
  }

  @Test
  public void testAnAliasTheCallerMayNotUpdateIsNotToldTheAddressIsSoftDeleted() {
    ClaimIntent target = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, target);
    Urn alias = intent(OTHER_NAMESPACE, null).connectionUrn();
    removed.add(alias);

    ClaimOutcome outcome =
        service.addAlias(
            CALLER,
            (caller, connection, exists) -> false,
            PLATFORM,
            OTHER_NAMESPACE,
            target.connectionUrn());

    assertEquals(outcome.outcome(), ClaimOutcome.UNAUTHORIZED);
  }

  @Test
  public void testAnAliasUnderAnotherPlatformsNamespaceIsRefused() {
    ClaimIntent target = intent(ClaimFixtures.NAMESPACE, "prod_a");
    run("sf-prod", true, target);
    int written = writes.size();

    ClaimOutcome outcome =
        service.addAlias(
            CALLER,
            ANYONE,
            UrnUtils.getUrn("urn:li:dataPlatform:postgresql"),
            OTHER_NAMESPACE,
            target.connectionUrn());

    assertEquals(outcome.outcome(), ClaimOutcome.REJECTED_KEY);
    assertEquals(writes.size(), written);
  }
}
