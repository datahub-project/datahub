package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.FabricType;
import com.linkedin.common.FabricTypeNames;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipant;
import com.linkedin.dataplatformconnection.DataPlatformConnectionParticipantArray;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache.Claim;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache.Resolution;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ListResult;
import com.linkedin.metadata.query.ExtraInfo;
import com.linkedin.metadata.query.ExtraInfoArray;
import com.linkedin.metadata.query.ListResultMetadata;
import io.datahubproject.metadata.context.OperationContext;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import javax.annotation.Nullable;
import org.testng.annotations.Test;

public class PlatformInstanceRegistryCacheTest {

  private static final String ASPECT = DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;

  private static final Urn LIVE =
      UrnUtils.getUrn(
          "urn:li:dataPlatformConnection:"
              + "5cfd5de7c77611133564e1fdab6f726110ea2ea49a1ef201fd9c5f1e039aeaf6");
  private static final Urn REMOVED =
      UrnUtils.getUrn("urn:li:dataPlatformConnection:" + "0".repeat(64));

  private static final Urn OTHER =
      UrnUtils.getUrn("urn:li:dataPlatformConnection:" + "1".repeat(64));

  private static DataPlatformConnectionInfo info() {
    return info("snowflake://myorg-acct1");
  }

  private static DataPlatformConnectionInfo info(String namespace) {
    return new DataPlatformConnectionInfo()
        .setPlatform(UrnUtils.getUrn("urn:li:dataPlatform:snowflake"))
        .setConnectionNamespace(namespace)
        .setOrigin(DataPlatformConnectionClaimOrigin.CONNECTOR);
  }

  private static ListResult<RecordTemplate> page(
      List<RecordTemplate> values, List<Urn> urns, boolean hasNext, int nextStart) {
    ExtraInfoArray extraInfos = new ExtraInfoArray();
    for (Urn urn : urns) {
      extraInfos.add(new ExtraInfo().setUrn(urn).setVersion(0).setAudit(new AuditStamp()));
    }
    return ListResult.<RecordTemplate>builder()
        .values(values)
        .metadata(new ListResultMetadata().setExtraInfos(extraInfos))
        .hasNext(hasNext)
        .nextStart(nextStart)
        .build();
  }

  /** The stored claim as the entity service returns it, with the time its row was written. */
  private static List<EnvelopedAspect> stored(DataPlatformConnectionInfo info, long writtenAt) {
    return List.of(
        new EnvelopedAspect()
            .setName(ASPECT)
            .setValue(new Aspect(info.data()))
            .setCreated(new AuditStamp().setTime(writtenAt)));
  }

  private static List<EnvelopedAspect> stored(DataPlatformConnectionInfo info) {
    return stored(info, 0L);
  }

  private static EntityService<?> storeWith(OperationContext opContext) throws Exception {
    EntityService<?> entityService = mock(EntityService.class);
    when(entityService.listLatestAspects(any(), anyString(), anyString(), anyInt(), anyInt()))
        .thenReturn(page(List.of(info(), info()), List.of(LIVE, REMOVED), false, 0));
    when(entityService.exists(eq(opContext), eq(Set.of(LIVE, REMOVED)), eq(false)))
        .thenReturn(Set.of(LIVE));
    when(entityService.getLatestEnvelopedAspects(
            eq(opContext), eq(Set.of(LIVE)), eq(Set.of(ASPECT)), eq(false)))
        .thenReturn(Map.of(LIVE, stored(info())));
    return entityService;
  }

  @Test
  public void testClaimCarriesInstanceIdEnvAndPipelines() {
    Urn prodA =
        UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_a)");
    DataPlatformConnectionInfo info =
        info()
            .setInstance(prodA)
            .setEnv(FabricType.PROD)
            .setParticipants(participants(participant("snowflake-prod", prodA)))
            .setNormalizerVersion(1);

    Claim claim = PlatformInstanceRegistryCache.toClaim(LIVE, info);

    assertEquals(claim.getPlatform(), "snowflake");
    assertEquals(claim.getKey(), LIVE.getId());
    assertEquals(claim.getInstance(), "prod_a");
    assertEquals(claim.getEnv(), "PROD");
    assertEquals(claim.getClaimedBy(), List.of("snowflake-prod"));
    assertEquals(claim.getNormalizerVersion(), Integer.valueOf(1));
  }

  @Test
  public void testClaimThatPipelinesDisagreeOnIsConflicted() {
    Urn prodA =
        UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_a)");
    Urn prodB =
        UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_b)");
    DataPlatformConnectionInfo otherInstance =
        info()
            .setInstance(prodA)
            .setParticipants(
                participants(participant("sf-prod", prodA), participant("other", prodB)));
    DataPlatformConnectionInfo noInstance =
        info().setInstance(prodA).setParticipants(participants(participant("adhoc", null)));

    Claim claim = PlatformInstanceRegistryCache.toClaim(LIVE, otherInstance);

    assertTrue(claim.getResolution() == Resolution.CONFLICTED);
    assertEquals(claim.getConflictingPipelines(), List.of("other"));
    assertTrue(claim.isListing("other"));
    assertTrue(claim.isListing("sf-prod"));
    assertTrue(
        PlatformInstanceRegistryCache.toClaim(LIVE, noInstance).getResolution()
            == Resolution.CONFLICTED);
    // A manual claim pins the server whatever the recipes say.
    assertTrue(
        PlatformInstanceRegistryCache.toClaim(
                LIVE,
                info()
                    .setInstance(prodA)
                    .setParticipants(participants(participant("other", prodB)))
                    .setOrigin(DataPlatformConnectionClaimOrigin.MANUAL))
            .resolves());
    assertFalse(
        PlatformInstanceRegistryCache.toClaim(LIVE, info().setInstance(prodA)).getResolution()
            == Resolution.CONFLICTED);
  }

  @Test
  public void testEstablishedClaimKeepsResolvingWhileActive() {
    Urn prodA =
        UrnUtils.getUrn("urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_a)");
    DataPlatformConnectionInfo established =
        info()
            .setInstance(prodA)
            .setParticipants(
                participants(participant("sf-prod", prodA), participant("adhoc", null)))
            .setEstablished(true);

    Claim claim = PlatformInstanceRegistryCache.toClaim(LIVE, established);

    // A newcomer that disagrees does not take away the instance consumers use.
    assertFalse(claim.getResolution() == Resolution.CONFLICTED);
    assertEquals(
        claim.getConflicts(), List.of(new PlatformInstanceRegistryCache.Conflict("adhoc", null)));
    // Once no pipeline holds it, the recipe still using no instance wins.
    DataPlatformConnectionInfo retired =
        info()
            .setInstance(prodA)
            .setParticipants(participants(participant("adhoc", null)))
            .setEstablished(true)
            .setState(DataPlatformConnectionClaimState.RETIRED);
    assertTrue(
        PlatformInstanceRegistryCache.toClaim(LIVE, retired).getResolution()
            == Resolution.CONFLICTED);
  }

  @Test
  public void testCustomEnvKeepsItsName() {
    DataPlatformConnectionInfo info = info();
    FabricTypeNames.set(info, "env", "QA_EU");

    assertEquals(PlatformInstanceRegistryCache.toClaim(LIVE, info).getEnv(), "QA_EU");
  }

  @Test
  public void testClaimWithoutInstanceHasNullInstance() {
    Claim claim = PlatformInstanceRegistryCache.toClaim(LIVE, info());

    assertNull(claim.getInstance());
    assertNull(claim.getEnv());
    assertNull(claim.getNormalizerVersion());
  }

  @Test
  public void testRetiredClaimExpiresAfterTheTtl() throws Exception {
    OperationContext opContext = mock(OperationContext.class);
    long now = 1_000L * 86_400_000L;
    Urn activeOld = UrnUtils.getUrn("urn:li:dataPlatformConnection:" + "2".repeat(64));
    Urn justRetired = UrnUtils.getUrn("urn:li:dataPlatformConnection:" + "3".repeat(64));
    // The listing still shows justRetired's earlier ACTIVE row, written 200 days ago; it was
    // retired after the page was read.
    ExtraInfoArray extraInfos = new ExtraInfoArray();
    for (Urn urn : List.of(LIVE, OTHER, activeOld, justRetired)) {
      extraInfos.add(
          new ExtraInfo()
              .setUrn(urn)
              .setVersion(0)
              .setAudit(new AuditStamp().setTime(now - 200 * DAY)));
    }
    EntityService<?> entityService = mock(EntityService.class);
    when(entityService.listLatestAspects(any(), anyString(), anyString(), anyInt(), anyInt()))
        .thenReturn(
            ListResult.<RecordTemplate>builder()
                .values(List.of(info(), info(), info(), info()))
                .metadata(new ListResultMetadata().setExtraInfos(extraInfos))
                .hasNext(false)
                .nextStart(0)
                .build());
    Set<Urn> all = Set.of(LIVE, OTHER, activeOld, justRetired);
    when(entityService.exists(eq(opContext), eq(all), eq(false))).thenReturn(all);
    when(entityService.getLatestEnvelopedAspects(
            eq(opContext), eq(all), eq(Set.of(ASPECT)), eq(false)))
        .thenReturn(
            Map.of(
                LIVE, stored(retired(), now - 10 * DAY),
                OTHER, stored(retired(), now - 100 * DAY),
                activeOld,
                    stored(
                        info().setState(DataPlatformConnectionClaimState.ACTIVE), now - 200 * DAY),
                justRetired, stored(retired(), now)));

    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(
            entityService,
            opContext,
            0,
            90,
            Clock.fixed(Instant.ofEpochMilli(now), ZoneOffset.UTC))) {
      // Retired 100 days ago: gone. Retired 10 days ago or just now, or active however old: kept.
      assertEquals(
          cache.getClaims().stream().map(Claim::getUrn).collect(Collectors.toSet()),
          Set.of(LIVE, activeOld, justRetired));
    }
  }

  private static final long DAY = 86_400_000L;

  private static DataPlatformConnectionInfo retired() {
    return info().setState(DataPlatformConnectionClaimState.RETIRED);
  }

  @Test
  public void testAliasesFollowTheirTargetsCurrentInstance() {
    Urn target = connection('1');
    Claim server = claim(target, "snowflake", "prod_b", null);
    Claim loadBalancer = claim(connection('2'), "snowflake", null, target);
    Claim readReplica = claim(connection('3'), "snowflake", null, target);
    Claim otherPlatform = claim(connection('4'), "postgres", null, target);
    Claim dangling = claim(connection('5'), "snowflake", null, connection('9'));
    Claim chained = claim(connection('6'), "snowflake", null, connection('2'));

    List<Claim> resolved =
        PlatformInstanceRegistryCache.resolveAliases(
            List.of(server, loadBalancer, readReplica, otherPlatform, dangling, chained));

    assertEquals(
        resolved.stream().map(Claim::getUrn).toList(),
        List.of(target, connection('2'), connection('3')));
    for (Claim claim : resolved) {
      assertEquals(claim.getInstance(), "prod_b");
      assertEquals(claim.getEnv(), "PROD");
    }
  }

  @Test
  public void testAnAliasResolvesInItsTargetsState() {
    Urn active = connection('1');
    Urn withdrawn = connection('2');
    List<Claim> resolved =
        PlatformInstanceRegistryCache.resolveAliases(
            List.of(
                claim(active, "snowflake", null, null).toBuilder().state("ACTIVE").build(),
                claim(withdrawn, "snowflake", null, null).toBuilder()
                    .state("RETIRED")
                    .resolution(Resolution.WITHDRAWN)
                    .build(),
                claim(connection('3'), "snowflake", null, active).toBuilder()
                    .state("RETIRED")
                    .build(),
                claim(connection('4'), "snowflake", null, withdrawn).toBuilder()
                    .state("ACTIVE")
                    .build()));

    assertEquals(resolved.get(2).getState(), "ACTIVE");
    assertEquals(resolved.get(2).getResolution(), Resolution.RESOLVES);
    assertEquals(resolved.get(3).getState(), "RETIRED");
    assertEquals(resolved.get(3).getResolution(), Resolution.WITHDRAWN);
  }

  @Test
  public void testAnAliasOfAConflictedClaimIsConflicted() {
    Urn disputed = connection('1');
    List<Claim> resolved =
        PlatformInstanceRegistryCache.resolveAliases(
            List.of(
                claim(disputed, "snowflake", "prod_a", null).toBuilder()
                    .resolution(Resolution.CONFLICTED)
                    .build(),
                claim(connection('2'), "snowflake", null, disputed)));

    assertEquals(resolved.get(1).getResolution(), Resolution.CONFLICTED);
  }

  @Test
  public void testAnAliasOfADisputedClaimSaysWhoDisagreesWithoutListingThem() {
    Urn disputed = connection('1');
    List<PlatformInstanceRegistryCache.Conflict> conflicts =
        List.of(new PlatformInstanceRegistryCache.Conflict("recipe_b", "prod_b"));
    List<Claim> resolved =
        PlatformInstanceRegistryCache.resolveAliases(
            List.of(
                claim(disputed, "snowflake", "prod_a", null).toBuilder()
                    .claimedBy(List.of("recipe_a"))
                    .conflictingPipelines(List.of("recipe_b"))
                    .conflicts(conflicts)
                    .resolution(Resolution.RESOLVES_DISPUTED)
                    .build(),
                claim(connection('2'), "snowflake", null, disputed)));

    Claim alias = resolved.get(1);
    assertEquals(alias.getResolution(), Resolution.RESOLVES_DISPUTED);
    assertEquals(alias.getConflicts(), conflicts);
    assertEquals(alias.getResolvingClaimants(), List.of("recipe_a"));
    // A recipe's own lookup must not find the alias: it would try to release it.
    assertFalse(alias.isListing("recipe_a"));
    assertFalse(alias.isListing("recipe_b"));
  }

  private static Urn connection(char id) {
    return UrnUtils.getUrn("urn:li:dataPlatformConnection:" + String.valueOf(id).repeat(64));
  }

  private static Claim claim(Urn urn, String platform, String instance, Urn aliasOf) {
    return Claim.builder()
        .urn(urn)
        .platform(platform)
        .instance(instance)
        .env(aliasOf == null ? "PROD" : null)
        .claimedBy(List.of())
        .aliasOf(aliasOf)
        .build();
  }

  @Test
  public void testSoftDeletedConnectionIsLeftOut() throws Exception {
    OperationContext opContext = mock(OperationContext.class);
    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(
            storeWith(opContext), opContext, 0, 0, Clock.systemUTC())) {
      assertEquals(cache.getClaims().stream().map(Claim::getUrn).toList(), List.of(LIVE));
    }
  }

  @Test
  public void testAnUnreadableClaimDoesNotKeepTheOthersFromLoading() throws Exception {
    // Written before the validator checked the instance's shape.
    DataPlatformConnectionInfo unreadable =
        info("snowflake://b").setInstance(UrnUtils.getUrn("urn:li:dataPlatformInstance:core"));
    OperationContext opContext = mock(OperationContext.class);
    EntityService<?> entityService = mock(EntityService.class);
    when(entityService.listLatestAspects(any(), anyString(), anyString(), anyInt(), anyInt()))
        .thenReturn(page(List.of(info(), unreadable), List.of(LIVE, OTHER), false, 0));
    when(entityService.exists(eq(opContext), anyCollection(), eq(false)))
        .thenAnswer(invocation -> invocation.getArgument(1));
    when(entityService.getLatestEnvelopedAspects(
            eq(opContext), any(), eq(Set.of(ASPECT)), eq(false)))
        .thenReturn(Map.of(LIVE, stored(info()), OTHER, stored(unreadable)));

    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(entityService, opContext, 0, 0, Clock.systemUTC())) {
      assertEquals(cache.getClaims().stream().map(Claim::getUrn).toList(), List.of(LIVE));
    }
  }

  @Test
  public void testClaimsKeepTheirUrnWhenAPageDropsARow() throws Exception {
    // A row a newer version wrote is dropped from a page's values but not from its metadata, so
    // pairing them by position would give every later claim the wrong connection.
    OperationContext opContext = mock(OperationContext.class);
    EntityService<?> entityService = mock(EntityService.class);
    when(entityService.listLatestAspects(any(), anyString(), anyString(), eq(0), anyInt()))
        .thenReturn(page(List.of(info("snowflake://b")), List.of(LIVE, OTHER), true, 2));
    // A write during the refresh shifts the offsets: OTHER comes again on the next page.
    when(entityService.listLatestAspects(any(), anyString(), anyString(), eq(2), anyInt()))
        .thenReturn(page(List.of(info("snowflake://b")), List.of(OTHER), false, 0));
    when(entityService.exists(eq(opContext), anyCollection(), eq(false)))
        .thenAnswer(invocation -> invocation.getArgument(1));
    when(entityService.getLatestEnvelopedAspects(
            eq(opContext), any(), eq(Set.of(ASPECT)), eq(false)))
        .thenReturn(Map.of(LIVE, List.of(), OTHER, stored(info("snowflake://b"))));

    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(entityService, opContext, 0, 0, Clock.systemUTC())) {
      List<Claim> claims = cache.getClaims();
      assertEquals(claims.stream().map(Claim::getUrn).toList(), List.of(OTHER));
      assertEquals(claims.get(0).getState(), "ACTIVE");
    }
  }

  @Test
  public void testClaimsAreLoadedOnceUntilRefreshed() throws Exception {
    OperationContext opContext = mock(OperationContext.class);
    EntityService<?> entityService = storeWith(opContext);
    // A long interval, so only explicit refreshes reload in this test.
    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(entityService, opContext, 3600, 0, Clock.systemUTC())) {
      cache.getClaims();
      cache.getClaims();
      verify(entityService, times(1))
          .listLatestAspects(any(), anyString(), anyString(), anyInt(), anyInt());

      cache.refresh();
      cache.getClaims();
      verify(entityService, times(2))
          .listLatestAspects(any(), anyString(), anyString(), anyInt(), anyInt());
    }
  }

  @Test
  public void testWithNoIntervalClaimsAreReloadedAtMostOncePerSecond() throws Exception {
    // With no interval, each OpenLineage dataset lookup reads the claims: one event must not
    // scan storage once per dataset.
    OperationContext opContext = mock(OperationContext.class);
    EntityService<?> entityService = storeWith(opContext);
    AtomicLong now = new AtomicLong();
    Clock clock = mock(Clock.class);
    when(clock.millis()).thenAnswer(invocation -> now.get());

    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(entityService, opContext, 0, 0, clock)) {
      cache.getClaims();
      now.addAndGet(PlatformInstanceRegistryCache.ON_DEMAND_MAX_AGE.toMillis() - 1);
      cache.getClaims();
      verify(entityService, times(1))
          .listLatestAspects(any(), anyString(), anyString(), anyInt(), anyInt());

      now.addAndGet(1);
      cache.getClaims();
      verify(entityService, times(2))
          .listLatestAspects(any(), anyString(), anyString(), anyInt(), anyInt());
    }
  }

  @Test
  public void testFailedFirstLoadIsNotRetriedWithinTheBackoff() throws Exception {
    OperationContext opContext = mock(OperationContext.class);
    EntityService<?> entityService = storeWith(opContext);
    AtomicLong now = new AtomicLong();
    Clock clock = mock(Clock.class);
    when(clock.millis()).thenAnswer(invocation -> now.get());
    // The load takes longer to fail than the 10 s back-off.
    when(entityService.listLatestAspects(any(), anyString(), anyString(), anyInt(), anyInt()))
        .thenAnswer(
            invocation -> {
              now.addAndGet(15_000L);
              throw new IllegalStateException("storage unavailable");
            })
        .thenReturn(page(List.of(info(), info()), List.of(LIVE, REMOVED), false, 0));

    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(entityService, opContext, 3600, 0, clock)) {
      assertThrows(IllegalStateException.class, cache::getClaims);
      now.addAndGet(1_000L);
      assertThrows(IllegalStateException.class, cache::getClaims);
      verify(entityService, times(1))
          .listLatestAspects(any(), anyString(), anyString(), anyInt(), anyInt());

      // The back-off counts from the failure, so the next load runs only once it has passed.
      now.addAndGet(10_000L);
      assertEquals(cache.getClaims().stream().map(Claim::getUrn).toList(), List.of(LIVE));
    }
  }

  @Test
  public void testAnErrorFromTheFirstLoadAlsoBacksOff() throws Exception {
    OperationContext opContext = mock(OperationContext.class);
    EntityService<?> entityService = storeWith(opContext);
    when(entityService.listLatestAspects(any(), anyString(), anyString(), anyInt(), anyInt()))
        .thenThrow(new OutOfMemoryError("scan too large"));
    Clock clock = mock(Clock.class);
    when(clock.millis()).thenReturn(0L);

    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(entityService, opContext, 3600, 0, clock)) {
      assertThrows(OutOfMemoryError.class, cache::getClaims);
      assertThrows(IllegalStateException.class, cache::getClaims);
      verify(entityService, times(1))
          .listLatestAspects(any(), anyString(), anyString(), anyInt(), anyInt());
    }
  }

  @Test
  public void testConflictRuleMatchesTheSharedVectors() throws Exception {
    JsonNode cases =
        new ObjectMapper()
            .readTree(
                Path.of(
                        "../metadata-ingestion/tests/unit/connection_registry/namespace_test_vectors.json")
                    .toFile())
            .get("conflictRule");
    assertTrue(cases.size() > 0);
    for (JsonNode c : cases) {
      String name = c.get("name").asText();
      List<DataPlatformConnectionParticipant> others = new ArrayList<>();
      int i = 0;
      for (JsonNode other : c.get("others")) {
        others.add(
            participant("other_" + i++, other.isNull() ? null : instanceUrn(other.asText())));
      }
      DataPlatformConnectionInfo info =
          info()
              .setOrigin(DataPlatformConnectionClaimOrigin.valueOf(c.get("origin").asText()))
              .setState(DataPlatformConnectionClaimState.valueOf(c.get("state").asText()))
              .setEstablished(c.get("established").asBoolean())
              .setParticipants(new DataPlatformConnectionParticipantArray(others));
      if (c.get("instance").isNull()) {
        info.removeInstance();
      } else {
        info.setInstance(instanceUrn(c.get("instance").asText()));
      }

      assertEquals(
          PlatformInstanceRegistryCache.isDisputed(info), c.get("disputed").asBoolean(), name);
      assertEquals(
          PlatformInstanceRegistryCache.isConflicted(info), c.get("conflicted").asBoolean(), name);
    }
  }

  private static DataPlatformConnectionParticipant participant(
      String pipeline, @Nullable Urn instance) {
    DataPlatformConnectionParticipant participant =
        new DataPlatformConnectionParticipant().setPipeline(pipeline);
    return instance == null ? participant : participant.setInstance(instance);
  }

  private static DataPlatformConnectionParticipantArray participants(
      DataPlatformConnectionParticipant... participants) {
    return new DataPlatformConnectionParticipantArray(List.of(participants));
  }

  private static Urn instanceUrn(String instance) {
    return UrnUtils.getUrn(
        "urn:li:dataPlatformInstance:(urn:li:dataPlatform:postgres," + instance + ")");
  }
}
