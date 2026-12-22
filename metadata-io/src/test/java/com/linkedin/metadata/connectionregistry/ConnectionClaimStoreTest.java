package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.Constants.DATA_PLATFORM_CONNECTION_INFO_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ListResult;
import com.linkedin.metadata.query.ExtraInfo;
import com.linkedin.metadata.query.ExtraInfoArray;
import com.linkedin.metadata.query.ListResultMetadata;
import io.datahubproject.metadata.context.OperationContext;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.testng.annotations.Test;

public class ConnectionClaimStoreTest {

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
        .setNormalizerVersion(1)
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
  public void testAnAdminReadListsSoftDeletedClaimsAsRemoved() throws Exception {
    OperationContext opContext = mock(OperationContext.class);
    EntityService<?> entityService = storeWith(opContext);
    when(entityService.getLatestEnvelopedAspects(
            eq(opContext), eq(Set.of(LIVE, REMOVED)), eq(Set.of(ASPECT)), eq(false)))
        .thenReturn(Map.of(LIVE, stored(info()), REMOVED, stored(info())));
    ConnectionClaimStore store =
        new ConnectionClaimStore(entityService, opContext, 0, Clock.systemUTC());
    List<ConnectionClaim> all = store.loadIncludingRemoved();

    assertEquals(
        all.stream().map(c -> c.getUrn() + " " + c.isRemoved()).toList(),
        List.of(LIVE + " false", REMOVED + " true"));
    // The registry itself still leaves it out.
    assertEquals(store.load().stream().map(ConnectionClaim::getUrn).toList(), List.of(LIVE));
  }

  @Test
  public void testOneConnectionIsReadFromStorageAndSaysWhenItIsSoftDeleted() throws Exception {
    OperationContext opContext = mock(OperationContext.class);
    EntityService<?> entityService = mock(EntityService.class);
    when(entityService.getLatestEnvelopedAspects(
            eq(opContext), any(), eq(Set.of(ASPECT)), eq(false)))
        .thenAnswer(
            invocation ->
                invocation.getArgument(1).equals(Set.of(REMOVED))
                    ? Map.of(REMOVED, stored(info()))
                    : Map.of());
    when(entityService.exists(eq(opContext), eq(Set.of(REMOVED)), eq(false))).thenReturn(Set.of());
    ConnectionClaimStore store =
        new ConnectionClaimStore(entityService, opContext, 0, Clock.systemUTC());
    assertTrue(store.load(REMOVED).isRemoved());
    assertEquals(store.load(LIVE), null);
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

    ConnectionClaimStore store =
        new ConnectionClaimStore(
            entityService, opContext, 90, Clock.fixed(Instant.ofEpochMilli(now), ZoneOffset.UTC));
    // Retired 100 days ago: gone. Retired 10 days ago or just now, or active however old: kept.
    assertEquals(
        store.load().stream().map(ConnectionClaim::getUrn).collect(Collectors.toSet()),
        Set.of(LIVE, activeOld, justRetired));
  }

  @Test
  public void testSoftDeletedConnectionIsLeftOut() throws Exception {
    OperationContext opContext = mock(OperationContext.class);
    ConnectionClaimStore store =
        new ConnectionClaimStore(storeWith(opContext), opContext, 0, Clock.systemUTC());
    assertEquals(store.load().stream().map(ConnectionClaim::getUrn).toList(), List.of(LIVE));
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

    ConnectionClaimStore store =
        new ConnectionClaimStore(entityService, opContext, 0, Clock.systemUTC());
    assertEquals(store.load().stream().map(ConnectionClaim::getUrn).toList(), List.of(LIVE));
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

    ConnectionClaimStore store =
        new ConnectionClaimStore(entityService, opContext, 0, Clock.systemUTC());
    List<ConnectionClaim> claims = store.load();
    assertEquals(claims.stream().map(ConnectionClaim::getUrn).toList(), List.of(OTHER));
    assertEquals(claims.get(0).getState(), "ACTIVE");
  }

  private static final long DAY = 86_400_000L;

  private static DataPlatformConnectionInfo retired() {
    return info().setState(DataPlatformConnectionClaimState.RETIRED);
  }

  @Test
  public void testAnExpiredClaimWithRecipesStopsResolvingButStaysListed() throws Exception {
    OperationContext opContext = mock(OperationContext.class);
    long now = 1_000L * DAY;
    DataPlatformConnectionInfo withdrawn =
        ClaimFixtures.claim(
                null,
                DataPlatformConnectionClaimOrigin.CONNECTOR,
                ClaimFixtures.participant("paused", null, "PROD"))
            .setState(DataPlatformConnectionClaimState.WITHDRAWN);
    // A manual claim is never disputed, so only its expiry can turn it off.
    DataPlatformConnectionInfo retiredManual =
        ClaimFixtures.claim(
                "prod_a",
                DataPlatformConnectionClaimOrigin.MANUAL,
                ClaimFixtures.participant("paused", "prod_a", "PROD"))
            .setState(DataPlatformConnectionClaimState.RETIRED);
    EntityService<?> entityService = mock(EntityService.class);
    when(entityService.listLatestAspects(any(), anyString(), anyString(), anyInt(), anyInt()))
        .thenReturn(page(List.of(withdrawn, retiredManual), List.of(LIVE, OTHER), false, 0));
    Set<Urn> all = Set.of(LIVE, OTHER);
    when(entityService.exists(eq(opContext), eq(all), eq(false))).thenReturn(all);
    when(entityService.getLatestEnvelopedAspects(
            eq(opContext), eq(all), eq(Set.of(ASPECT)), eq(false)))
        .thenReturn(
            Map.of(
                LIVE, stored(withdrawn, now - 100 * DAY),
                OTHER, stored(retiredManual, now - 100 * DAY)));

    List<ConnectionClaim> claims =
        new ConnectionClaimStore(
                entityService,
                opContext,
                90,
                Clock.fixed(Instant.ofEpochMilli(now), ZoneOffset.UTC))
            .load();

    // The release sweep finds a recipe's claims here: hiding them would keep it listed forever.
    assertEquals(claims.size(), 2);
    assertTrue(claims.stream().allMatch(claim -> claim.isListing("paused")));
    assertTrue(claims.stream().noneMatch(ConnectionClaim::resolves));
  }

  @Test
  public void testOneExpiredClaimIsReadAsItIsServed() throws Exception {
    OperationContext opContext = mock(OperationContext.class);
    long now = 1_000L * DAY;
    DataPlatformConnectionInfo retired =
        ClaimFixtures.claim("prod_a", DataPlatformConnectionClaimOrigin.CONNECTOR)
            .setState(DataPlatformConnectionClaimState.RETIRED);
    EntityService<?> entityService = mock(EntityService.class);
    when(entityService.getLatestEnvelopedAspects(
            eq(opContext), any(), eq(Set.of(ASPECT)), eq(false)))
        .thenReturn(
            Map.of(
                LIVE, stored(retired, now - 100 * DAY),
                OTHER, stored(retired, now - DAY)));
    when(entityService.exists(eq(opContext), anyCollection(), eq(false)))
        .thenReturn(Set.of(LIVE, OTHER));
    ConnectionClaimStore store =
        new ConnectionClaimStore(
            entityService, opContext, 90, Clock.fixed(Instant.ofEpochMilli(now), ZoneOffset.UTC));

    // Consumers no longer get the expired one, so an operator must not be told it resolves.
    assertEquals(store.load(LIVE).getResolution(), ClaimResolution.WITHDRAWN);
    assertTrue(store.load(OTHER).resolves());
  }

  @Test
  public void testOneAliasIsReadWithTheClaimItResolvesThrough() throws Exception {
    OperationContext opContext = mock(OperationContext.class);
    EntityService<?> entityService = mock(EntityService.class);
    Map<Urn, DataPlatformConnectionInfo> stored =
        Map.of(
            LIVE,
            info()
                .setInstance(
                    UrnUtils.getUrn(
                        "urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_a)")),
            connection('2'),
            info().setAliasOf(LIVE),
            connection('3'),
            info().setAliasOf(connection('9')));
    when(entityService.getLatestEnvelopedAspects(
            eq(opContext), any(), eq(Set.of(ASPECT)), eq(false)))
        .thenAnswer(
            invocation -> {
              Set<Urn> urns = invocation.getArgument(1);
              Map<Urn, List<EnvelopedAspect>> found = new HashMap<>();
              for (Urn urn : urns) {
                if (stored.containsKey(urn)) {
                  found.putAll(Map.of(urn, stored(stored.get(urn))));
                }
              }
              return found;
            });
    when(entityService.exists(eq(opContext), anyCollection(), eq(false)))
        .thenAnswer(invocation -> invocation.getArgument(1));
    ConnectionClaimStore store =
        new ConnectionClaimStore(entityService, opContext, 0, Clock.systemUTC());
    ConnectionClaim alias = store.load(connection('2'));
    assertEquals(alias.getInstance(), "prod_a");
    assertEquals(alias.getAliasOf(), LIVE);
    // An operator still sees an alias whose target is gone, as one that resolves to nothing.
    ConnectionClaim dangling = store.load(connection('3'));
    assertEquals(dangling.getAliasOf(), connection('9'));
    assertEquals(dangling.getResolution(), ClaimResolution.WITHDRAWN);
  }

  @Test
  public void testAliasesFollowTheirTargetsCurrentInstance() {
    Urn target = connection('1');
    ConnectionClaim server = claim(target, "snowflake", "prod_b", null);
    ConnectionClaim loadBalancer = claim(connection('2'), "snowflake", null, target);
    ConnectionClaim readReplica = claim(connection('3'), "snowflake", null, target);
    ConnectionClaim otherPlatform = claim(connection('4'), "postgres", null, target);
    ConnectionClaim dangling = claim(connection('5'), "snowflake", null, connection('9'));
    ConnectionClaim chained = claim(connection('6'), "snowflake", null, connection('2'));

    List<ConnectionClaim> resolved =
        ConnectionClaimStore.resolveAliases(
            List.of(server, loadBalancer, readReplica, otherPlatform, dangling, chained));

    List<ConnectionClaim> resolving = resolved.stream().filter(ConnectionClaim::resolves).toList();
    assertEquals(
        resolving.stream().map(ConnectionClaim::getUrn).toList(),
        List.of(target, connection('2'), connection('3')));
    for (ConnectionClaim claim : resolving) {
      assertEquals(claim.getInstance(), "prod_b");
      assertEquals(claim.getEnv(), "PROD");
    }
    // An operator can still find, and remove, an alias that names no claim it can stand for.
    assertEquals(
        resolved.stream()
            .filter(c -> c.getResolution() == ClaimResolution.WITHDRAWN)
            .map(ConnectionClaim::getUrn)
            .toList(),
        List.of(connection('4'), connection('5'), connection('6')));
  }

  @Test
  public void testAnAliasOfASoftDeletedClaimResolvesToNothing() {
    ConnectionClaim removed =
        claim(connection('1'), "snowflake", "prod_b", null).toBuilder().removed(true).build();
    ConnectionClaim alias = claim(connection('2'), "snowflake", null, connection('1'));

    ConnectionClaim resolved = ConnectionClaimStore.resolveAliases(List.of(removed, alias)).get(1);

    assertEquals(resolved.getResolution(), ClaimResolution.WITHDRAWN);
    assertNull(resolved.getInstance());
  }

  @Test
  public void testAnAliasResolvesInItsTargetsState() {
    Urn active = connection('1');
    Urn withdrawn = connection('2');
    List<ConnectionClaim> resolved =
        ConnectionClaimStore.resolveAliases(
            List.of(
                claim(active, "snowflake", null, null).toBuilder().state("ACTIVE").build(),
                claim(withdrawn, "snowflake", null, null).toBuilder()
                    .state("RETIRED")
                    .resolution(ClaimResolution.WITHDRAWN)
                    .build(),
                claim(connection('3'), "snowflake", null, active).toBuilder()
                    .state("RETIRED")
                    .build(),
                claim(connection('4'), "snowflake", null, withdrawn).toBuilder()
                    .state("ACTIVE")
                    .build()));

    assertEquals(resolved.get(2).getState(), "ACTIVE");
    assertEquals(resolved.get(2).getResolution(), ClaimResolution.RESOLVES);
    assertEquals(resolved.get(3).getState(), "RETIRED");
    assertEquals(resolved.get(3).getResolution(), ClaimResolution.WITHDRAWN);
  }

  @Test
  public void testAnAliasOfAConflictedClaimIsConflicted() {
    Urn disputed = connection('1');
    List<ConnectionClaim> resolved =
        ConnectionClaimStore.resolveAliases(
            List.of(
                claim(disputed, "snowflake", "prod_a", null).toBuilder()
                    .resolution(ClaimResolution.CONFLICTED)
                    .build(),
                claim(connection('2'), "snowflake", null, disputed)));

    assertEquals(resolved.get(1).getResolution(), ClaimResolution.CONFLICTED);
  }

  @Test
  public void testAnAliasOfADisputedClaimSaysWhoDisagreesWithoutListingThem() {
    Urn disputed = connection('1');
    List<ConnectionClaim> resolved =
        ConnectionClaimStore.resolveAliases(
            List.of(
                claim(disputed, "snowflake", "prod_a", null).toBuilder()
                    .participants(
                        List.of(
                            participant("recipe_a", "prod_a", true),
                            participant("recipe_b", "prod_b", false)))
                    .resolution(ClaimResolution.RESOLVES_DISPUTED)
                    .dispute("recipe_b uses prod_b")
                    .build(),
                claim(connection('2'), "snowflake", null, disputed)));

    ConnectionClaim alias = resolved.get(1);
    assertEquals(alias.getResolution(), ClaimResolution.RESOLVES_DISPUTED);
    assertEquals(alias.getDispute(), "recipe_b uses prod_b");
    // A recipe's own lookup must not find the alias: it would try to release it.
    assertFalse(alias.isListing("recipe_a"));
    assertFalse(alias.isListing("recipe_b"));
  }

  private static Urn connection(char id) {
    return UrnUtils.getUrn("urn:li:dataPlatformConnection:" + String.valueOf(id).repeat(64));
  }

  private static ConnectionClaim.Participant participant(
      String pipeline, String instance, boolean holds) {
    return new ConnectionClaim.Participant(
        pipeline, instance, "PROD", List.of(), "urn:li:corpuser:ingestion", 0L, holds);
  }

  private static ConnectionClaim claim(Urn urn, String platform, String instance, Urn aliasOf) {
    return ConnectionClaim.builder()
        .urn(urn)
        .platform(platform)
        .instance(instance)
        .env(aliasOf == null ? "PROD" : null)
        .aliasOf(aliasOf)
        .build();
  }
}
