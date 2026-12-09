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
import static org.testng.Assert.assertNull;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.FabricType;
import com.linkedin.common.FabricTypeNames;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimState;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache.Claim;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ListResult;
import com.linkedin.metadata.query.ExtraInfo;
import com.linkedin.metadata.query.ExtraInfoArray;
import com.linkedin.metadata.query.ListResultMetadata;
import io.datahubproject.metadata.context.OperationContext;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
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

  private static EntityService<?> storeWith(OperationContext opContext) {
    EntityService<?> entityService = mock(EntityService.class);
    when(entityService.listLatestAspects(any(), anyString(), anyString(), anyInt(), anyInt()))
        .thenReturn(page(List.of(info(), info()), List.of(LIVE, REMOVED), false, 0));
    when(entityService.exists(eq(opContext), eq(Set.of(LIVE, REMOVED)), eq(false)))
        .thenReturn(Set.of(LIVE));
    when(entityService.getLatestAspects(
            eq(opContext), eq(Set.of(LIVE)), eq(Set.of(ASPECT)), eq(false)))
        .thenReturn(Map.of(LIVE, List.of(info())));
    return entityService;
  }

  @Test
  public void testClaimCarriesInstanceIdEnvAndPipelines() {
    DataPlatformConnectionInfo info =
        info()
            .setInstance(
                UrnUtils.getUrn(
                    "urn:li:dataPlatformInstance:(urn:li:dataPlatform:snowflake,prod_a)"))
            .setEnv(FabricType.PROD)
            .setClaimedBy(new StringArray(List.of("snowflake-prod")));

    Claim claim = PlatformInstanceRegistryCache.toClaim(LIVE, info);

    assertEquals(claim.getPlatform(), "snowflake");
    assertEquals(claim.getKey(), LIVE.getId());
    assertEquals(claim.getInstance(), "prod_a");
    assertEquals(claim.getEnv(), "PROD");
    assertEquals(claim.getClaimedBy(), List.of("snowflake-prod"));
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
  }

  @Test
  public void testRetiredClaimExpiresAfterTheTtl() {
    OperationContext opContext = mock(OperationContext.class);
    long now = 1_000L * 86_400_000L;
    Urn activeOld = UrnUtils.getUrn("urn:li:dataPlatformConnection:" + "2".repeat(64));
    ExtraInfoArray extraInfos = new ExtraInfoArray();
    extraInfos.add(writtenDaysAgo(LIVE, now, 10));
    extraInfos.add(writtenDaysAgo(OTHER, now, 100));
    extraInfos.add(writtenDaysAgo(activeOld, now, 200));
    EntityService<?> entityService = mock(EntityService.class);
    when(entityService.listLatestAspects(any(), anyString(), anyString(), anyInt(), anyInt()))
        .thenReturn(
            ListResult.<RecordTemplate>builder()
                .values(List.of(info(), info(), info()))
                .metadata(new ListResultMetadata().setExtraInfos(extraInfos))
                .hasNext(false)
                .nextStart(0)
                .build());
    Set<Urn> all = Set.of(LIVE, OTHER, activeOld);
    when(entityService.exists(eq(opContext), eq(all), eq(false))).thenReturn(all);
    when(entityService.getLatestAspects(eq(opContext), eq(all), eq(Set.of(ASPECT)), eq(false)))
        .thenReturn(
            Map.of(
                LIVE, List.of(info().setState(DataPlatformConnectionClaimState.RETIRED)),
                OTHER, List.of(info().setState(DataPlatformConnectionClaimState.RETIRED)),
                activeOld, List.of(info().setState(DataPlatformConnectionClaimState.ACTIVE))));

    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(
            entityService,
            opContext,
            0,
            90,
            Clock.fixed(Instant.ofEpochMilli(now), ZoneOffset.UTC))) {
      // Retired 100 days ago: gone. Retired 10 days ago, or active however old: kept.
      assertEquals(
          cache.getClaims().stream().map(Claim::getUrn).collect(Collectors.toSet()),
          Set.of(LIVE, activeOld));
    }
  }

  private static ExtraInfo writtenDaysAgo(Urn urn, long now, int days) {
    return new ExtraInfo()
        .setUrn(urn)
        .setVersion(0)
        .setAudit(new AuditStamp().setTime(now - days * 86_400_000L));
  }

  @Test
  public void testSoftDeletedConnectionIsLeftOut() {
    OperationContext opContext = mock(OperationContext.class);
    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(
            storeWith(opContext), opContext, 0, 0, Clock.systemUTC())) {
      assertEquals(cache.getClaims().stream().map(Claim::getUrn).toList(), List.of(LIVE));
    }
  }

  @Test
  public void testClaimsKeepTheirUrnWhenAPageDropsARow() {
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
    when(entityService.getLatestAspects(eq(opContext), any(), eq(Set.of(ASPECT)), eq(false)))
        .thenReturn(Map.of(LIVE, List.of(), OTHER, List.of(info("snowflake://b"))));

    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(entityService, opContext, 0, 0, Clock.systemUTC())) {
      List<Claim> claims = cache.getClaims();
      assertEquals(claims.stream().map(Claim::getUrn).toList(), List.of(OTHER));
      assertEquals(claims.get(0).getState(), "ACTIVE");
    }
  }

  @Test
  public void testClaimsAreLoadedOnceUntilRefreshed() {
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
}
