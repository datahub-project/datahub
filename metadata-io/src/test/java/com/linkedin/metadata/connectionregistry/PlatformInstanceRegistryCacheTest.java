package com.linkedin.metadata.connectionregistry;

import static org.mockito.ArgumentMatchers.any;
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
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringArray;
import com.linkedin.dataplatformconnection.DataPlatformConnectionClaimOrigin;
import com.linkedin.dataplatformconnection.DataPlatformConnectionInfo;
import com.linkedin.metadata.connectionregistry.PlatformInstanceRegistryCache.Claim;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ListResult;
import com.linkedin.metadata.query.ExtraInfo;
import com.linkedin.metadata.query.ExtraInfoArray;
import com.linkedin.metadata.query.ListResultMetadata;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Set;
import org.testng.annotations.Test;

public class PlatformInstanceRegistryCacheTest {

  private static final Urn LIVE =
      UrnUtils.getUrn(
          "urn:li:dataPlatformConnection:"
              + "5cfd5de7c77611133564e1fdab6f726110ea2ea49a1ef201fd9c5f1e039aeaf6");
  private static final Urn REMOVED =
      UrnUtils.getUrn("urn:li:dataPlatformConnection:" + "0".repeat(64));

  private static DataPlatformConnectionInfo info() {
    return new DataPlatformConnectionInfo()
        .setPlatform(UrnUtils.getUrn("urn:li:dataPlatform:snowflake"))
        .setConnectionNamespace("snowflake://myorg-acct1")
        .setOrigin(DataPlatformConnectionClaimOrigin.CONNECTOR);
  }

  private static EntityService<?> storeWith(OperationContext opContext) {
    ExtraInfoArray extraInfos = new ExtraInfoArray();
    for (Urn urn : List.of(LIVE, REMOVED)) {
      extraInfos.add(new ExtraInfo().setUrn(urn).setVersion(0).setAudit(new AuditStamp()));
    }
    EntityService<?> entityService = mock(EntityService.class);
    when(entityService.listLatestAspects(any(), anyString(), anyString(), anyInt(), anyInt()))
        .thenReturn(
            ListResult.<RecordTemplate>builder()
                .values(List.of(info(), info()))
                .metadata(new ListResultMetadata().setExtraInfos(extraInfos))
                .hasNext(false)
                .build());
    when(entityService.exists(eq(opContext), eq(Set.of(LIVE, REMOVED)), eq(false)))
        .thenReturn(Set.of(LIVE));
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
  public void testClaimWithoutInstanceHasNullInstance() {
    Claim claim = PlatformInstanceRegistryCache.toClaim(LIVE, info());

    assertNull(claim.getInstance());
    assertNull(claim.getEnv());
  }

  @Test
  public void testSoftDeletedConnectionIsLeftOut() {
    OperationContext opContext = mock(OperationContext.class);
    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(storeWith(opContext), opContext, 0)) {
      assertEquals(cache.getClaims().stream().map(Claim::getUrn).toList(), List.of(LIVE));
    }
  }

  @Test
  public void testClaimsAreLoadedOnceUntilRefreshed() {
    OperationContext opContext = mock(OperationContext.class);
    EntityService<?> entityService = storeWith(opContext);
    // A long interval, so only explicit refreshes reload in this test.
    try (PlatformInstanceRegistryCache cache =
        new PlatformInstanceRegistryCache(entityService, opContext, 3600)) {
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
