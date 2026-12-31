package com.linkedin.datahub.graphql.resolvers.load;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.TestUtils;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.TimeSeriesAspect;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.EnvelopedAspect;
import com.linkedin.metadata.entity.versioning.EntityVersioningService;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import org.dataloader.DataLoader;
import org.dataloader.DataLoaderRegistry;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.testng.annotations.Test;

/**
 * Unit tests for {@link TimeSeriesAspectResolver#get(DataFetchingEnvironment)}.
 *
 * <p>Covers: DataLoader path, fallback-to-client (loader absent), fallback-to-client (batch
 * disabled), and authorization denial.
 */
public class TimeSeriesAspectResolverTest {

  private final EntityVersioningService versioningService =
      Mockito.mock(EntityVersioningService.class);

  private static final String DATASET_URN =
      "urn:li:dataset:(urn:li:dataPlatform:mysql,db.table,PROD)";
  private static final String CHART_URN = "urn:li:chart:(looker,chart1)";

  // ---------- helpers ----------

  /** Builds a minimal mock DataFetchingEnvironment for a given entity urn and context. */
  private static DataFetchingEnvironment mockEnv(
      final String urn,
      final EntityType entityType,
      final QueryContext queryContext,
      final DataLoaderRegistry registry) {

    final Entity source = Mockito.mock(Entity.class);
    Mockito.when(source.getUrn()).thenReturn(urn);
    Mockito.when(source.getType()).thenReturn(entityType);

    final DataFetchingEnvironment env = Mockito.mock(DataFetchingEnvironment.class);
    Mockito.when(env.getSource()).thenReturn(source);
    Mockito.when(env.getContext()).thenReturn(queryContext);
    Mockito.when(env.getDataLoaderRegistry()).thenReturn(registry);

    // All time/limit arguments default to null
    Mockito.when(env.getArgumentOrDefault(eq("startTimeMillis"), nullable(Long.class)))
        .thenReturn(null);
    Mockito.when(env.getArgumentOrDefault(eq("endTimeMillis"), nullable(Long.class)))
        .thenReturn(null);
    Mockito.when(env.getArgumentOrDefault(eq("limit"), nullable(Integer.class))).thenReturn(null);
    Mockito.when(env.getArgument("filter")).thenReturn(null);

    return env;
  }

  // ---------- tests ----------

  /**
   * When the DataLoader is present in the registry and batch loading is enabled, the resolver must
   * delegate to {@code loader.load(key)} and NOT invoke {@code
   * EntityClient.getTimeseriesAspectValues}.
   */
  @Test
  public void testGetUsesDataLoaderWhenAvailable() throws Exception {
    final EntityClient mockClient = Mockito.mock(EntityClient.class);
    final QueryContext allowCtx = TestUtils.getMockAllowContext();

    // Set up a mock DataLoader that returns one aspect
    @SuppressWarnings("unchecked")
    final DataLoader<TimeseriesAspectBatchLoader.Key, List<EnvelopedAspect>> loader =
        Mockito.mock(DataLoader.class);
    final EnvelopedAspect envelopedAspect = Mockito.mock(EnvelopedAspect.class);
    Mockito.when(loader.load(any()))
        .thenReturn(CompletableFuture.completedFuture(List.of(envelopedAspect)));

    final DataLoaderRegistry registry = Mockito.mock(DataLoaderRegistry.class);
    Mockito.doReturn(loader).when(registry).getDataLoader(TimeseriesAspectBatchLoader.LOADER_NAME);

    // The mapper converts the EnvelopedAspect to a concrete TimeSeriesAspect subtype
    final TimeSeriesAspect mappedAspect = Mockito.mock(TimeSeriesAspect.class);

    final TimeSeriesAspectResolver resolver =
        new TimeSeriesAspectResolver(
            mockClient,
            versioningService,
            Constants.CHART_ENTITY_NAME,
            "chartStatistics",
            (ctx, aspect) -> mappedAspect,
            /* sort= */ null,
            /* batchLoadEnabled= */ true);

    final DataFetchingEnvironment env = mockEnv(CHART_URN, EntityType.CHART, allowCtx, registry);

    final List<TimeSeriesAspect> result = resolver.get(env).get();

    // DataLoader must have been called once with a key for this urn
    Mockito.verify(loader, Mockito.times(1)).load(any(TimeseriesAspectBatchLoader.Key.class));
    // The fallback client path must NOT have been invoked
    Mockito.verify(mockClient, Mockito.never())
        .getTimeseriesAspectValues(any(), any(), any(), any(), any(), any(), any(), any(), any());

    assertEquals(result.size(), 1);
    assertEquals(result.get(0), mappedAspect);
  }

  /**
   * When the DataLoaderRegistry returns {@code null} for the loader name, the resolver must fall
   * back to a direct {@code EntityClient.getTimeseriesAspectValues} call.
   */
  @Test
  public void testGetFallsBackToClientWhenLoaderAbsent() throws Exception {
    final EntityClient mockClient = Mockito.mock(EntityClient.class);
    final QueryContext allowCtx = TestUtils.getMockAllowContext();

    // Registry does not have a loader registered
    final DataLoaderRegistry registry = Mockito.mock(DataLoaderRegistry.class);
    Mockito.when(registry.getDataLoader(TimeseriesAspectBatchLoader.LOADER_NAME)).thenReturn(null);

    final EnvelopedAspect envelopedAspect = Mockito.mock(EnvelopedAspect.class);
    Mockito.when(
            mockClient.getTimeseriesAspectValues(
                any(), any(), any(), any(), any(), any(), any(), any(), any()))
        .thenReturn(List.of(envelopedAspect));

    final TimeSeriesAspect mappedAspect = Mockito.mock(TimeSeriesAspect.class);

    final TimeSeriesAspectResolver resolver =
        new TimeSeriesAspectResolver(
            mockClient,
            versioningService,
            Constants.CHART_ENTITY_NAME,
            "chartStatistics",
            (ctx, aspect) -> mappedAspect,
            /* sort= */ null,
            /* batchLoadEnabled= */ true);

    final DataFetchingEnvironment env = mockEnv(CHART_URN, EntityType.CHART, allowCtx, registry);

    final List<TimeSeriesAspect> result = resolver.get(env).get();

    Mockito.verify(mockClient, Mockito.times(1))
        .getTimeseriesAspectValues(any(), any(), any(), any(), any(), any(), any(), any(), any());
    assertEquals(result.size(), 1);
    assertEquals(result.get(0), mappedAspect);
  }

  /**
   * When batch loading is explicitly disabled at construction time, the resolver must use the
   * client fallback even when a DataLoader is present in the registry.
   */
  @Test
  public void testGetFallsBackToClientWhenBatchLoadDisabled() throws Exception {
    final EntityClient mockClient = Mockito.mock(EntityClient.class);
    final QueryContext allowCtx = TestUtils.getMockAllowContext();

    // A loader IS registered, but batchLoadEnabled=false — it must be ignored.
    @SuppressWarnings("unchecked")
    final DataLoader<TimeseriesAspectBatchLoader.Key, List<EnvelopedAspect>> loader =
        Mockito.mock(DataLoader.class);
    final DataLoaderRegistry registry = Mockito.mock(DataLoaderRegistry.class);
    Mockito.doReturn(loader).when(registry).getDataLoader(TimeseriesAspectBatchLoader.LOADER_NAME);

    final EnvelopedAspect envelopedAspect = Mockito.mock(EnvelopedAspect.class);
    Mockito.when(
            mockClient.getTimeseriesAspectValues(
                any(), any(), any(), any(), any(), any(), any(), any(), any()))
        .thenReturn(List.of(envelopedAspect));

    final TimeSeriesAspect mappedAspect = Mockito.mock(TimeSeriesAspect.class);

    // batchLoadEnabled = false
    final TimeSeriesAspectResolver resolver =
        new TimeSeriesAspectResolver(
            mockClient,
            versioningService,
            Constants.CHART_ENTITY_NAME,
            "chartStatistics",
            (ctx, aspect) -> mappedAspect,
            /* sort= */ null,
            /* batchLoadEnabled= */ false);

    final DataFetchingEnvironment env = mockEnv(CHART_URN, EntityType.CHART, allowCtx, registry);

    final List<TimeSeriesAspect> result = resolver.get(env).get();

    // The DataLoader must never be consulted
    Mockito.verify(loader, Mockito.never()).load(any());
    // The client fallback must have fired
    Mockito.verify(mockClient, Mockito.times(1))
        .getTimeseriesAspectValues(any(), any(), any(), any(), any(), any(), any(), any(), any());
    assertEquals(result.size(), 1);
    assertEquals(result.get(0), mappedAspect);
  }

  /**
   * When the DataLoader delivers an empty list for a key — the value {@code batchLoad} emits for
   * URNs with no matching timeseries documents — the resolver must return an empty list rather than
   * crashing. This is the standard DataLoader positional contract: every slot is filled, missing
   * data gets {@code emptyList()}.
   */
  @Test
  public void testGetDataLoaderEmptyResultReturnsEmptyList() throws Exception {
    final EntityClient mockClient = Mockito.mock(EntityClient.class);
    final QueryContext allowCtx = TestUtils.getMockAllowContext();

    @SuppressWarnings("unchecked")
    final DataLoader<TimeseriesAspectBatchLoader.Key, List<EnvelopedAspect>> loader =
        Mockito.mock(DataLoader.class);
    Mockito.when(loader.load(any()))
        .thenReturn(CompletableFuture.completedFuture(java.util.Collections.emptyList()));

    final DataLoaderRegistry registry = Mockito.mock(DataLoaderRegistry.class);
    Mockito.doReturn(loader).when(registry).getDataLoader(TimeseriesAspectBatchLoader.LOADER_NAME);

    final TimeSeriesAspectResolver resolver =
        new TimeSeriesAspectResolver(
            mockClient,
            versioningService,
            Constants.CHART_ENTITY_NAME,
            "chartStatistics",
            (ctx, aspect) -> Mockito.mock(TimeSeriesAspect.class),
            /* sort= */ null,
            /* batchLoadEnabled= */ true);

    final DataFetchingEnvironment env = mockEnv(CHART_URN, EntityType.CHART, allowCtx, registry);

    final List<TimeSeriesAspect> result = resolver.get(env).get();

    assertTrue(
        result.isEmpty(), "Expected empty list when DataLoader returns no documents for URN");
    Mockito.verify(mockClient, Mockito.never())
        .getTimeseriesAspectValues(any(), any(), any(), any(), any(), any(), any(), any(), any());
  }

  /**
   * Simulates a search-results page where one dataset's profile is accessible and another's is not.
   * The resolver is called once per entity; each call performs its own auth check before
   * dispatching to the DataLoader. The unauthorized URN must short-circuit to emptyList without
   * submitting a key, so it cannot receive or contaminate data for the authorized URN that is
   * batched in the same request.
   */
  @Test
  public void testGetMixedAuthorizationDoesNotCrossContaminate() throws Exception {
    final EntityClient mockClient = Mockito.mock(EntityClient.class);

    @SuppressWarnings("unchecked")
    final DataLoader<TimeseriesAspectBatchLoader.Key, List<EnvelopedAspect>> loader =
        Mockito.mock(DataLoader.class);
    final EnvelopedAspect envelopedAspect = Mockito.mock(EnvelopedAspect.class);
    Mockito.when(loader.load(any()))
        .thenReturn(CompletableFuture.completedFuture(List.of(envelopedAspect)));

    final DataLoaderRegistry registry = Mockito.mock(DataLoaderRegistry.class);
    Mockito.doReturn(loader).when(registry).getDataLoader(TimeseriesAspectBatchLoader.LOADER_NAME);

    final TimeSeriesAspect mappedAspect = Mockito.mock(TimeSeriesAspect.class);

    // Both calls use the same resolver (dataset + datasetProfile triggers the privilege check).
    final TimeSeriesAspectResolver resolver =
        new TimeSeriesAspectResolver(
            mockClient,
            versioningService,
            Constants.DATASET_ENTITY_NAME,
            Constants.DATASET_PROFILE_ASPECT_NAME,
            (ctx, aspect) -> mappedAspect,
            /* sort= */ null,
            /* batchLoadEnabled= */ true);

    // URN_1 is accessible; URN_2 is not — models a page where the viewer has profile-view
    // permission on some datasets but not others.
    final String secondDatasetUrn = "urn:li:dataset:(urn:li:dataPlatform:mysql,db.restricted,PROD)";
    final DataFetchingEnvironment authorizedEnv =
        mockEnv(DATASET_URN, EntityType.DATASET, TestUtils.getMockAllowContext(), registry);
    final DataFetchingEnvironment unauthorizedEnv =
        mockEnv(
            secondDatasetUrn,
            EntityType.DATASET,
            TestUtils.getMockDenyContextWithOperationContext(),
            registry);

    final List<TimeSeriesAspect> authorizedResult = resolver.get(authorizedEnv).get();
    final List<TimeSeriesAspect> unauthorizedResult = resolver.get(unauthorizedEnv).get();

    // Authorized URN got its data via the DataLoader.
    assertEquals(authorizedResult.size(), 1);
    assertEquals(authorizedResult.get(0), mappedAspect);

    // Unauthorized URN returned empty — no data, no leakage.
    assertTrue(unauthorizedResult.isEmpty());

    // DataLoader.load() was called exactly once: only the authorized URN submitted a key.
    Mockito.verify(loader, Mockito.times(1)).load(any(TimeseriesAspectBatchLoader.Key.class));
    Mockito.verify(mockClient, Mockito.never())
        .getTimeseriesAspectValues(any(), any(), any(), any(), any(), any(), any(), any(), any());
  }

  /**
   * When the actor is not authorized to view the aspect (dataset + datasetProfile combination
   * triggers the VIEW_DATASET_PROFILE_PRIVILEGE check), the resolver must return an empty list
   * without touching the DataLoader or the client.
   */
  @Test
  public void testGetReturnsEmptyListWhenNotAuthorized() throws Exception {
    final EntityClient mockClient = Mockito.mock(EntityClient.class);

    // A deny context whose OperationContext denies all authorizations
    final QueryContext denyCtx = TestUtils.getMockDenyContextWithOperationContext();

    @SuppressWarnings("unchecked")
    final DataLoader<TimeseriesAspectBatchLoader.Key, List<EnvelopedAspect>> loader =
        Mockito.mock(DataLoader.class);
    final DataLoaderRegistry registry = Mockito.mock(DataLoaderRegistry.class);
    Mockito.doReturn(loader).when(registry).getDataLoader(TimeseriesAspectBatchLoader.LOADER_NAME);

    // dataset + datasetProfile triggers the privilege check
    final TimeSeriesAspectResolver resolver =
        new TimeSeriesAspectResolver(
            mockClient,
            versioningService,
            Constants.DATASET_ENTITY_NAME,
            Constants.DATASET_PROFILE_ASPECT_NAME,
            (ctx, aspect) -> Mockito.mock(TimeSeriesAspect.class),
            /* sort= */ null,
            /* batchLoadEnabled= */ true);

    final DataFetchingEnvironment env = mockEnv(DATASET_URN, EntityType.DATASET, denyCtx, registry);

    final List<TimeSeriesAspect> result = resolver.get(env).get();

    assertTrue(result.isEmpty(), "Expected empty list for unauthorized actor");
    Mockito.verify(loader, Mockito.never()).load(any());
    Mockito.verify(mockClient, Mockito.never())
        .getTimeseriesAspectValues(any(), any(), any(), any(), any(), any(), any(), any(), any());
  }

  /**
   * A dataset snapshot has no series of its own: the resolver reads its HEAD's series and caps the
   * end time at the snapshot's creation time, even when the caller asks for a later one.
   */
  @Test
  public void testSnapshotReadsHeadSeriesUpToSnapshotTime() throws Exception {
    final Urn head = UrnUtils.getUrn(DATASET_URN);
    final Urn snapshot =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,db.table~1,PROD)");
    final long snapshotTime = 1_000L;
    VersionSnapshotMarkers.remember(snapshot, head);
    try {
      final EntityClient mockClient = Mockito.mock(EntityClient.class);
      final QueryContext allowCtx = TestUtils.getMockAllowContext();
      enableSnapshotting(allowCtx);

      Mockito.when(versioningService.snapshotAsOfTimestamp(snapshot))
          .thenReturn(Optional.of(snapshotTime));
      Mockito.when(
              mockClient.getTimeseriesAspectValues(
                  any(), any(), any(), any(), any(), any(), any(), any(), any()))
          .thenReturn(List.of(Mockito.mock(EnvelopedAspect.class)));

      final TimeSeriesAspectResolver resolver =
          new TimeSeriesAspectResolver(
              mockClient,
              versioningService,
              Constants.DATASET_ENTITY_NAME,
              "datasetProfile",
              (ctx, aspect) -> Mockito.mock(TimeSeriesAspect.class),
              /* sort= */ null,
              /* batchLoadEnabled= */ false);

      final DataFetchingEnvironment env =
          mockEnv(snapshot.toString(), EntityType.DATASET, allowCtx, null);
      Mockito.when(env.getArgumentOrDefault(eq("endTimeMillis"), nullable(Long.class)))
          .thenReturn(5_000L);
      Mockito.when(env.getArgumentOrDefault(eq("startTimeMillis"), nullable(Long.class)))
          .thenReturn(500L);

      resolver.get(env).get();

      final ArgumentCaptor<String> urnCaptor = ArgumentCaptor.forClass(String.class);
      final ArgumentCaptor<Long> startCaptor = ArgumentCaptor.forClass(Long.class);
      final ArgumentCaptor<Long> endCaptor = ArgumentCaptor.forClass(Long.class);
      Mockito.verify(mockClient)
          .getTimeseriesAspectValues(
              any(),
              urnCaptor.capture(),
              any(),
              any(),
              startCaptor.capture(),
              endCaptor.capture(),
              any(),
              any(),
              any());
      assertEquals(urnCaptor.getValue(), head.toString());
      assertEquals(endCaptor.getValue().longValue(), snapshotTime);
      assertEquals(startCaptor.getValue().longValue(), 500L);
    } finally {
      VersionSnapshotMarkers.forget(snapshot);
    }
  }

  /** With no end time requested, the key sent to the DataLoader still stops at the snapshot. */
  @Test
  public void testSnapshotWithoutEndTimeLoadsHeadSeriesUpToSnapshotTime() throws Exception {
    final Urn head = UrnUtils.getUrn(DATASET_URN);
    final Urn snapshot =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,db.table~3,PROD)");
    VersionSnapshotMarkers.remember(snapshot, head);
    try {
      final QueryContext allowCtx = TestUtils.getMockAllowContext();
      enableSnapshotting(allowCtx);
      Mockito.when(versioningService.snapshotAsOfTimestamp(snapshot))
          .thenReturn(Optional.of(1_000L));

      final TimeseriesAspectBatchLoader.Key key =
          loadedDatasetProfileKey(versioningService, snapshot, allowCtx, null);

      assertEquals(key.getUrn(), head.toString());
      assertEquals(key.getEndTimeMillis(), Long.valueOf(1_000L));
    } finally {
      VersionSnapshotMarkers.forget(snapshot);
    }
  }

  /** With the flag off, a snapshot is read like any other entity and nothing is looked up. */
  @Test
  public void testSnapshotReadsItsOwnSeriesWhenSnapshottingIsOff() throws Exception {
    final Urn snapshot =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,db.table~4,PROD)");
    VersionSnapshotMarkers.remember(snapshot, UrnUtils.getUrn(DATASET_URN));
    try {
      final EntityVersioningService unusedService = Mockito.mock(EntityVersioningService.class);

      final TimeseriesAspectBatchLoader.Key key =
          loadedDatasetProfileKey(unusedService, snapshot, TestUtils.getMockAllowContext(), 5_000L);

      assertEquals(key.getUrn(), snapshot.toString());
      assertEquals(key.getEndTimeMillis(), Long.valueOf(5_000L));
      Mockito.verifyNoInteractions(unusedService);
    } finally {
      VersionSnapshotMarkers.forget(snapshot);
    }
  }

  /** A caller who may see the snapshot but not HEAD gets none of HEAD's profiles. */
  @Test
  public void testSnapshotProfilesRequireAccessToHead() throws Exception {
    final Urn head = UrnUtils.getUrn(DATASET_URN);
    final Urn snapshot =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,db.table~2,PROD)");
    VersionSnapshotMarkers.remember(snapshot, head);
    try {
      final EntityClient mockClient = Mockito.mock(EntityClient.class);
      final Authorizer authorizer = Mockito.mock(Authorizer.class);
      Mockito.when(authorizer.authorize(any(AuthorizationRequest.class)))
          .thenAnswer(
              inv -> {
                final AuthorizationRequest request = inv.getArgument(0);
                final boolean forHead =
                    request
                        .getResourceSpec()
                        .map(spec -> head.toString().equals(spec.getEntity()))
                        .orElse(false);
                return new AuthorizationResult(
                    request,
                    forHead ? AuthorizationResult.Type.DENY : AuthorizationResult.Type.ALLOW,
                    "");
              });
      final Authentication authentication =
          new Authentication(new Actor(ActorType.USER, "test"), "creds");
      final QueryContext context = Mockito.mock(QueryContext.class);
      Mockito.when(context.getActorUrn()).thenReturn("urn:li:corpuser:test");
      final OperationContext opContext =
          TestOperationContexts.userContextNoSearchAuthorization(authorizer, authentication);
      Mockito.when(context.getOperationContext()).thenReturn(opContext);
      enableSnapshotting(context);
      Mockito.when(versioningService.snapshotAsOfTimestamp(snapshot))
          .thenReturn(Optional.of(1_000L));

      final TimeSeriesAspectResolver resolver =
          new TimeSeriesAspectResolver(
              mockClient,
              versioningService,
              Constants.DATASET_ENTITY_NAME,
              "datasetProfile",
              (ctx, aspect) -> Mockito.mock(TimeSeriesAspect.class),
              /* sort= */ null,
              /* batchLoadEnabled= */ false);

      final List<TimeSeriesAspect> result =
          resolver.get(mockEnv(snapshot.toString(), EntityType.DATASET, context, null)).get();

      assertTrue(result.isEmpty());
      Mockito.verify(mockClient, Mockito.never())
          .getTimeseriesAspectValues(any(), any(), any(), any(), any(), any(), any(), any(), any());
    } finally {
      VersionSnapshotMarkers.forget(snapshot);
    }
  }

  /** The key the resolver sends to the DataLoader for the dataset's profiles. */
  private static TimeseriesAspectBatchLoader.Key loadedDatasetProfileKey(
      EntityVersioningService service, Urn urn, QueryContext context, Long endTimeMillis)
      throws Exception {
    @SuppressWarnings("unchecked")
    final DataLoader<TimeseriesAspectBatchLoader.Key, List<EnvelopedAspect>> loader =
        Mockito.mock(DataLoader.class);
    Mockito.when(loader.load(any())).thenReturn(CompletableFuture.completedFuture(List.of()));
    final DataLoaderRegistry registry = Mockito.mock(DataLoaderRegistry.class);
    Mockito.doReturn(loader).when(registry).getDataLoader(TimeseriesAspectBatchLoader.LOADER_NAME);
    final TimeSeriesAspectResolver resolver =
        new TimeSeriesAspectResolver(
            Mockito.mock(EntityClient.class),
            service,
            Constants.DATASET_ENTITY_NAME,
            Constants.DATASET_PROFILE_ASPECT_NAME,
            (ctx, aspect) -> Mockito.mock(TimeSeriesAspect.class),
            /* sort= */ null,
            /* batchLoadEnabled= */ true);
    final DataFetchingEnvironment env =
        mockEnv(urn.toString(), EntityType.DATASET, context, registry);
    Mockito.when(env.getArgumentOrDefault(eq("endTimeMillis"), nullable(Long.class)))
        .thenReturn(endTimeMillis);

    resolver.get(env).get();

    final ArgumentCaptor<TimeseriesAspectBatchLoader.Key> key =
        ArgumentCaptor.forClass(TimeseriesAspectBatchLoader.Key.class);
    Mockito.verify(loader).load(key.capture());
    return key.getValue();
  }

  /** Turns entity snapshotting on in the context. */
  private static void enableSnapshotting(QueryContext context) {
    final OperationContext opContext = context.getOperationContext();
    final OperationContext enabled =
        opContext.toBuilder()
            .operationContextConfig(
                opContext.getOperationContextConfig().toBuilder().entitySnapshotting(true).build())
            .build(opContext.getSessionAuthentication(), false);
    Mockito.when(context.getOperationContext()).thenReturn(enabled);
  }
}
