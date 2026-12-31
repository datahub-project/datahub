package com.linkedin.datahub.graphql.resolvers.entity.versioning;

import static com.linkedin.datahub.graphql.TestUtils.getMockAllowContext;
import static com.linkedin.datahub.graphql.TestUtils.getMockDenyContext;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.authorization.config.ViewAuthorizationConfiguration;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.TestUtils;
import com.linkedin.datahub.graphql.exception.AuthorizationException;
import com.linkedin.datahub.graphql.exception.DataHubGraphQLException;
import com.linkedin.datahub.graphql.featureflags.FeatureFlags;
import com.linkedin.datahub.graphql.generated.BatchResolveVersionResult;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.ListCurrentVersionsResult;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.entity.versioning.BatchResolveItem;
import com.linkedin.metadata.entity.versioning.BatchResolveResult;
import com.linkedin.metadata.entity.versioning.CurrentVersionsPage;
import com.linkedin.metadata.entity.versioning.EntityVersioningService;
import com.linkedin.metadata.entity.versioning.VersionSetDeleteResult;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRequest;
import com.linkedin.metadata.entity.versioning.VersionSnapshotResult;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotApiSupport;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.versionset.VersionSetProperties;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class VersionSnapshotResolversTest {

  private static final Urn LIVE_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,db.live,PROD)");
  private static final Urn SNAPSHOT_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,db.live~1,PROD)");
  private static final Urn SET_URN = UrnUtils.getUrn("urn:li:versionSet:(abc,dataset)");

  private EntityVersioningService service;
  private FeatureFlags flags;

  private boolean previousRestApiAuthorization;

  private static void setRestApiAuthorizationEnabled(final boolean enabled) throws Exception {
    final Field field = AuthUtil.class.getDeclaredField("isRestApiAuthorizationEnabled");
    field.setAccessible(true);
    field.setBoolean(null, enabled);
  }

  @BeforeMethod
  public void setup() throws Exception {
    previousRestApiAuthorization = AuthUtil.isRestApiAuthorizationEnabled();
    setRestApiAuthorizationEnabled(true);
    service = mock(EntityVersioningService.class);
    flags = mock(FeatureFlags.class);
    when(flags.isEntityVersioning()).thenReturn(true);
    when(flags.isEntitySnapshotting()).thenReturn(true);
  }

  @AfterMethod
  public void restoreAuthorizationFlag() throws Exception {
    setRestApiAuthorizationEnabled(previousRestApiAuthorization);
  }

  /** A context that denies every authorization request that names one of {@code denied}. */
  private static QueryContext contextDenying(final Set<Urn> denied) {
    final Authorizer authorizer = mock(Authorizer.class);
    when(authorizer.authorize(any(AuthorizationRequest.class)))
        .thenAnswer(
            args -> {
              final AuthorizationRequest request = args.getArgument(0);
              final boolean isDenied =
                  request
                      .getResourceSpec()
                      .map(
                          spec ->
                              denied.stream().anyMatch(u -> u.toString().equals(spec.getEntity())))
                      .orElse(false);
              return new AuthorizationResult(
                  request,
                  isDenied ? AuthorizationResult.Type.DENY : AuthorizationResult.Type.ALLOW,
                  "");
            });
    final Authentication authentication =
        new Authentication(new Actor(ActorType.USER, "test"), "creds");
    final QueryContext context = mock(QueryContext.class);
    when(context.getActorUrn()).thenReturn("urn:li:corpuser:test");
    when(context.getAuthorizer()).thenReturn(authorizer);
    when(context.getAuthentication()).thenReturn(authentication);
    final OperationContext base =
        TestUtils.withDefaultSearchEntityTypes(
            TestOperationContexts.userContextNoSearchAuthorization(authorizer, authentication));
    // View checks only run when view authorization is on for the entity type.
    final OperationContext operationContext =
        base.toBuilder()
            .operationContextConfig(
                base.getOperationContextConfig().toBuilder()
                    .viewAuthorizationConfiguration(
                        ViewAuthorizationConfiguration.builder()
                            .enabled(true)
                            .effectiveUnrestrictedEntityTypes(Set.of())
                            .build())
                    .build())
            .build(base.getSessionAuthentication(), false);
    when(context.getOperationContext()).thenReturn(operationContext);
    return context;
  }

  private static DataFetchingEnvironment env(
      final QueryContext context, final Map<String, Object> args) {
    final DataFetchingEnvironment env = mock(DataFetchingEnvironment.class);
    when(env.getContext()).thenReturn(context);
    args.forEach((k, v) -> when(env.getArgument(k)).thenReturn(v));
    return env;
  }

  private static Map<String, Object> createInput(final Urn urn) {
    return Map.of("input", Map.of("urn", urn.toString()));
  }

  private static VersionSnapshotResult createResult() {
    return new VersionSnapshotResult(SNAPSHOT_URN, "1", SET_URN, false, List.of());
  }

  /** {@code context} with an aspect retriever in which the live entity belongs to {@code set}. */
  private static QueryContext withLiveInSet(final QueryContext context, final Urn set) {
    final AspectRetriever retriever = mock(AspectRetriever.class);
    when(retriever.getLatestAspectObject(
            any(), eq(LIVE_URN), eq(Constants.VERSION_PROPERTIES_ASPECT_NAME)))
        .thenReturn(new Aspect(new VersionProperties().setVersionSet(set).data()));
    final OperationContext opContext = spy(context.getOperationContext());
    doReturn(retriever).when(opContext).getAspectRetriever();
    when(context.getOperationContext()).thenReturn(opContext);
    return context;
  }

  @Test
  public void testCreateAllowed() throws Exception {
    when(service.createVersionSnapshot(any(), eq(LIVE_URN), any())).thenReturn(createResult());
    final var resolver = new VersionSnapshotResolvers.CreateVersionSnapshotResolver(service, flags);

    final var result = resolver.get(env(getMockAllowContext(), createInput(LIVE_URN))).get();

    assertEquals(result.getVersion(), "1");
    assertEquals(result.getVersionSet().getUrn(), SET_URN.toString());
    // The create must refuse if a set appears after the check that saw none.
    final ArgumentCaptor<VersionSnapshotRequest> request =
        ArgumentCaptor.forClass(VersionSnapshotRequest.class);
    verify(service).createVersionSnapshot(any(), eq(LIVE_URN), request.capture());
    assertEquals(
        request.getValue().authorizedVersionSet(),
        new VersionSnapshotRequest.AuthorizedVersionSet(null));
  }

  @Test
  public void testCreateDeniedWithoutEditOnLiveEntity() throws Exception {
    final var resolver = new VersionSnapshotResolvers.CreateVersionSnapshotResolver(service, flags);

    assertThrows(
        AuthorizationException.class,
        () -> resolver.get(env(getMockDenyContext(), createInput(LIVE_URN))));
    verify(service, never()).createVersionSnapshot(any(), any(), any());
  }

  @Test
  public void testCreateIsAuthorizedEvenWithRestApiAuthorizationOff() throws Exception {
    setRestApiAuthorizationEnabled(false);
    final var resolver = new VersionSnapshotResolvers.CreateVersionSnapshotResolver(service, flags);

    assertThrows(
        AuthorizationException.class,
        () -> resolver.get(env(getMockDenyContext(), createInput(LIVE_URN))));
    verify(service, never()).createVersionSnapshot(any(), any(), any());
  }

  @Test
  public void testCreateDeniedWithoutEditOnExistingVersionSet() throws Exception {
    final var resolver = new VersionSnapshotResolvers.CreateVersionSnapshotResolver(service, flags);

    final var future =
        resolver.get(
            env(withLiveInSet(contextDenying(Set.of(SET_URN)), SET_URN), createInput(LIVE_URN)));

    final Exception e = org.testng.Assert.expectThrows(Exception.class, future::get);
    assertTrue(rootCause(e) instanceof AuthorizationException);
    verify(service, never()).createVersionSnapshot(any(), any(), any());
  }

  @Test
  public void testFeatureFlags() {
    final var resolver = new VersionSnapshotResolvers.CreateVersionSnapshotResolver(service, flags);
    when(flags.isEntitySnapshotting()).thenReturn(false);
    assertThrows(
        VersionSnapshotException.class,
        () -> resolver.get(env(getMockAllowContext(), createInput(LIVE_URN))));

    when(flags.isEntitySnapshotting()).thenReturn(true);
    when(flags.isEntityVersioning()).thenReturn(false);
    assertThrows(
        VersionSnapshotException.class,
        () -> resolver.get(env(getMockAllowContext(), createInput(LIVE_URN))));
  }

  @Test
  public void testResolveOfAnUnviewableTargetLooksLikeAMissingEntity() throws Exception {
    when(service.resolveVersion(any(), eq(LIVE_URN), eq("1")))
        .thenReturn(
            new com.linkedin.metadata.entity.versioning.ResolvedVersion(
                LIVE_URN, "1", SNAPSHOT_URN));
    final var resolver =
        new VersionSnapshotResolvers.ResolveVersionResolver(service, flags, List.of());

    final var result =
        resolver
            .get(
                env(
                    contextDenying(Set.of(SNAPSHOT_URN)),
                    Map.of("urn", LIVE_URN.toString(), "version", "1")))
            .get();

    assertNull(result);
  }

  @Test
  public void testResolveOfAnUnviewableLiveUrnNeverReachesTheService() throws Exception {
    final var resolver =
        new VersionSnapshotResolvers.ResolveVersionResolver(service, flags, List.of());

    final var result =
        resolver
            .get(
                env(
                    contextDenying(Set.of(LIVE_URN)),
                    Map.of("urn", LIVE_URN.toString(), "version", "1")))
            .get();

    assertNull(result);
    verify(service, never()).resolveVersion(any(), any(), any());
  }

  @Test
  public void testBatchResolveGarbageUrnFailsOnlyItsItemAndKeepsOrder() throws Exception {
    when(service.batchResolveVersions(any(), anyList()))
        .thenAnswer(
            inv -> {
              final List<BatchResolveItem> items = inv.getArgument(1);
              return items.stream()
                  .map(
                      i ->
                          BatchResolveResult.ok(
                              i,
                              new com.linkedin.metadata.entity.versioning.ResolvedVersion(
                                  i.liveUrn(), i.version(), SNAPSHOT_URN)))
                  .toList();
            });
    final var resolver = new VersionSnapshotResolvers.BatchResolveVersionsResolver(service, flags);

    final List<BatchResolveVersionResult> results =
        resolver
            .get(
                env(
                    getMockAllowContext(),
                    Map.of(
                        "items",
                        List.of(
                            Map.of("urn", "garbage"),
                            Map.of("urn", LIVE_URN.toString(), "version", "1")))))
            .get();

    assertEquals(results.size(), 2);
    assertEquals(results.get(0).getErrorCode(), "INVALID_URN");
    assertNull(results.get(0).getResolved());
    assertEquals(results.get(1).getUrn(), LIVE_URN.toString());
    assertNotNull(results.get(1).getResolved());
    final ArgumentCaptor<List<BatchResolveItem>> sent = ArgumentCaptor.forClass(List.class);
    verify(service).batchResolveVersions(any(), sent.capture());
    assertEquals(sent.getValue().size(), 1);
  }

  @Test
  public void testBatchResolveViewDeniedItemLooksAbsent() throws Exception {
    when(service.batchResolveVersions(any(), anyList()))
        .thenAnswer(
            inv -> {
              final List<BatchResolveItem> items = inv.getArgument(1);
              return items.stream()
                  .map(
                      i ->
                          BatchResolveResult.ok(
                              i,
                              new com.linkedin.metadata.entity.versioning.ResolvedVersion(
                                  i.liveUrn(), "1", SNAPSHOT_URN)))
                  .toList();
            });
    final var resolver = new VersionSnapshotResolvers.BatchResolveVersionsResolver(service, flags);

    final var results =
        resolver
            .get(
                env(
                    contextDenying(Set.of(SNAPSHOT_URN)),
                    Map.of("items", List.of(Map.of("urn", LIVE_URN.toString(), "version", "1")))))
            .get();

    assertNull(results.get(0).getErrorCode());
    assertNull(results.get(0).getResolved().getEntity());
  }

  @Test
  public void testBatchResolveUnviewableLiveUrnIsIndistinguishableFromAMissingOne()
      throws Exception {
    final Urn missing = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,db.gone,PROD)");
    when(service.batchResolveVersions(any(), anyList()))
        .thenAnswer(
            inv -> {
              final List<BatchResolveItem> items = inv.getArgument(1);
              return items.stream()
                  .map(
                      i ->
                          BatchResolveResult.ok(
                              i,
                              new com.linkedin.metadata.entity.versioning.ResolvedVersion(
                                  i.liveUrn(), null, null)))
                  .toList();
            });
    final var resolver = new VersionSnapshotResolvers.BatchResolveVersionsResolver(service, flags);

    final var results =
        resolver
            .get(
                env(
                    contextDenying(Set.of(LIVE_URN)),
                    Map.of(
                        "items",
                        List.of(
                            Map.of("urn", LIVE_URN.toString(), "version", "1"),
                            Map.of("urn", missing.toString(), "version", "1")))))
            .get();

    for (BatchResolveVersionResult r : results) {
      assertNull(r.getErrorCode());
      assertNull(r.getResolved().getVersion());
      assertNull(r.getResolved().getEntity());
    }
    final ArgumentCaptor<List<BatchResolveItem>> sent = ArgumentCaptor.forClass(List.class);
    verify(service).batchResolveVersions(any(), sent.capture());
    assertEquals(sent.getValue().size(), 1);
    assertEquals(sent.getValue().get(0).liveUrn(), missing);
  }

  @Test
  public void testBatchResolveRejectsOversizedRequest() {
    final var resolver = new VersionSnapshotResolvers.BatchResolveVersionsResolver(service, flags);
    final List<Map<String, Object>> items =
        java.util.Collections.nCopies(
            EntityVersioningService.MAX_BATCH_RESOLVE_ITEMS + 1,
            Map.of("urn", LIVE_URN.toString()));

    final var future = resolver.get(env(getMockAllowContext(), Map.of("items", items)));

    final Exception e = org.testng.Assert.expectThrows(Exception.class, future::get);
    assertTrue(e.getCause() instanceof IllegalArgumentException);
    verify(service, never()).batchResolveVersions(any(), anyList());
  }

  @Test
  public void testListCapsCountAndDropsViewDeniedEntries() throws Exception {
    final Urn otherLive =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,db.other,PROD)");
    final Urn otherSnapshot =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:mysql,db.other~1,PROD)");
    when(service.listCurrentVersions(any(), any(), anyInt(), any()))
        .thenReturn(
            new CurrentVersionsPage(
                List.of(
                    new com.linkedin.metadata.entity.versioning.ResolvedVersion(
                        LIVE_URN, "1", SNAPSHOT_URN),
                    new com.linkedin.metadata.entity.versioning.ResolvedVersion(
                        otherLive, "1", otherSnapshot)),
                null));
    final var resolver = new VersionSnapshotResolvers.ListCurrentVersionsResolver(service, flags);
    final DataFetchingEnvironment env =
        env(
            contextDenying(Set.of(otherSnapshot)),
            Map.of("entityType", EntityType.DATASET.name(), "count", 100_000));

    final ListCurrentVersionsResult result = resolver.get(env).get();

    assertEquals(result.getResults().size(), 1);
    assertEquals(result.getResults().get(0).getUrn(), LIVE_URN.toString());
    verify(service)
        .listCurrentVersions(
            any(),
            eq("dataset"),
            eq(EntityVersioningService.MAX_LIST_CURRENT_VERSIONS_COUNT),
            isNull());
  }

  @Test
  public void testListDropsAnItemWhoseLiveUrnIsUnviewable() throws Exception {
    when(service.listCurrentVersions(any(), any(), anyInt(), any()))
        .thenReturn(
            new CurrentVersionsPage(
                List.of(
                    new com.linkedin.metadata.entity.versioning.ResolvedVersion(
                        LIVE_URN, "1", SNAPSHOT_URN)),
                null));
    final var resolver = new VersionSnapshotResolvers.ListCurrentVersionsResolver(service, flags);

    final var result =
        resolver
            .get(
                env(
                    contextDenying(Set.of(LIVE_URN)),
                    Map.of("entityType", EntityType.DATASET.name())))
            .get();

    assertTrue(result.getResults().isEmpty());
  }

  /** {@code context} with an aspect retriever in which the version set records {@code head}. */
  private static QueryContext withSetHead(final QueryContext context, final Urn head) {
    final AspectRetriever retriever = mock(AspectRetriever.class);
    when(retriever.getLatestAspectObject(
            any(), eq(SET_URN), eq(Constants.VERSION_SET_PROPERTIES_ASPECT_NAME)))
        .thenReturn(new Aspect(new VersionSetProperties().setHead(head).data()));
    final OperationContext opContext = spy(context.getOperationContext());
    doReturn(retriever).when(opContext).getAspectRetriever();
    when(context.getOperationContext()).thenReturn(opContext);
    return context;
  }

  private static Map<String, Object> deleteInput(final Urn versionSet) {
    return Map.of("input", Map.of("versionSet", versionSet.toString()));
  }

  @Test
  public void testDeleteVersionSetNeedsDeleteOnTheSetAndOnHead() {
    final var resolver = new VersionSnapshotResolvers.DeleteVersionSetResolver(service);

    for (Urn denied : List.of(SET_URN, LIVE_URN)) {
      final var future =
          resolver.get(
              env(withSetHead(contextDenying(Set.of(denied)), LIVE_URN), deleteInput(SET_URN)));

      final Exception e = org.testng.Assert.expectThrows(Exception.class, future::get);
      assertTrue(rootCause(e) instanceof AuthorizationException);
    }
    verify(service, never()).deleteVersionSet(any(), any());
  }

  @Test
  public void testDeleteVersionSetReturnsWhatWasDeleted() throws Exception {
    when(service.deleteVersionSet(any(), eq(SET_URN)))
        .thenReturn(new VersionSetDeleteResult(SET_URN, LIVE_URN, List.of(SNAPSHOT_URN), 2, false));
    final var resolver = new VersionSnapshotResolvers.DeleteVersionSetResolver(service);

    final var result =
        resolver
            .get(env(withSetHead(contextDenying(Set.of()), LIVE_URN), deleteInput(SET_URN)))
            .get();

    assertEquals(result.getVersionSet(), SET_URN.toString());
    assertEquals(result.getHead(), LIVE_URN.toString());
    assertEquals(result.getDeletedSnapshots(), List.of(SNAPSHOT_URN.toString()));
    assertEquals(result.getDeletedColumnCopies(), 2);
    assertFalse(result.getQueued());
  }

  @Test
  public void testDeleteVersionSetSaysWhenItIsQueued() throws Exception {
    when(service.deleteVersionSet(any(), eq(SET_URN)))
        .thenReturn(VersionSetDeleteResult.queued(SET_URN, LIVE_URN));
    final var resolver = new VersionSnapshotResolvers.DeleteVersionSetResolver(service);

    final var result =
        resolver
            .get(env(withSetHead(contextDenying(Set.of()), LIVE_URN), deleteInput(SET_URN)))
            .get();

    assertTrue(result.getQueued());
  }

  /** Nothing is left to authorize on, and the set must stay deletable. */
  @Test
  public void testDeleteVersionSetNeedsDeleteOnTheSetAloneOnceHeadIsGone() throws Exception {
    when(service.deleteVersionSet(any(), eq(SET_URN)))
        .thenReturn(new VersionSetDeleteResult(SET_URN, LIVE_URN, List.of(), 0, false));
    final var resolver = new VersionSnapshotResolvers.DeleteVersionSetResolver(service);
    final QueryContext context = withSetHead(contextDenying(Set.of(LIVE_URN)), LIVE_URN);
    final AspectRetriever retriever = context.getOperationContext().getAspectRetriever();
    when(retriever.entityExists(any(), eq(Set.of(LIVE_URN)))).thenReturn(Map.of(LIVE_URN, false));

    resolver.get(env(context, deleteInput(SET_URN))).get();

    verify(service).deleteVersionSet(any(), eq(SET_URN));

    // A lookup that failed says nothing about HEAD.
    when(retriever.entityExists(any(), eq(Set.of(LIVE_URN))))
        .thenThrow(new IllegalStateException("storage down"));
    final var failed = resolver.get(env(context, deleteInput(SET_URN)));
    org.testng.Assert.expectThrows(Exception.class, failed::get);
    verify(service, times(1)).deleteVersionSet(any(), any());
  }

  /** Its first snapshot could give it a HEAD that the caller was not checked on. */
  @Test
  public void testDeleteVersionSetStopsAtASetThatHadNoHeadWhenItWasChecked() {
    final var resolver = new VersionSnapshotResolvers.DeleteVersionSetResolver(service);
    final QueryContext context = withSetHead(contextDenying(Set.of(LIVE_URN)), LIVE_URN);
    final AspectRetriever retriever = context.getOperationContext().getAspectRetriever();

    for (Aspect notSnapshotSet :
        Arrays.asList(null, new Aspect(new VersionSetProperties().data()))) {
      when(retriever.getLatestAspectObject(
              any(), eq(SET_URN), eq(Constants.VERSION_SET_PROPERTIES_ASPECT_NAME)))
          .thenReturn(notSnapshotSet);
      final var future = resolver.get(env(context, deleteInput(SET_URN)));

      final Exception e = org.testng.Assert.expectThrows(Exception.class, future::get);
      assertTrue(rootCause(e) instanceof VersionSnapshotException);
    }
    verify(service, never()).deleteVersionSet(any(), any());
  }

  @Test
  public void testDeleteVersionSetRejectsAnotherEntityType() {
    final var resolver = new VersionSnapshotResolvers.DeleteVersionSetResolver(service);

    final var future = resolver.get(env(getMockAllowContext(), deleteInput(LIVE_URN)));

    final Exception e = org.testng.Assert.expectThrows(Exception.class, future::get);
    assertTrue(rootCause(e) instanceof IllegalArgumentException);
    verify(service, never()).deleteVersionSet(any(), any());
  }

  private static Throwable rootCause(final Throwable t) {
    Throwable current = t;
    while (current.getCause() != null
        && !(current instanceof AuthorizationException)
        && !(current instanceof DataHubGraphQLException)) {
      current = current.getCause();
    }
    return current;
  }

  @Test
  public void testListResolvesTheTypeNameInAnyFormAndRejectsUnknownOrUnversionedTypes() {
    final EntityRegistry registry =
        TestOperationContexts.systemContextNoSearchAuthorization().getEntityRegistry();

    for (String given : List.of("dataset", "DATASET", "Dataset")) {
      assertEquals(VersionSnapshotApiSupport.snapshottableEntityName(registry, given), "dataset");
    }
    assertEquals(
        VersionSnapshotApiSupport.snapshottableEntityName(registry, EntityType.DATA_PRODUCT.name()),
        "dataProduct");
    final IllegalArgumentException unknown =
        expectThrows(
            IllegalArgumentException.class,
            () -> VersionSnapshotApiSupport.snapshottableEntityName(registry, "notAnEntityType"));
    assertTrue(unknown.getMessage().contains("notAnEntityType"));
    assertTrue(unknown.getMessage().contains("dataset"));
    assertThrows(
        IllegalArgumentException.class,
        () -> VersionSnapshotApiSupport.snapshottableEntityName(registry, "corpuser"));
  }
}
