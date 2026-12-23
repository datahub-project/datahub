package com.linkedin.metadata.resources.entity;

import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.common.FabricType;
import com.linkedin.data.template.StringArray;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.entity.FilterExistingUrnsRequest;
import com.linkedin.metadata.authorization.EntityAuthorizationUtils;
import com.linkedin.metadata.entity.DeleteEntityService;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.GraphReferenceOverLimit;
import com.linkedin.metadata.entity.HardDeleteService;
import com.linkedin.metadata.entity.RollbackRunResult;
import com.linkedin.metadata.run.DeleteEntityResponse;
import com.linkedin.metadata.service.async.delete.ReliableHardDelete;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.parseq.Engine;
import com.linkedin.parseq.EngineBuilder;
import com.linkedin.parseq.Task;
import com.linkedin.timeseries.DeleteAspectValuesResult;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.net.URISyntaxException;
import com.linkedin.data.DataMap;
import com.linkedin.entity.Entity;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.query.SearchFlags;
import com.linkedin.restli.internal.server.methods.AnyRecord;
import com.datahub.authorization.AuthUtil;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.DatasetAspectArray;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.metadata.snapshot.DatasetSnapshot;
import com.linkedin.metadata.snapshot.Snapshot;
import com.linkedin.restli.server.RestLiServiceException;
import java.util.Map;
import org.testng.annotations.DataProvider;
import java.lang.reflect.Field;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class EntityResourceTest {
  private EntityResource entityResource;
  private EntityService<?> entityService;
  private TimeseriesAspectService timeseriesAspectService;
  private Authorizer authorizer;
  private OperationContext systemOperationContext;
  private Engine parseqEngine;

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @BeforeMethod
  public void setup() {
    entityResource = new EntityResource();
    entityService = mock(EntityService.class);
    timeseriesAspectService = mock(TimeseriesAspectService.class);
    authorizer = mock(Authorizer.class);
    when(authorizer.authorize(any(AuthorizationRequest.class)))
        .thenAnswer(
            invocation -> {
              AuthorizationRequest request = invocation.getArgument(0);
              return new AuthorizationResult(request, AuthorizationResult.Type.ALLOW, "allowed");
            });
    when(timeseriesAspectService.deleteAspectValues(
            any(OperationContext.class), any(), any(), any()))
        .thenReturn(new DeleteAspectValuesResult().setNumDocsDeleted(0L));
    systemOperationContext = TestOperationContexts.systemContextNoSearchAuthorization();

    entityResource.setEntityService(entityService);
    entityResource.setTimeseriesAspectService(timeseriesAspectService);
    entityResource.setHardDeleteService(
        new HardDeleteService(
            entityService,
            mock(DeleteEntityService.class),
            timeseriesAspectService,
            new ReliableHardDelete(entityService, false),
            null,
            5000,
            GraphReferenceOverLimit.SKIP,
            List::of));
    entityResource.setAuthorizer(authorizer);
    entityResource.setSystemOperationContext(systemOperationContext);

    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    Actor actor = new Actor(ActorType.USER, "user");
    when(mockAuthentication.getActor()).thenReturn(actor);

    parseqEngine =
        new EngineBuilder()
            .setTaskExecutor(Runnable::run)
            .setTimerScheduler(Executors.newSingleThreadScheduledExecutor())
            .build();
  }

  @AfterMethod
  public void tearDown() {
    if (parseqEngine != null) {
      parseqEngine.shutdown();
    }
  }

  private <T> T awaitTask(Task<T> task) {
    parseqEngine.blockingRun(task);
    return task.get();
  }

  /**
   * Regression for INC-3052: when {@link RollbackRunResult#getRowsDeletedFromEntityDeletion()}
   * returns null (e.g. {@code RollbackResult.additionalRowsAffected} was never set), the previous
   * code unboxed null into the generated primitive-long {@code DeleteEntityResponse.setRows(long)}
   * and threw NullPointerException. Customer-driven mass CLI deletes hit this path repeatedly,
   * triggering High5xxRate. The fix defaults null to 0L.
   */
  @Test
  public void testDeleteEntityHandlesNullRowsDeletedFromEntityDeletion()
      throws URISyntaxException {
    RollbackRunResult resultWithNullRows =
        new RollbackRunResult(Collections.emptyList(), null, Collections.emptyList());
    when(entityService.deleteUrn(any(OperationContext.class), any(Urn.class)))
        .thenReturn(resultWithNullRows);

    Urn urn = new DatasetUrn(new DataPlatformUrn("platform"), "name", FabricType.PROD);

    Task<DeleteEntityResponse> task = entityResource.deleteEntity(urn.toString(), null, null, null);

    assertNotNull(task);
  }

  @Test
  public void testSearchAcrossOnlyUnknownEntityTypesDoesNotSearchEveryType() throws Exception {
    // Every requested type is unknown to the registry (e.g. after a rollback): the search must not
    // fall back to searching every entity type.
    SearchService searchService = mock(SearchService.class);
    when(searchService.getEntitiesToSearch(any(), any(), any())).thenReturn(List.of());
    setSearchService(entityResource, searchService);

    Task<SearchResult> task =
        entityResource.searchAcrossEntities(
            new String[] {"entityFromNewerBuild"}, "*", null, null, null, 0, 10, null);

    assertNotNull(task);
    verify(searchService).emptySearchResult(0, 10);
    verify(searchService, never())
        .searchAcrossEntities(
            any(OperationContext.class), any(), any(), any(), any(), anyInt(), any(), any());
  }

  @Test
  public void testScrollAcrossOnlyUnknownEntityTypesDoesNotScrollEveryType() throws Exception {
    SearchService searchService = mock(SearchService.class);
    when(searchService.getEntitiesToSearch(any(), any(), any())).thenReturn(List.of());
    setSearchService(entityResource, searchService);

    Task<ScrollResult> task =
        entityResource.scrollAcrossEntities(
            new String[] {"entityFromNewerBuild"}, "*", null, null, null, null, "5m", 10, null);

    assertNotNull(task);
    verify(searchService).emptyScrollResult(10);
    verify(searchService, never())
        .scrollAcrossEntities(
            any(OperationContext.class), any(), any(), any(), any(), any(), any(), any());
  }
  /**
   * Entities such as {@code structuredProperty} have no registered timeseries aspects. The delete
   * flow must not call {@link TimeseriesAspectService#deleteAspectValues} (or require timeseries
   * authorization) in that case, so entity delete succeeds when the user can delete the entity.
   */
  @Test
  public void testDeleteEntitySkipsTimeseriesWhenEntityHasNoTimeseriesAspects()
      throws URISyntaxException {
    RollbackRunResult rollback =
        new RollbackRunResult(Collections.emptyList(), 1, Collections.emptyList());
    when(entityService.deleteUrn(any(OperationContext.class), any(Urn.class)))
        .thenReturn(rollback);

    Urn urn = Urn.createFromString("urn:li:structuredProperty:business_definition");

    Task<DeleteEntityResponse> task = entityResource.deleteEntity(urn.toString(), null, null, null);

    assertNotNull(task);
    verify(timeseriesAspectService, never())
        .deleteAspectValues(any(OperationContext.class), any(), any(), any());
  }

  @Test
  public void testFilterExistingUrnsEmptyRequest() throws Exception {
    FilterExistingUrnsRequest request = new FilterExistingUrnsRequest();
    request.setUrns(new StringArray());

    String[] result = awaitTask(entityResource.filterExistingUrns(request));

    assertEquals(result.length, 0);
    verify(entityService, never())
        .exists(any(OperationContext.class), any(java.util.Collection.class), anyBoolean());
  }

  @Test
  public void testFilterExistingUrnsReturnsExistingSubset() throws Exception {
    Urn existingUrn = Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:hdfs,test,PROD)");
    Urn missingUrn = Urn.createFromString("urn:li:structuredProperty:deleted");

    when(entityService.exists(any(OperationContext.class), eq(Set.of(existingUrn, missingUrn)), eq(true)))
        .thenReturn(Set.of(existingUrn));

    FilterExistingUrnsRequest request = new FilterExistingUrnsRequest();
    request.setUrns(new StringArray(List.of(existingUrn.toString(), missingUrn.toString())));

    String[] result = awaitTask(entityResource.filterExistingUrns(request));

    assertEquals(result.length, 1);
    assertEquals(result[0], existingUrn.toString());
    verify(entityService, times(1))
        .exists(any(OperationContext.class), eq(Set.of(existingUrn, missingUrn)), eq(true));
  }

  @Test
  public void testFilterExistingUrnsExcludeSoftDeleted() throws Exception {
    Urn existingUrn = Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:hdfs,test2,PROD)");

    when(entityService.exists(any(OperationContext.class), eq(Set.of(existingUrn)), eq(false)))
        .thenReturn(Set.of(existingUrn));

    FilterExistingUrnsRequest request = new FilterExistingUrnsRequest();
    request.setUrns(new StringArray(List.of(existingUrn.toString())));
    request.setIncludeSoftDelete(false);

    String[] result = awaitTask(entityResource.filterExistingUrns(request));

    assertEquals(result.length, 1);
    verify(entityService, times(1))
        .exists(any(OperationContext.class), eq(Set.of(existingUrn)), eq(false));
  }

  @Test
  public void testGetEntityUsesMetadataReadUsageOperation() throws Exception {
    Urn urn = new DatasetUrn(new DataPlatformUrn("platform"), "name", FabricType.PROD);
    Entity entity = new Entity(new DataMap());
    when(entityService.getEntity(any(OperationContext.class), eq(urn), any(), eq(true)))
        .thenReturn(entity);

    AnyRecord result = awaitTask(entityResource.get(urn.toString(), null));

    assertNotNull(result);
    verify(entityService, times(1)).getEntity(any(OperationContext.class), eq(urn), any(), eq(true));
  }

  /**
   * Regression coverage for the confirmed disclosure path where this deprecated, Snapshot-based
   * {@code get}/{@code batchGet} had no per-field mapper and no whole-aspect redaction call the
   * way v1/v2/v3 OpenAPI and Rest.li's {@code EntityV2Resource} gained, so a restricted aspect
   * (e.g. {@code viewProperties}) was fetched and returned unconditionally. The fix prunes the
   * restricted aspect name from the requested set before the fetch rather than redacting the
   * returned Snapshot afterward, so this asserts against what {@code entityService.getEntity} was
   * actually asked to fetch.
   */
  @Test
  public void testGetPrunesQuerySqlRestrictedAspectFromProjectedSet() throws Exception {
    Urn urn = Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)");
    Entity entity = new Entity(new DataMap());
    when(entityService.getEntity(any(OperationContext.class), eq(urn), any(), eq(true)))
        .thenReturn(entity);

    try (MockedStatic<EntityAuthorizationUtils> mockedUtils =
        Mockito.mockStatic(EntityAuthorizationUtils.class, Mockito.CALLS_REAL_METHODS)) {
      mockedUtils
          .when(
              () ->
                  EntityAuthorizationUtils.isQuerySqlAspectRestricted(
                      any(OperationContext.class), eq(urn), eq("viewProperties")))
          .thenReturn(true);

      awaitTask(
          entityResource.get(
              urn.toString(), new String[] {"viewProperties", "datasetProperties"}));

      ArgumentCaptor<Set<String>> projectedAspectsCaptor = ArgumentCaptor.forClass(Set.class);
      verify(entityService)
          .getEntity(any(OperationContext.class), eq(urn), projectedAspectsCaptor.capture(), eq(true));
      assertFalse(
          projectedAspectsCaptor.getValue().contains("viewProperties"),
          "viewProperties must be pruned before the fetch when restricted");
      assertTrue(
          projectedAspectsCaptor.getValue().contains("datasetProperties"),
          "unrelated requested aspects must still be fetched");
    }
  }

  /**
   * Regression for a residual disclosure a follow-up audit caught in the fix above: when the
   * caller requests ONLY a restricted aspect, pruning it leaves an EMPTY set. {@code
   * EntityServiceImpl#getLatestAspect} treats an empty aspect-name set as "fetch every registered
   * aspect" — so passing that empty set through would silently widen the fetch back to
   * everything, restoring the very aspect just restricted (and leaking every other aspect too).
   * The fix must fall back to a non-empty, harmless set (the entity's own key aspect) instead of
   * ever letting the projected set go empty when something was actually requested.
   */
  @Test
  public void testGetFallsBackToKeyAspectWhenAllRequestedAspectsAreRestricted() throws Exception {
    Urn urn = Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)");
    Entity entity = new Entity(new DataMap());
    when(entityService.getEntity(any(OperationContext.class), eq(urn), any(), eq(true)))
        .thenReturn(entity);

    try (MockedStatic<EntityAuthorizationUtils> mockedUtils =
        Mockito.mockStatic(EntityAuthorizationUtils.class, Mockito.CALLS_REAL_METHODS)) {
      mockedUtils
          .when(
              () ->
                  EntityAuthorizationUtils.isQuerySqlAspectRestricted(
                      any(OperationContext.class), eq(urn), eq("viewProperties")))
          .thenReturn(true);

      awaitTask(entityResource.get(urn.toString(), new String[] {"viewProperties"}));

      ArgumentCaptor<Set<String>> projectedAspectsCaptor = ArgumentCaptor.forClass(Set.class);
      verify(entityService)
          .getEntity(
              any(OperationContext.class), eq(urn), projectedAspectsCaptor.capture(), eq(true));
      assertFalse(
          projectedAspectsCaptor.getValue().isEmpty(),
          "an empty set here would be misread by the entity service as \"fetch everything\"");
      assertFalse(projectedAspectsCaptor.getValue().contains("viewProperties"));
    }
  }

  /**
   * Regression for a second residual disclosure the same follow-up audit caught: an explicitly
   * empty {@code aspects=List()} produces a non-null, empty {@code aspectNames} array, which skips
   * the {@code aspectNames == null} branch entirely and reaches {@code
   * pruneQuerySqlRestrictedAspects} with an already-empty {@code requested} set. The fallback
   * added for the previous fix only triggers when pruning causes emptiness ({@code
   * !requested.isEmpty()}), so a caller-supplied empty set sailed through untouched and was
   * misread by the entity service as "fetch everything." An explicit empty array must resolve to
   * the same projected set as an omitted one.
   */
  @Test
  public void testGetTreatsExplicitEmptyAspectsSameAsOmitted() throws Exception {
    Urn urn = Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)");
    Entity entity = new Entity(new DataMap());
    when(entityService.getEntity(any(OperationContext.class), eq(urn), any(), eq(true)))
        .thenReturn(entity);

    awaitTask(entityResource.get(urn.toString(), null));
    ArgumentCaptor<Set<String>> omittedCaptor = ArgumentCaptor.forClass(Set.class);
    verify(entityService)
        .getEntity(any(OperationContext.class), eq(urn), omittedCaptor.capture(), eq(true));

    Mockito.clearInvocations(entityService);
    when(entityService.getEntity(any(OperationContext.class), eq(urn), any(), eq(true)))
        .thenReturn(entity);
    awaitTask(entityResource.get(urn.toString(), new String[0]));
    ArgumentCaptor<Set<String>> explicitEmptyCaptor = ArgumentCaptor.forClass(Set.class);
    verify(entityService)
        .getEntity(any(OperationContext.class), eq(urn), explicitEmptyCaptor.capture(), eq(true));

    assertFalse(
        explicitEmptyCaptor.getValue().isEmpty(),
        "an explicitly empty aspects=List() must not reach entityService.getEntity as empty");
    assertEquals(
        explicitEmptyCaptor.getValue(),
        omittedCaptor.getValue(),
        "an explicit empty aspects array must resolve identically to an omitted one");
  }

  /** Same fix, batch path. */
  @Test
  public void testBatchGetTreatsExplicitEmptyAspectsSameAsOmitted() throws Exception {
    Urn urn = Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:hive,test,PROD)");
    when(entityService.getEntities(any(OperationContext.class), any(), any(), eq(true)))
        .thenAnswer(
            invocation -> {
              Set<Urn> urns = invocation.getArgument(1);
              java.util.Map<Urn, Entity> out = new java.util.HashMap<>();
              urns.forEach(u -> out.put(u, new Entity(new DataMap())));
              return out;
            });

    awaitTask(entityResource.batchGet(Set.of(urn.toString()), null));
    ArgumentCaptor<Set<String>> omittedCaptor = ArgumentCaptor.forClass(Set.class);
    verify(entityService)
        .getEntities(any(OperationContext.class), any(), omittedCaptor.capture(), eq(true));

    Mockito.clearInvocations(entityService);
    when(entityService.getEntities(any(OperationContext.class), any(), any(), eq(true)))
        .thenAnswer(
            invocation -> {
              Set<Urn> urns = invocation.getArgument(1);
              java.util.Map<Urn, Entity> out = new java.util.HashMap<>();
              urns.forEach(u -> out.put(u, new Entity(new DataMap())));
              return out;
            });
    awaitTask(entityResource.batchGet(Set.of(urn.toString()), new String[0]));
    ArgumentCaptor<Set<String>> explicitEmptyCaptor = ArgumentCaptor.forClass(Set.class);
    verify(entityService)
        .getEntities(any(OperationContext.class), any(), explicitEmptyCaptor.capture(), eq(true));

    assertFalse(
        explicitEmptyCaptor.getValue().isEmpty(),
        "an explicitly empty aspects=List() must not reach entityService.getEntities as empty");
    assertEquals(
        explicitEmptyCaptor.getValue(),
        omittedCaptor.getValue(),
        "an explicit empty aspects array must resolve identically to an omitted one");
  }

  /**
   * Same fix, batch path: urns landing on different projected-aspect sets (here, only one of the
   * two has {@code viewProperties} restricted) must not share a single {@code getEntities} call
   * with the unpruned set, which would either over-withhold for the unrestricted urn or leak for
   * the restricted one depending on which way the shared set went.
   */
  @Test
  public void testBatchGetGroupsUrnsByDistinctProjectedAspectSets() throws Exception {
    Urn restrictedUrn = Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:hive,restricted,PROD)");
    Urn allowedUrn = Urn.createFromString("urn:li:dataset:(urn:li:dataPlatform:hive,allowed,PROD)");
    when(entityService.getEntities(any(OperationContext.class), any(), any(), eq(true)))
        .thenAnswer(
            invocation -> {
              Set<Urn> urns = invocation.getArgument(1);
              java.util.Map<Urn, Entity> out = new java.util.HashMap<>();
              urns.forEach(u -> out.put(u, new Entity(new DataMap())));
              return out;
            });

    try (MockedStatic<EntityAuthorizationUtils> mockedUtils =
        Mockito.mockStatic(EntityAuthorizationUtils.class, Mockito.CALLS_REAL_METHODS)) {
      mockedUtils
          .when(
              () ->
                  EntityAuthorizationUtils.isQuerySqlAspectRestricted(
                      any(OperationContext.class), eq(restrictedUrn), eq("viewProperties")))
          .thenReturn(true);
      mockedUtils
          .when(
              () ->
                  EntityAuthorizationUtils.isQuerySqlAspectRestricted(
                      any(OperationContext.class), eq(allowedUrn), eq("viewProperties")))
          .thenReturn(false);

      java.util.Map<String, AnyRecord> result =
          awaitTask(
              entityResource.batchGet(
                  Set.of(restrictedUrn.toString(), allowedUrn.toString()),
                  new String[] {"viewProperties", "datasetProperties"}));

      assertEquals(result.size(), 2);
      ArgumentCaptor<Set<String>> aspectsCaptor = ArgumentCaptor.forClass(Set.class);
      verify(entityService, times(2))
          .getEntities(any(OperationContext.class), any(), aspectsCaptor.capture(), eq(true));
      List<Set<String>> capturedAspectSets = aspectsCaptor.getAllValues();
      assertTrue(
          capturedAspectSets.stream().anyMatch(s -> !s.contains("viewProperties")),
          "the restricted urn's group must fetch without viewProperties");
      assertTrue(
          capturedAspectSets.stream().anyMatch(s -> s.contains("viewProperties")),
          "the allowed urn's group must still fetch viewProperties");
    }
  }

  @Test
  public void testSearchUsesSearchQueryUsageOperation() throws Exception {
    EntitySearchService entitySearchService = mock(EntitySearchService.class);
    when(entitySearchService.search(
            any(OperationContext.class),
            eq(List.of("dataset")),
            anyString(),
            any(),
            any(),
            eq(0),
            eq(10)))
        .thenReturn(
            new SearchResult()
                .setNumEntities(0)
                .setEntities(new SearchEntityArray())
                .setFrom(0)
                .setPageSize(10)
                .setMetadata(new SearchResultMetadata()));

    setEntitySearchService(entityResource, entitySearchService);

    SearchResult result =
        awaitTask(
            entityResource.search(
                "dataset", "*", null, null, null, 0, 10, null, new SearchFlags()));

    assertNotNull(result);
    verify(entitySearchService, times(1))
        .search(
            any(OperationContext.class),
            eq(List.of("dataset")),
            anyString(),
            any(),
            any(),
            eq(0),
            eq(10));
  }

  @DataProvider(name = "legacyIngestAuthorizationCases")
  public Object[][] legacyIngestAuthorizationCases() {
    String create = "CREATE_ENTITY";
    String edit = PoliciesConfig.EDIT_ENTITY_PRIVILEGE.getType();
    return new Object[][] {
      // granted privilege, entity exists, batch endpoint, expect allowed
      {create, false, false, true},
      {create, true, false, false},
      {create, false, true, true},
      {create, true, true, false},
      {edit, false, false, true},
      {edit, true, false, true},
      {edit, true, true, true},
    };
  }

  /**
   * Legacy snapshot ingest must use the same existence-aware CREATE vs EDIT selection as
   * ingestProposal: a create-only grant may create new entities but not overwrite existing ones.
   */
  @Test(dataProvider = "legacyIngestAuthorizationCases")
  public void testLegacyIngestAuthorizationIsExistenceAware(
      String grantedPrivilege, boolean entityExists, boolean batch, boolean expectAllowed)
      throws Exception {
    Urn urn = new DatasetUrn(new DataPlatformUrn("platform"), "name", FabricType.PROD);
    AspectRetriever aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry())
        .thenReturn(systemOperationContext.getEntityRegistry());
    when(aspectRetriever.entityExists(any(OperationContext.class), eq(Set.of(urn))))
        .thenReturn(Map.of(urn, entityExists));
    entityResource.setSystemOperationContext(
        TestOperationContexts.systemContextNoSearchAuthorization(aspectRetriever));
    when(authorizer.authorize(any(AuthorizationRequest.class)))
        .thenAnswer(
            invocation -> {
              AuthorizationRequest request = invocation.getArgument(0);
              return new AuthorizationResult(
                  request,
                  grantedPrivilege.equals(request.getPrivilege())
                      ? AuthorizationResult.Type.ALLOW
                      : AuthorizationResult.Type.DENY,
                  "");
            });
    Entity entity =
        new Entity()
            .setValue(
                Snapshot.create(
                    new DatasetSnapshot()
                        .setUrn(DatasetUrn.createFromUrn(urn))
                        .setAspects(new DatasetAspectArray())));

    // AuthUtil reads this flag directly, so it must be set rather than stubbed.
    Field restApiAuthEnabled = AuthUtil.class.getDeclaredField("isRestApiAuthorizationEnabled");
    restApiAuthEnabled.setAccessible(true);
    Object previousRestApiAuthEnabled = restApiAuthEnabled.get(null);
    restApiAuthEnabled.set(null, true);
    boolean allowed;
    try {
      if (batch) {
        entityResource.batchIngest(new Entity[] {entity}, null);
      } else {
        entityResource.ingest(entity, null);
      }
      allowed = true;
    } catch (RestLiServiceException e) {
      assertEquals(e.getStatus().getCode(), 403);
      allowed = false;
    } finally {
      restApiAuthEnabled.set(null, previousRestApiAuthEnabled);
    }
    assertEquals(allowed, expectAllowed);
  }

  /** Read privileges of entity types a default non-admin can't read (secrets, invite tokens). */
  private static final Set<String> RESTRICTED_READ_PRIVILEGES =
      Set.of("MANAGE_SECRETS", "MANAGE_USER_CREDENTIALS");

  private static final Urn SECRET_URN = UrnUtils.getUrn("urn:li:dataHubSecret:restricted-search");

  /** Allows everything except the given privileges, as for a user who lacks them. */
  private void stubAuthorizationDenying(Set<String> deniedPrivileges) {
    when(authorizer.authorize(any(AuthorizationRequest.class)))
        .thenAnswer(
            invocation -> {
              AuthorizationRequest request = invocation.getArgument(0);
              return new AuthorizationResult(
                  request,
                  deniedPrivileges.contains(request.getPrivilege())
                      ? AuthorizationResult.Type.DENY
                      : AuthorizationResult.Type.ALLOW,
                  "");
            });
  }

  /**
   * A search service that, like the real one, lower-cases entity names, and returns a secret only
   * when asked to search secrets.
   */
  private SearchService restrictedTypesSearchService(List<String> entitiesToSearch) {
    SearchService searchService = mock(SearchService.class);
    when(searchService.getEntitiesToSearch(any(), any(), any())).thenReturn(entitiesToSearch);
    when(searchService.searchAcrossEntities(
            any(OperationContext.class), any(), any(), any(), any(), anyInt(), any()))
        .thenAnswer(
            invocation -> {
              List<String> searched = invocation.getArgument(1);
              return new SearchResult()
                  .setNumEntities(searched.contains("datahubsecret") ? 1 : 0)
                  .setEntities(
                      new SearchEntityArray(
                          searched.contains("datahubsecret")
                              ? List.of(new SearchEntity().setEntity(SECRET_URN))
                              : List.of()))
                  .setFrom(0)
                  .setPageSize(10)
                  .setMetadata(new SearchResultMetadata());
            });
    when(searchService.scrollAcrossEntities(
            any(OperationContext.class), any(), any(), any(), any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              List<String> searched = invocation.getArgument(1);
              return new ScrollResult()
                  .setNumEntities(searched.contains("datahubsecret") ? 1 : 0)
                  .setEntities(
                      new SearchEntityArray(
                          searched.contains("datahubsecret")
                              ? List.of(new SearchEntity().setEntity(SECRET_URN))
                              : List.of()))
                  .setPageSize(10)
                  .setMetadata(new SearchResultMetadata());
            });
    return searchService;
  }

  /** AuthUtil reads this flag directly, so it must be set rather than stubbed. */
  private <T> T withRestApiAuthorization(java.util.concurrent.Callable<T> call) throws Exception {
    Field restApiAuthEnabled = AuthUtil.class.getDeclaredField("isRestApiAuthorizationEnabled");
    restApiAuthEnabled.setAccessible(true);
    Object previous = restApiAuthEnabled.get(null);
    restApiAuthEnabled.set(null, true);
    try {
      return call.call();
    } finally {
      restApiAuthEnabled.set(null, previous);
    }
  }

  @SuppressWarnings("unchecked")
  private List<String> searchedEntityTypes(SearchService searchService, boolean scroll) {
    ArgumentCaptor<List<String>> entities = ArgumentCaptor.forClass(List.class);
    if (scroll) {
      verify(searchService)
          .scrollAcrossEntities(
              any(OperationContext.class),
              entities.capture(),
              any(),
              any(),
              any(),
              any(),
              any(),
              any());
    } else {
      verify(searchService)
          .searchAcrossEntities(
              any(OperationContext.class),
              entities.capture(),
              any(),
              any(),
              any(),
              anyInt(),
              any());
    }
    return entities.getValue();
  }

  @Test
  public void testSearchAcrossWithoutEntityTypesSkipsTypesTheCallerCannotRead() throws Exception {
    SearchService searchService =
        restrictedTypesSearchService(List.of("dataset", "datahubsecret", "invitetoken"));
    setSearchService(entityResource, searchService);
    stubAuthorizationDenying(RESTRICTED_READ_PRIVILEGES);

    SearchResult result =
        withRestApiAuthorization(
            () ->
                awaitTask(
                    entityResource.searchAcrossEntities(
                        null, "*", null, null, null, 0, 10, null)));

    assertTrue(result.getEntities().isEmpty());
    assertEquals(searchedEntityTypes(searchService, false), List.of("dataset"));
  }

  @Test
  public void testScrollAcrossWithoutEntityTypesSkipsTypesTheCallerCannotRead() throws Exception {
    SearchService searchService =
        restrictedTypesSearchService(List.of("dataset", "datahubsecret", "invitetoken"));
    setSearchService(entityResource, searchService);
    stubAuthorizationDenying(RESTRICTED_READ_PRIVILEGES);

    ScrollResult result =
        withRestApiAuthorization(
            () ->
                awaitTask(
                    entityResource.scrollAcrossEntities(
                        null, "*", null, null, null, null, "5m", 10, null)));

    assertTrue(result.getEntities().isEmpty());
    assertEquals(searchedEntityTypes(searchService, true), List.of("dataset"));
  }

  @Test
  public void testSearchAcrossWithoutEntityTypesSearchesEveryTypeForAdmin() throws Exception {
    SearchService searchService =
        restrictedTypesSearchService(List.of("dataset", "datahubsecret", "invitetoken"));
    setSearchService(entityResource, searchService);
    stubAuthorizationDenying(Set.of());

    withRestApiAuthorization(
        () ->
            awaitTask(
                entityResource.searchAcrossEntities(null, "*", null, null, null, 0, 10, null)));

    assertEquals(
        searchedEntityTypes(searchService, false),
        List.of("dataset", "datahubsecret", "invitetoken"));
  }

  @Test
  public void testSearchAcrossNamingRestrictedEntityTypeIsDenied() throws Exception {
    SearchService searchService = restrictedTypesSearchService(List.of("datahubsecret"));
    setSearchService(entityResource, searchService);
    stubAuthorizationDenying(RESTRICTED_READ_PRIVILEGES);

    RestLiServiceException denied =
        org.testng.Assert.expectThrows(
            RestLiServiceException.class,
            () ->
                withRestApiAuthorization(
                    () ->
                        entityResource.searchAcrossEntities(
                            new String[] {"dataHubSecret"}, "*", null, null, null, 0, 10, null)));

    assertEquals(denied.getStatus().getCode(), 403);
    verify(searchService, never())
        .searchAcrossEntities(any(OperationContext.class), any(), any(), any(), any(), anyInt(), any());
  }

  @Test
  public void testScrollAcrossNamingRestrictedEntityTypeIsDenied() throws Exception {
    SearchService searchService = restrictedTypesSearchService(List.of("datahubsecret"));
    setSearchService(entityResource, searchService);
    stubAuthorizationDenying(RESTRICTED_READ_PRIVILEGES);

    RestLiServiceException denied =
        org.testng.Assert.expectThrows(
            RestLiServiceException.class,
            () ->
                withRestApiAuthorization(
                    () ->
                        entityResource.scrollAcrossEntities(
                            new String[] {"dataHubSecret"},
                            "*",
                            null,
                            null,
                            null,
                            null,
                            "5m",
                            10,
                            null)));

    assertEquals(denied.getStatus().getCode(), 403);
    verify(searchService, never())
        .scrollAcrossEntities(
            any(OperationContext.class), any(), any(), any(), any(), any(), any(), any());
  }

  @Test
  public void testSearchAcrossWithoutReadableEntityTypesReturnsEmptyResult() throws Exception {
    SearchService searchService =
        restrictedTypesSearchService(List.of("datahubsecret", "invitetoken"));
    when(searchService.emptySearchResult(0, 10))
        .thenReturn(
            new SearchResult()
                .setNumEntities(0)
                .setEntities(new SearchEntityArray())
                .setFrom(0)
                .setPageSize(10)
                .setMetadata(new SearchResultMetadata()));
    setSearchService(entityResource, searchService);
    stubAuthorizationDenying(RESTRICTED_READ_PRIVILEGES);

    SearchResult result =
        withRestApiAuthorization(
            () ->
                awaitTask(
                    entityResource.searchAcrossEntities(
                        null, "*", null, null, null, 0, 10, null)));

    assertTrue(result.getEntities().isEmpty());
    verify(searchService, never())
        .searchAcrossEntities(any(OperationContext.class), any(), any(), any(), any(), anyInt(), any());
  }

  private static void setSearchService(EntityResource entityResource, SearchService searchService)
      throws Exception {
    Field field = EntityResource.class.getDeclaredField("searchService");
    field.setAccessible(true);
    field.set(entityResource, searchService);
  }

  private static void setEntitySearchService(
      EntityResource entityResource, EntitySearchService entitySearchService) throws Exception {
    Field field = EntityResource.class.getDeclaredField("entitySearchService");
    field.setAccessible(true);
    field.set(entityResource, entitySearchService);
  }
}
