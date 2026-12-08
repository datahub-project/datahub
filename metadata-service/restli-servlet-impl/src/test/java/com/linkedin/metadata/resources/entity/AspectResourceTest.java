package com.linkedin.metadata.resources.entity;

import org.testng.annotations.BeforeMethod;
import com.linkedin.metadata.utils.TolerantHandling;
import static com.linkedin.metadata.Constants.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.fail;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.aspect.GetTimeseriesAspectValuesResponse;
import com.linkedin.aspect.IngestProposalBatchResponse;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.FabricType;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.EntityServiceImpl;
import com.linkedin.metadata.entity.IngestAspectsResult;
import com.linkedin.metadata.entity.UpdateAspectResult;
import com.linkedin.data.template.GetMode;
import com.linkedin.metadata.entity.ebean.batch.AttributedActorHeaders;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.parseq.Engine;
import com.linkedin.parseq.EngineBuilder;
import com.linkedin.parseq.Task;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import com.linkedin.mxe.SystemMetadata;
import com.linkedin.metadata.authorization.PoliciesConfig;
import com.linkedin.restli.common.HttpStatus;
import com.linkedin.restli.server.RestLiServiceException;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import mock.MockEntityRegistry;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeTest;
import org.testng.annotations.Test;

public class AspectResourceTest {
  private AspectResource aspectResource;
  private EntityService<?> entityService;
  private AspectDao aspectDao;
  private EventProducer producer;
  private EntityRegistry entityRegistry;
  private UpdateIndicesService updateIndicesService;
  private PreProcessHooks preProcessHooks;
  private Authorizer authorizer;
  private OperationContext opContext;

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @BeforeTest
  public void setup() {
    aspectResource = new AspectResource();
    aspectDao = mock(AspectDao.class);
    producer = mock(EventProducer.class);
    updateIndicesService = mock(UpdateIndicesService.class);
    preProcessHooks = mock(PreProcessHooks.class);
    entityService =
        new EntityServiceImpl(
            aspectDao,
            producer,
            preProcessHooks,
            new EntityServiceConfiguration()
                .setAlwaysEmitChangeLog(false)
                .setEnableBrowseV2(true),
            mock(MetricUtils.class));
    entityService.setUpdateIndicesService(updateIndicesService);
    authorizer = mock(Authorizer.class);
    when(authorizer.authorize(any(AuthorizationRequest.class))).thenAnswer(invocation -> {
      AuthorizationRequest request = invocation.getArgument(0);
      return new AuthorizationResult(request, AuthorizationResult.Type.ALLOW, "allowed");
    });
    aspectResource.setAuthorizer(authorizer);
    aspectResource.setEntityService(entityService);
    opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    aspectResource.setSystemOperationContext(opContext);
    aspectResource.setEntitySearchService(mock(EntitySearchService.class));
    entityRegistry = opContext.getEntityRegistry();
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void testAsyncDefaultAspects() throws URISyntaxException {
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityType(DATASET_ENTITY_NAME);
    Urn urn = new DatasetUrn(new DataPlatformUrn("platform"), "name", FabricType.PROD);
    mcp.setEntityUrn(urn);
    DatasetProperties properties = new DatasetProperties().setName("name");
    mcp.setAspect(GenericRecordUtils.serializeAspect(properties));
    mcp.setAspectName(DATASET_PROPERTIES_ASPECT_NAME);
    mcp.setChangeType(ChangeType.UPSERT);
    mcp.setSystemMetadata(new SystemMetadata());

    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    Actor actor = new Actor(ActorType.USER, "user");
    when(mockAuthentication.getActor()).thenReturn(actor);
    aspectResource.ingestProposal(mcp, "true");
    verify(producer, times(1))
        .produceMetadataChangeProposal(
            any(OperationContext.class),
            eq(urn),
            argThat((MCPItem arg) -> arg.getMetadataChangeProposal().equals(mcp)));
    verifyNoMoreInteractions(producer);
    verifyNoMoreInteractions(aspectDao);

    reset(producer, aspectDao);

    ChangeItemImpl req = ChangeItemImpl.builder()
            .urn(urn)
            .aspectName(mcp.getAspectName())
            .recordTemplate(mcp.getAspect())
            .auditStamp(opContext.getAuditStamp())
            .metadataChangeProposal(mcp)
            .build(opContext.getAspectRetriever());
    IngestAspectsResult txResult = IngestAspectsResult.builder()
            .updateAspectResults(List.of(
                    UpdateAspectResult.builder()
                            .urn(urn)
                            .newValue(new DatasetProperties().setName("name1"))
                            .auditStamp(opContext.getAuditStamp())
                            .request(req)
                            .build(),
                    UpdateAspectResult.builder()
                            .urn(urn)
                            .newValue(new DatasetProperties().setName("name2"))
                            .auditStamp(opContext.getAuditStamp())
                            .request(req)
                            .build(),
                    UpdateAspectResult.builder()
                            .urn(urn)
                            .newValue(new DatasetProperties().setName("name3"))
                            .auditStamp(opContext.getAuditStamp())
                            .request(req)
                            .build(),
                    UpdateAspectResult.builder()
                            .urn(urn)
                            .newValue(new DatasetProperties().setName("name4"))
                            .auditStamp(opContext.getAuditStamp())
                            .request(req)
                            .build(),
                    UpdateAspectResult.builder()
                            .urn(urn)
                            .newValue(new DatasetProperties().setName("name5"))
                            .auditStamp(opContext.getAuditStamp())
                            .request(req)
                            .build()))
            .build();
    // Disambiguate against the 3-arg overload (OperationContext, Function, int) — production
    // invokes the 4-arg form (OperationContext, Function, AspectsBatch, int).
    when(aspectDao.runInTransactionWithRetry(
            any(OperationContext.class), any(), any(AspectsBatch.class), anyInt()))
        .thenReturn(Optional.of(txResult));
    aspectResource.ingestProposal(mcp, "false");
    verify(producer, times(5))
        .produceMetadataChangeLog(any(OperationContext.class), eq(urn), any(AspectSpec.class), any(MetadataChangeLog.class));
    verifyNoMoreInteractions(producer);
  }

  private AuditStamp queueAndCaptureStamp(Actor caller) throws URISyntaxException {
    reset(producer, aspectDao);
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityType(DATASET_ENTITY_NAME);
    Urn urn = new DatasetUrn(new DataPlatformUrn("platform"), "attributed", FabricType.PROD);
    mcp.setEntityUrn(urn);
    mcp.setAspect(GenericRecordUtils.serializeAspect(new DatasetProperties().setName("name")));
    mcp.setAspectName(DATASET_PROPERTIES_ASPECT_NAME);
    mcp.setChangeType(ChangeType.UPSERT);
    AttributedActorHeaders.stamp(mcp, "urn:li:corpuser:alice");

    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    when(mockAuthentication.getActor()).thenReturn(caller);
    aspectResource.ingestProposal(mcp, "true");

    ArgumentCaptor<MCPItem> item = ArgumentCaptor.forClass(MCPItem.class);
    verify(producer).produceMetadataChangeProposal(any(OperationContext.class), eq(urn), item.capture());
    return item.getValue().getAuditStamp();
  }

  @Test
  public void testSystemCallerHonorsAttributedActor() throws URISyntaxException {
    Actor system = opContext.getSessionAuthentication().getActor();

    AuditStamp stamp = queueAndCaptureStamp(system);

    assertEquals(stamp.getActor().toString(), "urn:li:corpuser:alice");
    assertEquals(stamp.getImpersonator().toString(), system.toUrnStr());
  }

  @Test
  public void testUserCallerIgnoresAttributedActor() throws URISyntaxException {
    AuditStamp stamp = queueAndCaptureStamp(new Actor(ActorType.USER, "bob"));

    assertEquals(stamp.getActor().toString(), "urn:li:corpuser:bob");
    assertNull(stamp.getImpersonator(GetMode.NULL));
  }

  @Test
  public void testGetCredentialsAspectDeniedWithoutManageUserCredentials() throws URISyntaxException {
    reset(producer, aspectDao);
    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    when(mockAuthentication.getActor()).thenReturn(new Actor(ActorType.USER, "user"));
    // Grant everything except the credential-management privilege.
    when(authorizer.authorize(any(AuthorizationRequest.class))).thenAnswer(invocation -> {
      AuthorizationRequest request = invocation.getArgument(0);
      AuthorizationResult.Type type =
          PoliciesConfig.MANAGE_USER_CREDENTIALS_PRIVILEGE.getType().equals(request.getPrivilege())
              ? AuthorizationResult.Type.DENY
              : AuthorizationResult.Type.ALLOW;
      return new AuthorizationResult(request, type, "");
    });
    try {
      aspectResource.get("urn:li:corpuser:victim", CORP_USER_CREDENTIALS_ASPECT_NAME, 0L);
      fail("Expected a 403 for corpUserCredentials without Manage User Credentials");
    } catch (RestLiServiceException e) {
      assertEquals(e.getStatus(), HttpStatus.S_403_FORBIDDEN);
      verifyNoInteractions(aspectDao);
    } finally {
      when(authorizer.authorize(any(AuthorizationRequest.class))).thenAnswer(invocation -> {
        AuthorizationRequest request = invocation.getArgument(0);
        return new AuthorizationResult(request, AuthorizationResult.Type.ALLOW, "allowed");
      });
    }
  }

  /**
   * Regression for #19016: {@code limit} is optional, but an omitted limit was unboxed into the
   * response's {@code setLimit(long)} and the request failed with a 500 before the timeseries
   * service was called. Omitting it must defer to the server default instead.
   */
  @Test
  public void testGetTimeseriesAspectValuesWithoutLimit() throws URISyntaxException {
    TimeseriesAspectService timeseriesAspectService = mock(TimeseriesAspectService.class);
    aspectResource.setTimeseriesAspectService(timeseriesAspectService);
    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    when(mockAuthentication.getActor()).thenReturn(new Actor(ActorType.USER, "user"));
    Urn urn = new DatasetUrn(new DataPlatformUrn("platform"), "name", FabricType.PROD);

    GetTimeseriesAspectValuesResponse response =
        awaitTask(
            aspectResource.getTimeseriesAspectValues(
                urn.toString(),
                DATASET_ENTITY_NAME,
                DATASET_USAGE_STATISTICS_ASPECT_NAME,
                0L,
                1000L,
                null,
                false,
                null,
                null));

    assertFalse(response.hasLimit());
    verify(timeseriesAspectService)
        .getAspectValues(
            any(OperationContext.class),
            eq(urn),
            eq(DATASET_ENTITY_NAME),
            eq(DATASET_USAGE_STATISTICS_ASPECT_NAME),
            eq(0L),
            eq(1000L),
            isNull(),
            isNull(),
            isNull());
  }

  /** An explicit limit must still be echoed in the response and passed to the service. */
  @Test
  public void testGetTimeseriesAspectValuesWithLimit() throws URISyntaxException {
    TimeseriesAspectService timeseriesAspectService = mock(TimeseriesAspectService.class);
    aspectResource.setTimeseriesAspectService(timeseriesAspectService);
    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    when(mockAuthentication.getActor()).thenReturn(new Actor(ActorType.USER, "user"));
    Urn urn = new DatasetUrn(new DataPlatformUrn("platform"), "name", FabricType.PROD);

    GetTimeseriesAspectValuesResponse response =
        awaitTask(
            aspectResource.getTimeseriesAspectValues(
                urn.toString(),
                DATASET_ENTITY_NAME,
                DATASET_USAGE_STATISTICS_ASPECT_NAME,
                0L,
                1000L,
                5,
                false,
                null,
                null));

    assertEquals(response.getLimit().longValue(), 5L);
    verify(timeseriesAspectService)
        .getAspectValues(
            any(OperationContext.class),
            eq(urn),
            eq(DATASET_ENTITY_NAME),
            eq(DATASET_USAGE_STATISTICS_ASPECT_NAME),
            eq(0L),
            eq(1000L),
            eq(5),
            isNull(),
            isNull());
  }

  private MetadataChangeProposal datasetPropertiesProposal(Urn urn) {
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityType(DATASET_ENTITY_NAME);
    mcp.setEntityUrn(urn);
    mcp.setAspect(GenericRecordUtils.serializeAspect(new DatasetProperties().setName("name")));
    mcp.setAspectName(DATASET_PROPERTIES_ASPECT_NAME);
    mcp.setChangeType(ChangeType.UPSERT);
    mcp.setSystemMetadata(new SystemMetadata());
    return mcp;
  }

  @Test
  public void testIngestProposalBatchReturningWrittenReportsTheCommittedAspect()
      throws URISyntaxException {
    reset(producer, aspectDao);
    Urn urn = new DatasetUrn(new DataPlatformUrn("platform"), "returned", FabricType.PROD);
    MetadataChangeProposal mcp = datasetPropertiesProposal(urn);
    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    when(mockAuthentication.getActor()).thenReturn(new Actor(ActorType.USER, "user"));

    ChangeItemImpl req =
        ChangeItemImpl.builder()
            .urn(urn)
            .aspectName(mcp.getAspectName())
            .recordTemplate(mcp.getAspect())
            .auditStamp(opContext.getAuditStamp())
            .metadataChangeProposal(mcp)
            .build(opContext.getAspectRetriever());
    // The stored value differs from the proposed one, as it does when a mutator changes it.
    when(aspectDao.runInTransactionWithRetry(
            any(OperationContext.class), any(), any(AspectsBatch.class), anyInt()))
        .thenReturn(
            Optional.of(
                IngestAspectsResult.builder()
                    .updateAspectResults(
                        List.of(
                            UpdateAspectResult.builder()
                                .urn(urn)
                                .newValue(new DatasetProperties().setName("stored"))
                                .auditStamp(opContext.getAuditStamp())
                                .request(req)
                                .build()))
                    .build()));

    IngestProposalBatchResponse response =
        awaitTask(
            aspectResource.ingestProposalBatchReturningWritten(
                new MetadataChangeProposal[] {mcp}));

    assertEquals(response.getWritten().size(), 1);
    com.linkedin.entity.EntityResponse written = response.getWritten().get(0);
    assertEquals(written.getUrn(), urn);
    DatasetProperties stored =
        new DatasetProperties(
            written.getAspects().get(DATASET_PROPERTIES_ASPECT_NAME).getValue().data());
    assertEquals(stored.getName(), "stored");
  }

  @Test
  public void testIngestProposalBatchReturningWrittenOmitsRejectedProposals()
      throws URISyntaxException {
    reset(producer, aspectDao);
    aspectResource.setSystemOperationContext(opContext);
    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    when(mockAuthentication.getActor()).thenReturn(new Actor(ActorType.USER, "user"));
    Urn urn = new DatasetUrn(new DataPlatformUrn("platform"), "mixed", FabricType.PROD);
    MetadataChangeProposal valid = datasetPropertiesProposal(urn);

    ChangeItemImpl req =
        ChangeItemImpl.builder()
            .urn(urn)
            .aspectName(valid.getAspectName())
            .recordTemplate(valid.getAspect())
            .auditStamp(opContext.getAuditStamp())
            .metadataChangeProposal(valid)
            .build(opContext.getAspectRetriever());
    when(aspectDao.runInTransactionWithRetry(
            any(OperationContext.class), any(), any(AspectsBatch.class), anyInt()))
        .thenReturn(
            Optional.of(
                IngestAspectsResult.builder()
                    .updateAspectResults(
                        List.of(
                            UpdateAspectResult.builder()
                                .urn(urn)
                                .newValue(new DatasetProperties().setName("name"))
                                .auditStamp(opContext.getAuditStamp())
                                .request(req)
                                .build()))
                    .build()));

    IngestProposalBatchResponse response =
        awaitTask(
            aspectResource.ingestProposalBatchReturningWritten(
                new MetadataChangeProposal[] {
                  valid, datasetPropertiesProposal(INVALID_ORIGIN_URN)
                }));

    assertEquals(response.getWritten().size(), 1);
    assertEquals(response.getWritten().get(0).getUrn(), urn);
  }

  /** Turns REST API authorization on for a test; it is off unless the deployment enables it. */
  private static class RestApiAuthorization extends AuthUtil {
    void configure(boolean enabled) {
      restApiAuthorizationEnabled = enabled;
      init();
    }
  }

  @Test
  public void testIngestProposalBatchReturningWrittenIsAuthorizedLikeIngest()
      throws URISyntaxException {
    reset(producer, aspectDao);
    RestApiAuthorization restApiAuthorization = new RestApiAuthorization();
    boolean previous = AuthUtil.isRestApiAuthorizationEnabled();
    restApiAuthorization.configure(true);
    Urn urn = new DatasetUrn(new DataPlatformUrn("platform"), "denied", FabricType.PROD);
    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    when(mockAuthentication.getActor()).thenReturn(new Actor(ActorType.USER, "user"));
    when(authorizer.authorize(any(AuthorizationRequest.class)))
        .thenAnswer(
            invocation ->
                new AuthorizationResult(
                    invocation.getArgument(0), AuthorizationResult.Type.DENY, ""));
    try {
      RestLiServiceException error =
          org.testng.Assert.expectThrows(
              RestLiServiceException.class,
              () ->
                  aspectResource.ingestProposalBatchReturningWritten(
                      new MetadataChangeProposal[] {datasetPropertiesProposal(urn)}));
      assertEquals(error.getStatus(), HttpStatus.S_403_FORBIDDEN);
      verifyNoInteractions(aspectDao);
    } finally {
      restApiAuthorization.configure(previous);
      when(authorizer.authorize(any(AuthorizationRequest.class)))
          .thenAnswer(
              invocation ->
                  new AuthorizationResult(
                      invocation.getArgument(0), AuthorizationResult.Type.ALLOW, "allowed"));
    }
  }

  private static <T> T awaitTask(Task<T> task) {
    ScheduledExecutorService timerScheduler = Executors.newSingleThreadScheduledExecutor();
    Engine engine =
        new EngineBuilder()
            .setTaskExecutor(Runnable::run)
            .setTimerScheduler(timerScheduler)
            .build();
    try {
      engine.blockingRun(task);
      return task.get();
    } finally {
      engine.shutdown();
      timerScheduler.shutdownNow();
    }
  }

  @Test(expectedExceptions = RestLiServiceException.class, expectedExceptionsMessageRegExp = "Unknown aspect notAnAspect for entity dataset")
  public void testNoValidateAsync() throws URISyntaxException {
    OperationContext noValidateOpContext = TestOperationContexts.systemContextNoValidate();
    aspectResource.setSystemOperationContext(noValidateOpContext);
    reset(producer, aspectDao);
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityType(DATASET_ENTITY_NAME);
    Urn urn = new DatasetUrn(new DataPlatformUrn("platform"), "name", FabricType.PROD);
    mcp.setEntityUrn(urn);
    GenericAspect properties = GenericRecordUtils.serializeAspect(new DatasetProperties().setName("name"));
    mcp.setAspect(GenericRecordUtils.serializeAspect(properties));
    mcp.setAspectName("notAnAspect");
    mcp.setChangeType(ChangeType.UPSERT);
    mcp.setSystemMetadata(new SystemMetadata());

    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    Actor actor = new Actor(ActorType.USER, "user");
    when(mockAuthentication.getActor()).thenReturn(actor);
    aspectResource.ingestProposal(mcp, "true");
  }

  /** A validator that denies the write (e.g. a privilege constraint) is a 403, not a 422. */
  @Test
  public void testIngestRejectedByAuthorizationValidatorIsForbidden() throws URISyntaxException {
    Urn urn = new DatasetUrn(new DataPlatformUrn("platform"), "name", FabricType.PROD);
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityType(DATASET_ENTITY_NAME);
    mcp.setEntityUrn(urn);
    mcp.setAspectName(STATUS_ASPECT_NAME);
    mcp.setChangeType(ChangeType.UPSERT);
    mcp.setAspect(GenericRecordUtils.serializeAspect(new com.linkedin.common.Status()));
    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    when(mockAuthentication.getActor()).thenReturn(new Actor(ActorType.USER, "user"));

    BatchItem deniedItem = mock(BatchItem.class);
    when(deniedItem.getUrn()).thenReturn(urn);
    when(deniedItem.getAspectName()).thenReturn(STATUS_ASPECT_NAME);
    when(deniedItem.getChangeType()).thenReturn(ChangeType.UPSERT);
    ValidationExceptionCollection denied = ValidationExceptionCollection.newCollection();
    denied.addException(AspectValidationException.forAuth(deniedItem, "not allowed"));
    EntityService<?> rejectingService = mock(EntityService.class);
    when(rejectingService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), anyBoolean()))
        .thenThrow(new ValidationException(denied));

    aspectResource.setEntityService(rejectingService);
    try {
      RestLiServiceException error =
          org.testng.Assert.expectThrows(
              RestLiServiceException.class, () -> aspectResource.ingestProposal(mcp, "false"));
      assertEquals(error.getStatus(), HttpStatus.S_403_FORBIDDEN);
    } finally {
      aspectResource.setEntityService(entityService);
    }
  }

  @Test
  public void testKeyOnlyProposalOfUnknownEntityTypeIsBadRequest() throws URISyntaxException {
    // A key-only proposal (no urn) for an entity type this registry doesn't know, e.g. sent by a
    // client built for a newer version: a 400, not a 500.
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityType("entityFromNewerBuild");
    mcp.setAspectName("status");
    mcp.setChangeType(ChangeType.UPSERT);
    mcp.setAspect(GenericRecordUtils.serializeAspect(new com.linkedin.common.Status()));
    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    when(mockAuthentication.getActor()).thenReturn(new Actor(ActorType.USER, "user"));

    RestLiServiceException error =
        org.testng.Assert.expectThrows(
            RestLiServiceException.class, () -> aspectResource.ingestProposal(mcp, "false"));

    org.testng.Assert.assertEquals(error.getStatus(), HttpStatus.S_400_BAD_REQUEST);
  }

  @Test
  public void testStrictHandlingHasNoUnknownEntityTypePreCheck() throws URISyntaxException {
    // Without tolerance the proposal goes straight to the authorization checks, as before
    // tolerance existed: it fails there, never with the tolerant 400 for an unknown entity type.
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityType("entityFromNewerBuild");
    mcp.setAspectName("status");
    mcp.setChangeType(ChangeType.UPSERT);
    mcp.setAspect(GenericRecordUtils.serializeAspect(new com.linkedin.common.Status()));
    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    when(mockAuthentication.getActor()).thenReturn(new Actor(ActorType.USER, "user"));

    // The registry lookup in the authorization checks throws, which Rest.li returns as a 500.
    org.testng.Assert.expectThrows(
        IllegalArgumentException.class, () -> aspectResource.ingestProposal(mcp, "false"));
  }

  @Test
  public void testUnsupportedChangeTypeIsBadRequest() throws URISyntaxException {
    // DELETE is not an ingestable change type. With alternate validation the sync write rejected
    // it with a 500; without it, building the item failed and the proposal was dropped.
    MetadataChangeProposal mcp =
        datasetPropertiesProposal("urn:li:dataset:(urn:li:dataPlatform:hive,my_db.my_table,PROD)");
    mcp.setChangeType(ChangeType.DELETE);
    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    when(mockAuthentication.getActor()).thenReturn(new Actor(ActorType.USER, "user"));

    for (OperationContext context :
        List.of(opContext, TestOperationContexts.systemContextNoValidate())) {
      aspectResource.setSystemOperationContext(context);
      try {
        RestLiServiceException error =
            org.testng.Assert.expectThrows(
                RestLiServiceException.class, () -> aspectResource.ingestProposal(mcp, "false"));
        assertEquals(error.getStatus(), HttpStatus.S_400_BAD_REQUEST, error.getMessage());
      } finally {
        aspectResource.setSystemOperationContext(opContext);
      }
    }
  }

  private static MetadataChangeProposal datasetPropertiesProposal(String urn) {
    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityType(DATASET_ENTITY_NAME);
    mcp.setEntityUrn(com.linkedin.common.urn.UrnUtils.getUrn(urn));
    mcp.setAspect(GenericRecordUtils.serializeAspect(new DatasetProperties().setName("name")));
    mcp.setAspectName(DATASET_PROPERTIES_ASPECT_NAME);
    mcp.setChangeType(ChangeType.UPSERT);
    return mcp;
  }

  private static final String INVALID_ORIGIN_URN =
      "urn:li:dataset:(urn:li:dataPlatform:hive,my_db.my_table,not_a_fabric_type)";

  @Test
  public void testInvalidProposalIsBadRequestNotSilentSuccess() throws URISyntaxException {
    // An origin that is not a FabricType symbol fails item building; the proposal must not be
    // dropped while the call reports success.
    reset(producer, aspectDao);
    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    when(mockAuthentication.getActor()).thenReturn(new Actor(ActorType.USER, "user"));
    aspectResource.setSystemOperationContext(opContext);
    MetadataChangeProposal invalidOrigin = datasetPropertiesProposal(INVALID_ORIGIN_URN);
    // An assertion urn has one key field; a two-part urn doesn't match it.
    MetadataChangeProposal keyPartsMismatch = new MetadataChangeProposal();
    keyPartsMismatch.setEntityType("assertion");
    keyPartsMismatch.setEntityUrn(
        com.linkedin.common.urn.UrnUtils.getUrn("urn:li:assertion:(my_assertion,not_a_fabric_type)"));
    keyPartsMismatch.setAspectName(STATUS_ASPECT_NAME);
    keyPartsMismatch.setChangeType(ChangeType.UPSERT);
    keyPartsMismatch.setAspect(GenericRecordUtils.serializeAspect(new com.linkedin.common.Status()));
    // A patch is built through a different item type; it must be rejected the same way.
    MetadataChangeProposal keyPartsMismatchPatch = new MetadataChangeProposal();
    keyPartsMismatchPatch.setEntityType("assertion");
    keyPartsMismatchPatch.setEntityUrn(keyPartsMismatch.getEntityUrn());
    keyPartsMismatchPatch.setAspectName(STATUS_ASPECT_NAME);
    keyPartsMismatchPatch.setChangeType(ChangeType.PATCH);
    keyPartsMismatchPatch.setAspect(
        new GenericAspect()
            .setContentType("application/json")
            .setValue(
                com.linkedin.data.ByteString.copyAvroString(
                    "[{\"op\":\"add\",\"path\":\"/removed\",\"value\":true}]", false)));

    for (MetadataChangeProposal invalid :
        List.of(invalidOrigin, keyPartsMismatch, keyPartsMismatchPatch)) {
      for (String async : List.of("true", "false")) {
        RestLiServiceException single =
            org.testng.Assert.expectThrows(
                RestLiServiceException.class, () -> aspectResource.ingestProposal(invalid, async));
        RestLiServiceException batch =
            org.testng.Assert.expectThrows(
                RestLiServiceException.class,
                () ->
                    aspectResource.ingestProposalBatch(
                        new MetadataChangeProposal[] {invalid, invalid}, async));

        for (RestLiServiceException error : List.of(single, batch)) {
          assertEquals(error.getStatus(), HttpStatus.S_400_BAD_REQUEST, error.getMessage());
          org.testng.Assert.assertTrue(error.getMessage().contains("not_a_fabric_type"), error.getMessage());
        }
      }
    }
    verifyNoInteractions(producer);
  }

  @Test
  public void testMixedBatchWritesValidProposalsAndNamesTheRejectedOnes() throws URISyntaxException {
    reset(producer, aspectDao);
    Authentication mockAuthentication = mock(Authentication.class);
    AuthenticationContext.setAuthentication(mockAuthentication);
    when(mockAuthentication.getActor()).thenReturn(new Actor(ActorType.USER, "user"));
    aspectResource.setSystemOperationContext(opContext);
    MetadataChangeProposal valid =
        datasetPropertiesProposal("urn:li:dataset:(urn:li:dataPlatform:hive,my_db.my_table,PROD)");

    Task<String> task =
        aspectResource.ingestProposalBatch(
            new MetadataChangeProposal[] {valid, datasetPropertiesProposal(INVALID_ORIGIN_URN)},
            "true");

    verify(producer, times(1))
        .produceMetadataChangeProposal(
            any(OperationContext.class),
            eq(valid.getEntityUrn()),
            argThat((MCPItem arg) -> arg.getMetadataChangeProposal().equals(valid)));
    String response = awaitTask(task);
    org.testng.Assert.assertTrue(response.contains(INVALID_ORIGIN_URN), response);
  }

}
