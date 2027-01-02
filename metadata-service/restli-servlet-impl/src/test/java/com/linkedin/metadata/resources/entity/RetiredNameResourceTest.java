package com.linkedin.metadata.resources.entity;

import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.Constants.RESTLI_SUCCESS;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.utils.RetiredNamesForTests.CHART_URN;
import static com.linkedin.metadata.utils.RetiredNamesForTests.DATASET_URN;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ASPECT;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_TYPE;
import static com.linkedin.metadata.utils.RetiredNamesForTests.RETIRED_ENTITY_URN;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authentication.AuthenticationContext;
import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.context.OperationFingerprint;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.chart.ChartInfo;
import com.linkedin.common.ChangeAuditStamps;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.Status;
import com.linkedin.common.urn.DataJobUrn;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.ByteString;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataset.EditableDatasetProperties;
import com.linkedin.entity.Entity;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.DataJobAspectArray;
import com.linkedin.metadata.aspect.DatasetAspect;
import com.linkedin.metadata.aspect.DatasetAspectArray;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.validation.RetiredEntityReferenceValidator;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.EntityServiceImpl;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.models.registry.TombstoneOrigin;
import com.linkedin.metadata.models.registry.config.Retired;
import com.linkedin.metadata.models.registry.config.RetiredAspect;
import com.linkedin.metadata.models.registry.config.RetiredEntity;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.snapshot.DataJobSnapshot;
import com.linkedin.metadata.snapshot.DatasetSnapshot;
import com.linkedin.metadata.snapshot.Snapshot;
import com.linkedin.metadata.aspect.SchemaFieldAspectArray;
import com.linkedin.metadata.snapshot.SchemaFieldSnapshot;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.UnknownDataHandlingModes;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.parseq.Engine;
import com.linkedin.parseq.EngineBuilder;
import com.linkedin.parseq.Task;
import com.linkedin.restli.common.HttpStatus;
import com.linkedin.restli.server.RestLiServiceException;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import org.testng.Assert.ThrowingRunnable;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Rest.li proposal and snapshot ingest with a registry that retired entity types and aspects: a
 * write of one is rejected with a 422 and a delete of one is a no-op, whatever unknown-data
 * tolerance says.
 */
public class RetiredNameResourceTest {

  /**
   * A snapshot can only hold a snapshot type and aspects of its union, so snapshot ingest is tested
   * with an entity type and an aspect retired while their models remain.
   */
  private static final String RETIRED_SNAPSHOT_ENTITY_TYPE = "dataJob";

  private static final String RETIRED_SNAPSHOT_ASPECT = "editableDatasetProperties";

  private static final RetiredNames TOMBSTONE =
      RetiredNamesForTests.TOMBSTONE.merge(
          RetiredNames.of(
              new Retired(
                  List.of(new RetiredEntity(RETIRED_SNAPSHOT_ENTITY_TYPE, false)),
                  List.of(
                      new RetiredAspect("dataset", RETIRED_SNAPSHOT_ASPECT, null, null))),
              TombstoneOrigin.CORE));

  private static final String DATA_JOB_URN =
      "urn:li:dataJob:(urn:li:dataFlow:(airflow,retired_names_flow,PROD),retired_names_job)";

  private AspectRetriever aspectRetriever;
  private AspectResource aspectResource;
  private EntityResource entityResource;
  private AspectDao aspectDao;
  private EventProducer producer;
  private EntityService<?> mockEntityService;
  private TimeseriesAspectService timeseriesAspectService;
  private Engine engine;
  private ScheduledExecutorService timerScheduler;

  @BeforeMethod
  public void setup() throws ReflectiveOperationException {
    // The shared registry, built once: building one per test logs every schema at DEBUG here.
    EntityRegistry registry = spy(TestOperationContexts.defaultEntityRegistry());
    doReturn(TOMBSTONE).when(registry).getRetiredNames();
    aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry()).thenReturn(registry);
    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization(aspectRetriever);

    Authorizer authorizer = mock(Authorizer.class);
    when(authorizer.authorize(any(AuthorizationRequest.class)))
        .thenAnswer(
            invocation ->
                new AuthorizationResult(
                    invocation.getArgument(0), AuthorizationResult.Type.ALLOW, "allowed"));
    Authentication authentication = mock(Authentication.class);
    when(authentication.getActor()).thenReturn(new Actor(ActorType.USER, "user"));
    AuthenticationContext.setAuthentication(authentication);

    aspectDao = mock(AspectDao.class);
    producer = mock(EventProducer.class);
    EntityServiceImpl entityService =
        new EntityServiceImpl(
            aspectDao,
            producer,
            mock(PreProcessHooks.class),
            new EntityServiceConfiguration().setAlwaysEmitChangeLog(false).setEnableBrowseV2(true),
            mock(MetricUtils.class));
    entityService.setUpdateIndicesService(mock(UpdateIndicesService.class));
    aspectResource = new AspectResource();
    aspectResource.setAuthorizer(authorizer);
    aspectResource.setEntityService(entityService);
    aspectResource.setSystemOperationContext(opContext);
    aspectResource.setEntitySearchService(mock(EntitySearchService.class));

    mockEntityService = mock(EntityService.class);
    timeseriesAspectService = mock(TimeseriesAspectService.class);
    entityResource = new EntityResource();
    entityResource.setEntityService(mockEntityService);
    setField(entityResource, "entitySearchService", mock(EntitySearchService.class));
    entityResource.setTimeseriesAspectService(timeseriesAspectService);
    entityResource.setAuthorizer(authorizer);
    entityResource.setSystemOperationContext(opContext);

    timerScheduler = Executors.newSingleThreadScheduledExecutor();
    engine =
        new EngineBuilder()
            .setTaskExecutor(Runnable::run)
            .setTimerScheduler(timerScheduler)
            .build();
  }

  @AfterMethod
  public void tearDown() {
    UnknownDataHandlingsForTests.reset();
    engine.shutdown();
    timerScheduler.shutdownNow();
  }

  @DataProvider
  public Object[][] asyncAndModes() {
    List<Object[]> cases = new ArrayList<>();
    for (String async : List.of("true", "false")) {
      for (Object[] mode : UnknownDataHandlingModes.modes()) {
        cases.add(new Object[] {async, mode[0]});
      }
    }
    return cases.toArray(new Object[0][]);
  }

  @Test(dataProvider = "asyncAndModes")
  public void testProposalOfRetiredNameIsRejected(
      String async, UnknownDataHandlingModes.Mode mode) {
    mode.use();
    MetadataChangeProposal registered = upsert(CHART_URN, RETIRED_ASPECT, chartInfo());

    for (MetadataChangeProposal retired :
        List.of(
            upsert(RETIRED_ENTITY_URN, STATUS_ASPECT_NAME, new Status().setRemoved(false)),
            upsert(DATASET_URN, RETIRED_ASPECT, chartInfo()),
            patch(DATASET_URN, RETIRED_ASPECT, "[{\"op\":\"add\",\"path\":\"/title\",\"value\":\"t\"}]"),
            patch(
                RETIRED_ENTITY_URN,
                STATUS_ASPECT_NAME,
                "[{\"op\":\"add\",\"path\":\"/removed\",\"value\":true}]"))) {
      expectRejectedAsRetired(() -> aspectResource.ingestProposal(retired, async));
      expectRejectedAsRetired(
          () ->
              aspectResource.ingestProposalBatch(
                  new MetadataChangeProposal[] {registered, retired}, async));
    }
    verifyNoInteractions(producer, aspectDao);
  }

  @Test(dataProvider = "asyncAndModes")
  public void testProposalDeletingRetiredNameIsRejected(
      String async, UnknownDataHandlingModes.Mode mode)
      throws Exception {
    mode.use();
    MetadataChangeProposal deleteEntityType = delete(RETIRED_ENTITY_URN, STATUS_ASPECT_NAME);
    MetadataChangeProposal deleteAspect = delete(DATASET_URN, RETIRED_ASPECT);
    MetadataChangeProposal registered = delete(DATASET_URN, STATUS_ASPECT_NAME);

    expectDeleteRejectedAsRetired(() -> aspectResource.ingestProposal(deleteEntityType, async));
    expectDeleteRejectedAsRetired(() -> aspectResource.ingestProposal(deleteAspect, async));
    expectDeleteRejectedAsRetired(
        () ->
            aspectResource.ingestProposalBatch(
                new MetadataChangeProposal[] {registered, deleteAspect}, async));
    verifyNoInteractions(producer, aspectDao);
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testProposalOfStillRegisteredNameIsWritten(UnknownDataHandlingModes.Mode mode)
      throws Exception {
    mode.use();
    // The aspect retired from datasets is still registered on charts.
    MetadataChangeProposal registered = upsert(CHART_URN, RETIRED_ASPECT, chartInfo());

    assertEquals(run(aspectResource.ingestProposal(registered, "true")), RESTLI_SUCCESS);

    verify(producer, times(1))
        .produceMetadataChangeProposal(
            any(OperationContext.class),
            any(Urn.class),
            org.mockito.ArgumentMatchers.<MCPItem>argThat(
                item -> item.getMetadataChangeProposal().equals(registered)));
  }

  /**
   * A write that adds a reference to a retired entity type gets past the urn validation of the
   * request to the entity service, whose pre-commit validator rejects it: a 422 naming the urn.
   */
  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testProposalAddingReferenceToRetiredTypeIsRejected(
      UnknownDataHandlingModes.Mode mode) {
    mode.use();
    Ownership ownership = ownership(RETIRED_ENTITY_URN);
    ValidationException rejection = preCommitRejection(ownership);
    EntityService<?> rejectingService = mock(EntityService.class);
    when(rejectingService.ingestProposal(
            any(OperationContext.class), any(AspectsBatch.class), anyBoolean()))
        .thenThrow(rejection);
    aspectResource.setEntityService(rejectingService);

    RestLiServiceException e =
        expectThrows(
            RestLiServiceException.class,
            () ->
                aspectResource.ingestProposal(
                    upsert(DATASET_URN, OWNERSHIP_ASPECT_NAME, ownership), "false"));

    assertEquals(e.getStatus(), HttpStatus.S_422_UNPROCESSABLE_ENTITY, e.getMessage());
    assertTrue(e.getMessage().contains(RETIRED_ENTITY_URN), e.getMessage());
    verify(rejectingService)
        .ingestProposal(any(OperationContext.class), any(AspectsBatch.class), eq(false));
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testSnapshotOfRetiredNameIsRejected(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    Entity retiredEntityType = dataJobSnapshot();
    Entity retiredAspect =
        datasetSnapshot(DatasetAspect.create(new EditableDatasetProperties().setDescription("d")));
    Entity registered = datasetSnapshot(DatasetAspect.create(new Status().setRemoved(false)));

    // A schema field of a retired entity type: its key nests the retired urn.
    Entity fieldOfRetired = schemaFieldSnapshot("urn:li:schemaField:(" + RETIRED_ENTITY_URN + ",col_a)");

    for (Entity retired : List.of(retiredEntityType, retiredAspect, fieldOfRetired)) {
      expectRejectedAsRetired(() -> entityResource.ingest(retired, null));
      // The registered snapshot comes first: none of the batch may be written.
      expectRejectedAsRetired(
          () -> entityResource.batchIngest(new Entity[] {registered, retired}, null));
    }
    verify(mockEntityService, never()).ingestEntity(any(), any(), any(), any());
    verify(mockEntityService, never()).ingestEntities(any(), anyList(), any(), anyList());
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testSnapshotOfStillRegisteredNameIsWritten(UnknownDataHandlingModes.Mode mode)
      throws Exception {
    mode.use();
    Entity registered = datasetSnapshot(DatasetAspect.create(new Status().setRemoved(false)));

    run(entityResource.ingest(registered, null));
    run(entityResource.batchIngest(new Entity[] {registered}, null));

    verify(mockEntityService).ingestEntity(any(), any(), any(), any());
    verify(mockEntityService).ingestEntities(any(), anyList(), any(), anyList());
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testDeleteOfRetiredNameIsRejected(UnknownDataHandlingModes.Mode mode) {
    mode.use();

    expectDeleteRejectedAsRetired(
        () -> entityResource.deleteEntity(RETIRED_ENTITY_URN, null, null, null));
    expectDeleteRejectedAsRetired(
        () -> entityResource.deleteEntity(DATASET_URN, RETIRED_ASPECT, null, null));
    // A schema field of a retired entity type: its key nests the retired urn.
    expectDeleteRejectedAsRetired(
        () ->
            entityResource.deleteEntity(
                "urn:li:schemaField:(" + RETIRED_ENTITY_URN + ",col_a)", null, null, null));
    verifyNoInteractions(mockEntityService, timeseriesAspectService);
  }

  private <T> T run(Task<T> task) {
    engine.blockingRun(task);
    return task.get();
  }

  /** How ingest fails when the pre-commit validator rejects a dataset's new ownership. */
  private ValidationException preCommitRejection(Ownership ownership) {
    ChangeMCP item = mock(ChangeMCP.class);
    when(item.getUrn()).thenReturn(UrnUtils.getUrn(DATASET_URN));
    when(item.getAspectName()).thenReturn(OWNERSHIP_ASPECT_NAME);
    when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(item.getRecordTemplate()).thenReturn(ownership);
    RetrieverContext retrieverContext = mock(RetrieverContext.class);
    when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
    ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    new RetiredEntityReferenceValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(RetiredEntityReferenceValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of("UPSERT"))
                .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                .build())
        .validatePreCommit(OperationFingerprint.EMPTY, List.of(item), retrieverContext)
        .forEach(exceptions::addException);
    assertTrue(exceptions.hasFatalExceptions());
    return new ValidationException(exceptions);
  }

  private static Ownership ownership(String owner) {
    return new Ownership()
        .setOwners(
            new OwnerArray(
                List.of(
                    new Owner()
                        .setOwner(UrnUtils.getUrn(owner))
                        .setType(OwnershipType.DATAOWNER))));
  }

  private static void expectRejectedAsRetired(ThrowingRunnable request) {
    RestLiServiceException e = expectThrows(RestLiServiceException.class, request);
    assertEquals(e.getStatus(), HttpStatus.S_422_UNPROCESSABLE_ENTITY, e.getMessage());
    assertTrue(e.getMessage().contains("retired"), e.getMessage());
    // A write is refused as a write, not with the delete answer.
    assertTrue(
        !e.getMessage().contains("SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_IMMEDIATE_DELETE_TOMBSTONES"),
        e.getMessage());
  }

  /** A delete of a retired name is a 422 that names the setting that deletes it sooner. */
  private static void expectDeleteRejectedAsRetired(ThrowingRunnable request) {
    RestLiServiceException e = expectThrows(RestLiServiceException.class, request);
    assertEquals(e.getStatus(), HttpStatus.S_422_UNPROCESSABLE_ENTITY, e.getMessage());
    assertTrue(
        e.getMessage().contains("SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_IMMEDIATE_DELETE_TOMBSTONES"),
        e.getMessage());
  }

  private static MetadataChangeProposal upsert(
      String urn, String aspectName, RecordTemplate aspect) {
    return proposal(urn, aspectName, ChangeType.UPSERT)
        .setAspect(GenericRecordUtils.serializeAspect(aspect));
  }

  private static MetadataChangeProposal patch(String urn, String aspectName, String jsonPatch) {
    return proposal(urn, aspectName, ChangeType.PATCH)
        .setAspect(
            new GenericAspect()
                .setContentType(GenericRecordUtils.JSON_PATCH)
                .setValue(ByteString.copyAvroString(jsonPatch, false)));
  }

  private static MetadataChangeProposal delete(String urn, String aspectName) {
    return proposal(urn, aspectName, ChangeType.DELETE);
  }

  private static MetadataChangeProposal proposal(
      String urn, String aspectName, ChangeType changeType) {
    Urn parsed = UrnUtils.getUrn(urn);
    return new MetadataChangeProposal()
        .setEntityUrn(parsed)
        .setEntityType(parsed.getEntityType())
        .setAspectName(aspectName)
        .setChangeType(changeType);
  }

  private static ChartInfo chartInfo() {
    return new ChartInfo()
        .setTitle("title")
        .setDescription("description")
        .setLastModified(new ChangeAuditStamps());
  }

  private static Entity datasetSnapshot(DatasetAspect aspect) {
    try {
      return new Entity()
          .setValue(
              Snapshot.create(
                  new DatasetSnapshot()
                      .setUrn(DatasetUrn.createFromString(DATASET_URN))
                      .setAspects(
                          new DatasetAspectArray(List.of(aspect)))));
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  private static Entity schemaFieldSnapshot(String urn) {
    return new Entity()
        .setValue(
            Snapshot.create(
                new SchemaFieldSnapshot()
                    .setUrn(UrnUtils.getUrn(urn))
                    .setAspects(new SchemaFieldAspectArray())));
  }

  private static Entity dataJobSnapshot() {
    try {
      return new Entity()
          .setValue(
              Snapshot.create(
                  new DataJobSnapshot()
                      .setUrn(DataJobUrn.createFromString(DATA_JOB_URN))
                      .setAspects(new DataJobAspectArray())));
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testSearchNamingOnlyRetiredEntityTypesFindsNothing(
      UnknownDataHandlingModes.Mode mode) throws ReflectiveOperationException {
    mode.use();
    SearchService searchService = mock(SearchService.class);
    // The search layer drops retired types whatever the flags say, leaving nothing to search.
    when(searchService.getEntitiesToSearch(any(), any(), any())).thenReturn(List.of());
    setField(entityResource, "searchService", searchService);

    entityResource.searchAcrossEntities(
        new String[] {RETIRED_ENTITY_TYPE}, "*", null, null, null, 0, 10, null);
    entityResource.scrollAcrossEntities(
        new String[] {RETIRED_ENTITY_TYPE}, "*", null, null, null, null, "5m", 10, null);

    // Never widened to a search across every type.
    verify(searchService).emptySearchResult(0, 10);
    verify(searchService).emptyScrollResult(10);
    verify(searchService, never())
        .searchAcrossEntities(
            any(OperationContext.class), any(), any(), any(), any(), anyInt(), any(), any());
    verify(searchService, never())
        .scrollAcrossEntities(
            any(OperationContext.class),
            any(),
            any(),
            any(),
            any(),
            any(),
            any(),
            any(),
            any());
  }

  private static void setField(EntityResource resource, String name, Object value)
      throws ReflectiveOperationException {
    java.lang.reflect.Field field = EntityResource.class.getDeclaredField(name);
    field.setAccessible(true);
    field.set(resource, value);
  }
}
