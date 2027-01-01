package com.linkedin.metadata.entity;

import static com.linkedin.metadata.Constants.ASPECT_LATEST_VERSION;
import static com.linkedin.metadata.Constants.CORP_USER_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import com.datahub.util.RecordUtils;
import com.google.common.collect.ImmutableList;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.DataTemplateUtil;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.identity.CorpUserEditableInfo;
import com.linkedin.identity.CorpUserInfo;
import com.linkedin.metadata.AspectGenerationUtils;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.ebean.EbeanRetentionService;
import com.linkedin.metadata.entity.ebean.PassThroughScopedTransactionFactory;
import com.linkedin.metadata.entity.ebean.PlainAspectTableResolver;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.retention.RetentionTestUtils;
import com.linkedin.metadata.entity.storage.PrimaryStorageTestUtils;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.key.CorpUserKey;
import com.linkedin.metadata.models.registry.EntityRegistryException;
import com.linkedin.metadata.query.ListUrnsResult;
import com.linkedin.metadata.run.AspectRowSummary;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.utils.PegasusUtils;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.retention.DataHubRetentionConfig;
import com.linkedin.retention.Retention;
import com.linkedin.retention.TimeBasedRetention;
import com.linkedin.retention.VersionBasedRetention;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.DataGenerator;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.ebean.Database;
import io.ebean.DuplicateKeyException;
import io.ebean.Transaction;
import io.ebean.TxScope;
import jakarta.persistence.EntityNotFoundException;
import java.net.URISyntaxException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.commons.lang3.tuple.Triple;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.testcontainers.shaded.com.google.common.collect.ImmutableSet;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Parameters;
import org.testng.annotations.Test;

/**
 * A class that knows how to configure {@link EntityServiceTest} to run integration tests against a
 * relational database.
 *
 * <p>This class also contains all the test methods where realities of an underlying storage leak
 * into the {@link EntityServiceImpl} in the form of subtle behavior differences. Ideally that
 * should never happen, and it'd be great to address captured differences.
 */
public class EbeanEntityServiceTest
    extends EntityServiceTest<EbeanAspectDao, EbeanRetentionService> {

  private static final String NEWER_OWNER = "urn:li:entityFromNewerBuild:bot";

  /** Real retention service used to test policy resolution without spy stubbing. */
  private EbeanRetentionService<ChangeItemImpl> _realRetentionService;

  private final MetricUtils metricUtils = mock(MetricUtils.class);

  public EbeanEntityServiceTest() throws EntityRegistryException {}

  @DataProvider(name = "cdcModeVariants")
  public Object[][] cdcModeVariants() {
    return new Object[][] {
      {false}, // Non-CDC mode
      {true} // CDC mode
    };
  }

  @BeforeClass
  public void beforeClass() {
    _mockProducer = mock(EventProducer.class);
    _mockUpdateIndicesService = mock(UpdateIndicesService.class);
  }

  @Parameters({"cdcMode"})
  @BeforeMethod
  public void setupTestWithParameter(
      @org.testng.annotations.Optional("false") String cdcModeParam) {
    boolean cdcMode = Boolean.parseBoolean(cdcModeParam);
    setupTestWithCdcMode(cdcMode);
  }

  private void setupTestWithCdcMode(boolean cdcMode) {
    this.cdcModeChangeLog = cdcMode;
    reset(_mockProducer);
    reset(_mockUpdateIndicesService);

    Database server =
        EbeanTestUtils.createTestServer(
            EbeanEntityServiceTest.class.getSimpleName() + "_" + (cdcMode ? "CDC" : "NonCDC"));

    _aspectDao =
        new EbeanAspectDao(
            PrimaryStorageTestUtils.ebeanResolver(server),
            EbeanConfiguration.testDefault,
            null,
            List.of(),
            null,
            new PlainAspectTableResolver(),
            new PassThroughScopedTransactionFactory(server));

    PreProcessHooks preProcessHooks = new PreProcessHooks();
    preProcessHooks.setUiEnabled(true);
    _entityServiceImpl =
        new EntityServiceImpl(
            _aspectDao,
            _mockProducer,
            preProcessHooks,
            new EntityServiceConfiguration()
                .setAlwaysEmitChangeLog(false)
                .setCdcModeChangeLog(cdcMode)
                .setEnableBrowseV2(true),
            metricUtils);
    _entityServiceImpl.setUpdateIndicesService(_mockUpdateIndicesService);
    _realRetentionService =
        new EbeanRetentionService<>(
            _entityServiceImpl,
            server,
            1000,
            new PlainAspectTableResolver(),
            new PassThroughScopedTransactionFactory(server),
            RetentionTestUtils.systemEntityClient(_entityServiceImpl, _mockProducer, metricUtils));
    _retentionService = (EbeanRetentionService<ChangeItemImpl>) spy(_realRetentionService);
    doReturn(20)
        .when(_retentionService)
        .getMaxVersionsToKeepForWrite(any(), anyString(), anyString());
    _entityServiceImpl.setRetentionService(_retentionService);

    opContext =
        TestOperationContexts.systemContext(
            null,
            null,
            null,
            () -> _testEntityRegistry,
            () ->
                RetrieverContext.builder()
                    .aspectRetriever(
                        EntityServiceAspectRetriever.builder()
                            .entityService(_entityServiceImpl)
                            .entityRegistry(_testEntityRegistry)
                            .build())
                    .cachingAspectRetriever(
                        TestOperationContexts.emptyActiveUsersAspectRetriever(
                            () -> _testEntityRegistry))
                    .graphRetriever(GraphRetriever.EMPTY)
                    .searchRetriever(SearchRetriever.EMPTY)
                    .build(),
            null,
            opContext ->
                ((EntityServiceAspectRetriever) opContext.getAspectRetriever())
                    .setSystemOperationContext(opContext),
            null);
  }

  @Test
  public void testGetMaxVersionsToKeepForWrite_ResolvesPolicy() {
    _realRetentionService.setRetention(
        opContext,
        null,
        null,
        new DataHubRetentionConfig()
            .setRetention(
                new Retention().setVersion(new VersionBasedRetention().setMaxVersions(20))));
    _realRetentionService.setRetention(
        opContext,
        CORP_USER_ENTITY_NAME,
        STATUS_ASPECT_NAME,
        new DataHubRetentionConfig()
            .setRetention(
                new Retention().setVersion(new VersionBasedRetention().setMaxVersions(1))));

    assertEquals(
        _realRetentionService.getMaxVersionsToKeepForWrite(
            opContext, CORP_USER_ENTITY_NAME, STATUS_ASPECT_NAME),
        1);
    assertEquals(
        _realRetentionService.getMaxVersionsToKeepForWrite(
            opContext, CORP_USER_ENTITY_NAME, "corpUserInfo"),
        20);
    assertEquals(
        _realRetentionService.getMaxVersionsToKeepForWrite(opContext, "dataset", "schemaMetadata"),
        20);
  }

  @Test
  public void testApplyRetentionWithPolicyDefaults_VersionAndTimePolicies() {
    Urn urn = UrnUtils.getUrn("urn:li:corpuser:retentionApplyTest");
    List<RetentionService.RetentionContext> contexts =
        List.of(
            RetentionService.RetentionContext.builder()
                .urn(urn)
                .aspectName(STATUS_ASPECT_NAME)
                .retentionPolicy(
                    Optional.of(
                        new Retention().setVersion(new VersionBasedRetention().setMaxVersions(1))))
                .maxVersion(Optional.of(2L))
                .build(),
            RetentionService.RetentionContext.builder()
                .urn(urn)
                .aspectName("corpUserInfo")
                .retentionPolicy(
                    Optional.of(
                        new Retention().setTime(new TimeBasedRetention().setMaxAgeInSeconds(3600))))
                .build());
    _realRetentionService.applyRetentionWithPolicyDefaults(opContext, contexts);
  }

  @Test
  public void testNoRowsUpdatedErrorHandling() throws Exception {
    // Setup test data
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:testUser");
    SystemMetadata systemMetadata = AspectGenerationUtils.createSystemMetadata();
    CorpUserInfo writeAspect = AspectGenerationUtils.createCorpUserInfo("email@test.com");
    String aspectName = PegasusUtils.getAspectNameFromSchema(writeAspect.schema());

    // No database needed since all methods are stubbed
    EbeanAspectDao aspectDao = mock(EbeanAspectDao.class);

    // Prevent actual saves
    EntityAspect mockEntityAspect = mock(EntityAspect.class);
    when(mockEntityAspect.getMetadata()).thenReturn("");
    doReturn(Optional.of(mockEntityAspect)).when(aspectDao).updateAspect(any(), any(), any());
    doReturn(Optional.of(mockEntityAspect))
        .when(aspectDao)
        .insertAspect(any(), any(), any(), anyLong());

    // Stub methods that the transaction block will call
    // Use mutable maps because the code calls computeIfAbsent() on them
    when(aspectDao.getLatestAspects(any(), any(), anyBoolean()))
        .thenReturn(new java.util.HashMap<>());
    when(aspectDao.getNextVersions(any(), any(), anyBoolean()))
        .thenReturn(new java.util.HashMap<>());
    // Stub saveLatestAspect to return a Pair with the mocked entity aspects
    when(aspectDao.saveLatestAspect(any(), any(), any(), any(), anyInt()))
        .thenReturn(Pair.of(Optional.of(mockEntityAspect), Optional.of(mockEntityAspect)));

    // Create mocked transaction context that throws on commitAndContinue
    AtomicReference<TransactionContext> capturedTxContext = new AtomicReference<>();
    AtomicReference<TransactionResult<?>> capturedResult = new AtomicReference<>();

    doAnswer(
            invocation -> {
              // Signature: runInTransactionWithRetry(OperationContext, Function, AspectsBatch, int)
              // index 0=opContext, 1=block, 2=batch, 3=maxTransactionRetry
              Function<TransactionContext, TransactionResult<?>> block = invocation.getArgument(1);
              Integer maxTransactionRetry = invocation.getArgument(3);

              // Use mock instead of spy to avoid Mockito global interceptor
              TransactionContext txContext = mock(TransactionContext.class);
              // Stub other methods that might be called
              when(txContext.getFailedAttempts()).thenReturn(0);
              when(txContext.shouldAttemptRetry()).thenReturn(true);
              when(txContext.lastException()).thenReturn(null);
              when(txContext.lastExceptionIsDuplicateKey()).thenReturn(false);

              capturedTxContext.set(txContext);

              doThrow(new EntityNotFoundException("No rows updated"))
                  .when(txContext)
                  .commitAndContinue();

              TransactionResult<?> result = block.apply(txContext);
              capturedResult.set(result);
              return result.getResults();
            })
        .when(aspectDao)
        .runInTransactionWithRetry(any(), any(), any(), anyInt());

    // Create the service with our mocked dao
    PreProcessHooks preProcessHooks = new PreProcessHooks();
    preProcessHooks.setUiEnabled(false);
    EntityServiceImpl entityService =
        new EntityServiceImpl(
            aspectDao,
            _mockProducer,
            preProcessHooks,
            new EntityServiceConfiguration().setAlwaysEmitChangeLog(false).setEnableBrowseV2(true),
            metricUtils);

    // Create the test batch
    List<ChangeItemImpl> items =
        List.of(
            ChangeItemImpl.builder()
                .urn(entityUrn)
                .aspectName(aspectName)
                .recordTemplate(writeAspect)
                .systemMetadata(systemMetadata)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null)));

    AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(items)
            .build(opContext);

    // Execute the test
    List<UpdateAspectResult> results = entityService.ingestAspects(opContext, batch, false, true);

    // Verify results
    assertEquals(results.size(), 0, "Expected no results for rolled back transaction");

    // Verify transaction behavior
    verify(aspectDao).runInTransactionWithRetry(any(), any(), eq(batch), anyInt());
    verify(capturedTxContext.get()).commitAndContinue();

    // Verify the transaction result was a rollback
    TransactionResult<?> result = capturedResult.get();
    assertNotNull(result, "Expected a transaction result");
    assertFalse(result.isCommitOrRollback(), "Expected a rollback result");
  }

  @Override
  @Test
  public void testIngestListLatestAspects() throws AssertionError {

    // TODO: If you're modifying this test - match your changes in sibling implementations.

    // TODO: Move this test into the base class,
    //  If you can find a way for Cassandra and relational databases to share result ordering rules.

    Urn entityUrn1 = UrnUtils.getUrn("urn:li:corpuser:test1");
    Urn entityUrn2 = UrnUtils.getUrn("urn:li:corpuser:test2");
    Urn entityUrn3 = UrnUtils.getUrn("urn:li:corpuser:test3");

    SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata();

    String aspectName = PegasusUtils.getAspectNameFromSchema(new CorpUserInfo().schema());

    // Ingest CorpUserInfo Aspect #1
    CorpUserInfo writeAspect1 = AspectGenerationUtils.createCorpUserInfo("email@test.com");

    // Ingest CorpUserInfo Aspect #2
    CorpUserInfo writeAspect2 = AspectGenerationUtils.createCorpUserInfo("email2@test.com");

    // Ingest CorpUserInfo Aspect #3
    CorpUserInfo writeAspect3 = AspectGenerationUtils.createCorpUserInfo("email3@test.com");

    List<ChangeItemImpl> items =
        List.of(
            ChangeItemImpl.builder()
                .urn(entityUrn1)
                .aspectName(aspectName)
                .recordTemplate(writeAspect1)
                .systemMetadata(metadata1)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null)),
            ChangeItemImpl.builder()
                .urn(entityUrn2)
                .aspectName(aspectName)
                .recordTemplate(writeAspect2)
                .systemMetadata(metadata1)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null)),
            ChangeItemImpl.builder()
                .urn(entityUrn3)
                .aspectName(aspectName)
                .recordTemplate(writeAspect3)
                .systemMetadata(metadata1)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null)));
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(items)
            .build(opContext),
        true,
        true);

    // List aspects
    ListResult<RecordTemplate> batch1 =
        _entityServiceImpl.listLatestAspects(
            opContext, entityUrn1.getEntityType(), aspectName, 0, 2);

    assertEquals(batch1.getNextStart(), 2);
    assertEquals(batch1.getPageSize(), 2);
    assertEquals(batch1.getTotalCount(), 3);
    assertEquals(batch1.getTotalPageCount(), 2);
    assertEquals(batch1.getValues().size(), 2);
    assertTrue(DataTemplateUtil.areEqual(writeAspect1, batch1.getValues().get(0)));
    assertTrue(DataTemplateUtil.areEqual(writeAspect2, batch1.getValues().get(1)));

    ListResult<RecordTemplate> batch2 =
        _entityServiceImpl.listLatestAspects(
            opContext, entityUrn1.getEntityType(), aspectName, 2, 2);
    assertEquals(batch2.getValues().size(), 1);
    assertTrue(DataTemplateUtil.areEqual(writeAspect3, batch2.getValues().get(0)));
  }

  @Override
  @Test
  public void testIngestListUrns() throws AssertionError {

    // TODO: If you're modifying this test - match your changes in sibling implementations.

    // TODO: Move this test into the base class,
    //  If you can find a way for Cassandra and relational databases to share result ordering rules.

    Urn entityUrn1 = UrnUtils.getUrn("urn:li:corpuser:test1");
    Urn entityUrn2 = UrnUtils.getUrn("urn:li:corpuser:test2");
    Urn entityUrn3 = UrnUtils.getUrn("urn:li:corpuser:test3");

    SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata();

    String aspectName = PegasusUtils.getAspectNameFromSchema(new CorpUserKey().schema());

    // Ingest CorpUserInfo Aspect #1
    RecordTemplate writeAspect1 = AspectGenerationUtils.createCorpUserKey(entityUrn1);

    // Ingest CorpUserInfo Aspect #2
    RecordTemplate writeAspect2 = AspectGenerationUtils.createCorpUserKey(entityUrn2);

    // Ingest CorpUserInfo Aspect #3
    RecordTemplate writeAspect3 = AspectGenerationUtils.createCorpUserKey(entityUrn3);

    List<ChangeItemImpl> items =
        List.of(
            ChangeItemImpl.builder()
                .urn(entityUrn1)
                .aspectName(aspectName)
                .recordTemplate(writeAspect1)
                .systemMetadata(metadata1)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null)),
            ChangeItemImpl.builder()
                .urn(entityUrn2)
                .aspectName(aspectName)
                .recordTemplate(writeAspect2)
                .systemMetadata(metadata1)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null)),
            ChangeItemImpl.builder()
                .urn(entityUrn3)
                .aspectName(aspectName)
                .recordTemplate(writeAspect3)
                .systemMetadata(metadata1)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null)));
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(items)
            .build(opContext),
        true,
        true);

    // List aspects urns
    ListUrnsResult batch1 =
        _entityServiceImpl.listUrns(opContext, entityUrn1.getEntityType(), 0, 2);

    assertEquals(batch1.getStart().intValue(), 0);
    assertEquals(batch1.getCount().intValue(), 2);
    assertEquals(batch1.getTotal().intValue(), 3);
    assertEquals(batch1.getEntities().size(), 2);
    assertEquals(entityUrn1.toString(), batch1.getEntities().get(0).toString());
    assertEquals(entityUrn2.toString(), batch1.getEntities().get(1).toString());

    ListUrnsResult batch2 =
        _entityServiceImpl.listUrns(opContext, entityUrn1.getEntityType(), 2, 2);

    assertEquals(batch2.getStart().intValue(), 2);
    assertEquals(batch2.getCount().intValue(), 1);
    assertEquals(batch2.getTotal().intValue(), 3);
    assertEquals(batch2.getEntities().size(), 1);
    assertEquals(entityUrn3.toString(), batch2.getEntities().get(0).toString());
  }

  @Override
  @Test
  public void testNestedTransactions() throws AssertionError {
    Database server = _aspectDao.getServer();

    try (Transaction transaction = server.beginTransaction(TxScope.requiresNew())) {
      transaction.setBatchMode(true);
      // Work 1
      try (Transaction transaction2 = server.beginTransaction(TxScope.requiresNew())) {
        transaction2.setBatchMode(true);
        // Work 2
        transaction2.commit();
      }
      transaction.commit();
    } catch (Exception e) {
      System.out.printf("Top level catch %s%n", e);
      e.printStackTrace();
      throw e;
    }
    System.out.println("done");
  }

  @Test
  public void testSystemMetadataDuplicateKey() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:duplicateKeyTest");
    SystemMetadata systemMetadata = AspectGenerationUtils.createSystemMetadata();
    ChangeItemImpl item =
        ChangeItemImpl.builder()
            .urn(entityUrn)
            .aspectName(STATUS_ASPECT_NAME)
            .recordTemplate(new Status().setRemoved(true))
            .systemMetadata(systemMetadata)
            .auditStamp(TEST_AUDIT_STAMP)
            .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null));
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(List.of(item))
            .build(opContext),
        false,
        true);

    // List aspects urns
    EnvelopedAspect envelopedAspect =
        _entityServiceImpl.getLatestEnvelopedAspect(
            opContext, CORP_USER_ENTITY_NAME, entityUrn, STATUS_ASPECT_NAME);

    assertNotNull(envelopedAspect);
    assertEquals(envelopedAspect.getVersion(), 0L, "Expected version 0");
    assertEquals(
        envelopedAspect.getSystemMetadata().getVersion(),
        "1",
        "Expected version 0 with systemMeta version 1");

    // Corrupt the version 0 systemMeta
    try (Transaction transaction =
        ((EbeanAspectDao) _entityServiceImpl.aspectDao)
            .getServer()
            .beginTransaction(TxScope.requiresNew())) {
      TransactionContext transactionContext = TransactionContext.empty(transaction, 3);
      _entityServiceImpl.aspectDao.insertAspect(
          opContext,
          transactionContext,
          EntityAspect.EntitySystemAspect.builder()
              .forInsert(
                  EntityAspect.builder()
                      .urn(entityUrn.toString())
                      .aspect(STATUS_ASPECT_NAME)
                      .metadata(RecordUtils.toJsonString(new Status().setRemoved(false)))
                      .createdBy(TEST_AUDIT_STAMP.getActor().toString())
                      .createdOn(new Timestamp(0L))
                      .systemMetadata(RecordUtils.toJsonString(systemMetadata))
                      .build(),
                  opContext.getEntityRegistry()),
          1);
      transaction.commit();
    }

    // Run another update
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(
                List.of(
                    ChangeItemImpl.builder()
                        .urn(entityUrn)
                        .aspectName(STATUS_ASPECT_NAME)
                        .recordTemplate(new Status().setRemoved(false))
                        .systemMetadata(systemMetadata)
                        .auditStamp(TEST_AUDIT_STAMP)
                        .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null))))
            .build(opContext),
        false,
        true);
    EnvelopedAspect envelopedAspect2 =
        _entityServiceImpl.getLatestEnvelopedAspect(
            opContext, CORP_USER_ENTITY_NAME, entityUrn, STATUS_ASPECT_NAME);

    assertNotNull(envelopedAspect2);
    assertEquals(envelopedAspect2.getVersion(), 0L, "Expected version 0");
    assertEquals(
        envelopedAspect2.getSystemMetadata().getVersion(),
        "3",
        "Expected version 0 with systemMeta version 3 accounting for the the collision");
  }

  /**
   * A retention cache miss queries the database inside the write transaction, which flushes the
   * queued inserts. If a concurrent writer already inserted one of those rows, the flush fails, and
   * the write must be retried instead of committing without the failed inserts.
   */
  @Test
  public void testConcurrentInsertDuringRetentionLookupDoesNotLoseWrites() {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:retentionLookupConcurrentInsert");
    String infoName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    CorpUserInfo info = AspectGenerationUtils.createCorpUserInfo("retention@test.com");
    Database server = _aspectDao.getServer();

    AtomicInteger lookups = new AtomicInteger();
    doAnswer(
            invocation -> {
              // By the second lookup, resolving retention per write has queued the status insert
              if (lookups.incrementAndGet() == 2) {
                insertCompetingStatus(entityUrn, new Status().setRemoved(false));
              }
              server
                  .find(EbeanAspectV2.class)
                  .where()
                  .eq(EbeanAspectV2.URN_COLUMN, "urn:li:dataHubRetention:none")
                  .findList();
              return 1;
            })
        .when(_retentionService)
        .getMaxVersionsToKeepForWrite(any(), anyString(), anyString());

    _entityServiceImpl.ingestAspects(
        opContext,
        corpUserBatch(Pair.of(entityUrn, new Status().setRemoved(true)), Pair.of(entityUrn, info)),
        true,
        true);

    assertTrue(lookups.get() >= 2, "The competing insert must have run");
    assertEquals(
        _entityServiceImpl.getLatestAspect(opContext, entityUrn, STATUS_ASPECT_NAME),
        new Status().setRemoved(true),
        "The status write must not be lost to the concurrent insert");
    assertEquals(_entityServiceImpl.getLatestAspect(opContext, entityUrn, infoName), info);
    assertNotNull(
        _entityServiceImpl.getLatestAspect(
            opContext, entityUrn, opContext.getKeyAspectName(entityUrn)));
  }

  @Test
  public void testPersistenceExceptionDuringRetentionLookupRetriesTransaction() {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:retentionLookupDuplicateKey");
    CorpUserInfo info = AspectGenerationUtils.createCorpUserInfo("retry@test.com");
    doThrow(new DuplicateKeyException("flush failed", null))
        .doReturn(1)
        .when(_retentionService)
        .getMaxVersionsToKeepForWrite(any(), eq(CORP_USER_ENTITY_NAME), eq(STATUS_ASPECT_NAME));

    _entityServiceImpl.ingestAspects(
        opContext,
        corpUserBatch(Pair.of(entityUrn, new Status().setRemoved(true)), Pair.of(entityUrn, info)),
        true,
        true);

    verify(_retentionService, times(2))
        .getMaxVersionsToKeepForWrite(any(), eq(CORP_USER_ENTITY_NAME), eq(STATUS_ASPECT_NAME));
    assertEquals(
        _entityServiceImpl.getLatestAspect(opContext, entityUrn, STATUS_ASPECT_NAME),
        new Status().setRemoved(true));
    assertEquals(
        _entityServiceImpl.getLatestAspect(
            opContext, entityUrn, AspectGenerationUtils.getAspectName(info)),
        info);
    assertNotNull(
        _entityServiceImpl.getLatestAspect(
            opContext, entityUrn, opContext.getKeyAspectName(entityUrn)));
  }

  @Test
  public void testRetentionResolvedOncePerEntityTypeAndAspect() {
    _entityServiceImpl.ingestAspects(
        opContext,
        corpUserBatch(
            Pair.of(UrnUtils.getUrn("urn:li:corpuser:retentionOnce1"), new Status()),
            Pair.of(UrnUtils.getUrn("urn:li:corpuser:retentionOnce2"), new Status()),
            Pair.of(UrnUtils.getUrn("urn:li:corpuser:retentionOnce3"), new Status())),
        true,
        true);

    verify(_retentionService, times(1))
        .getMaxVersionsToKeepForWrite(any(), eq(CORP_USER_ENTITY_NAME), eq(STATUS_ASPECT_NAME));
  }

  @SafeVarargs
  private AspectsBatch corpUserBatch(Pair<Urn, ? extends RecordTemplate>... aspects) {
    return AspectsBatchImpl.builder()
        .retrieverContext(opContext.getRetrieverContext())
        .items(
            Stream.of(aspects)
                .map(
                    aspect ->
                        ChangeItemImpl.builder()
                            .urn(aspect.getFirst())
                            .aspectName(AspectGenerationUtils.getAspectName(aspect.getSecond()))
                            .recordTemplate(aspect.getSecond())
                            .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                            .auditStamp(TEST_AUDIT_STAMP)
                            .build(opContext.getAspectRetriever()))
                .collect(Collectors.toList()))
        .build(opContext);
  }

  private void insertCompetingStatus(Urn urn, Status status) {
    try (Transaction transaction = _aspectDao.getServer().beginTransaction(TxScope.requiresNew())) {
      _aspectDao.insertAspect(
          opContext,
          TransactionContext.empty(transaction, 3),
          EntityAspect.EntitySystemAspect.builder()
              .forInsert(
                  EntityAspect.builder()
                      .urn(urn.toString())
                      .aspect(STATUS_ASPECT_NAME)
                      .metadata(RecordUtils.toJsonString(status))
                      .createdBy(TEST_AUDIT_STAMP.getActor().toString())
                      .createdOn(new Timestamp(TEST_AUDIT_STAMP.getTime()))
                      .systemMetadata(
                          RecordUtils.toJsonString(AspectGenerationUtils.createSystemMetadata()))
                      .build(),
                  opContext.getEntityRegistry()),
          ASPECT_LATEST_VERSION);
      transaction.commit();
    }
  }

  // NOTE: This is not currently super useful because H2 always treats spaces as significant
  @Test
  public void testSystemMetadataDuplicateKeyWhitespace() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:duplicateKeyTest");
    SystemMetadata systemMetadata = AspectGenerationUtils.createSystemMetadata();
    ChangeItemImpl item =
        ChangeItemImpl.builder()
            .urn(entityUrn)
            .aspectName(STATUS_ASPECT_NAME)
            .recordTemplate(new Status().setRemoved(true))
            .systemMetadata(systemMetadata)
            .auditStamp(TEST_AUDIT_STAMP)
            .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null));
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(List.of(item))
            .build(opContext),
        false,
        true);

    Urn entityUrnWhitespace = UrnUtils.getUrn(entityUrn + " ");
    Map<Urn, List<EnvelopedAspect>> envelopedAspects =
        _entityServiceImpl.getLatestEnvelopedAspects(
            opContext,
            ImmutableSet.of(entityUrn, entityUrnWhitespace),
            ImmutableSet.of(STATUS_ASPECT_NAME),
            false);

    assertEquals(envelopedAspects.get(entityUrn).size(), 1);
    assertEquals(envelopedAspects.get(entityUrnWhitespace).size(), 0);
  }

  @Test
  public void dataGeneratorThreadingTest() {
    DataGenerator dataGenerator = new DataGenerator(opContext, _entityServiceImpl);
    List<String> aspects = List.of("status", "globalTags", "glossaryTerms");
    List<List<MetadataChangeProposal>> testData =
        dataGenerator.generateMCPs("dataset", 25, aspects).collect(Collectors.toList());

    // Expected no duplicates aspects
    List<String> duplicates =
        testData.stream()
            .flatMap(Collection::stream)
            .map(mcp -> Triple.of(mcp.getEntityUrn().toString(), mcp.getAspectName(), 0L))
            .collect(Collectors.groupingBy(Triple::toString))
            .entrySet()
            .stream()
            .filter(e -> e.getValue().size() > 1)
            .map(Map.Entry::getKey)
            .collect(Collectors.toList());
    assertEquals(duplicates.size(), 0, duplicates.toString());
  }

  /**
   * This test is designed to detect multi-threading persistence exceptions like duplicate key,
   * exceptions that exceed retry limits or unnecessary versions.
   */
  @Test // ensure same thread as h2
  public void multiThreadingTest() {
    DataGenerator dataGenerator = new DataGenerator(opContext, _entityServiceImpl);
    Database server = ((EbeanAspectDao) _entityServiceImpl.aspectDao).getServer();

    // Add data
    List<String> aspects = List.of("status", "globalTags", "glossaryTerms");
    List<List<MetadataChangeProposal>> testData =
        dataGenerator.generateMCPs("dataset", 25, aspects).collect(Collectors.toList());

    executeThreadingTest(userContext, _entityServiceImpl, testData, 15);

    // Expected aspects
    Set<Triple<String, String, Long>> generatedAspectIds =
        testData.stream()
            .flatMap(Collection::stream)
            .map(mcp -> Triple.of(mcp.getEntityUrn().toString(), mcp.getAspectName(), 0L))
            .collect(Collectors.toSet());

    // Actual inserts
    Set<Triple<String, String, Long>> actualAspectIds =
        server.sqlQuery("select urn, aspect, version from metadata_aspect_v2").findList().stream()
            .map(
                row ->
                    Triple.of(
                        row.getString("urn"), row.getString("aspect"), row.getLong("version")))
            .collect(Collectors.toSet());

    // Assert State
    Set<Triple<String, String, Long>> additions =
        actualAspectIds.stream()
            .filter(id -> !generatedAspectIds.contains(id))
            // Exclude default aspects
            .filter(
                id ->
                    !Set.of("browsePaths", "browsePathsV2", "dataPlatformInstance")
                        .contains(id.getMiddle()))
            .filter(id -> !id.getMiddle().endsWith("Key"))
            .collect(Collectors.toSet());
    assertEquals(
        additions.size(), 0, String.format("Expected no additional aspects. Found: %s", additions));

    Set<Triple<String, String, Long>> missing =
        generatedAspectIds.stream()
            .filter(id -> !actualAspectIds.contains(id))
            .collect(Collectors.toSet());
    assertEquals(
        missing.size(),
        0,
        String.format(
            "Expected all generated aspects to be inserted. Missing Examples: %s",
            missing.stream().limit(10).collect(Collectors.toSet())));
  }

  /**
   * Don't blame multi-threading for what might not be a threading issue. Perform the
   * multi-threading test with 1 thread.
   */
  @Test
  public void singleThreadingTest() {
    DataGenerator dataGenerator = new DataGenerator(opContext, _entityServiceImpl);
    Database server = ((EbeanAspectDao) _entityServiceImpl.aspectDao).getServer();

    // Add data
    List<String> aspects = List.of("status", "globalTags", "glossaryTerms");
    List<List<MetadataChangeProposal>> testData =
        dataGenerator.generateMCPs("dataset", 25, aspects).collect(Collectors.toList());

    executeThreadingTest(userContext, _entityServiceImpl, testData, 1);

    // Expected aspects
    Set<Triple<String, String, Long>> generatedAspectIds =
        testData.stream()
            .flatMap(Collection::stream)
            .map(mcp -> Triple.of(mcp.getEntityUrn().toString(), mcp.getAspectName(), 0L))
            .collect(Collectors.toSet());

    // Actual inserts
    Set<Triple<String, String, Long>> actualAspectIds =
        server.sqlQuery("select urn, aspect, version from metadata_aspect_v2").findList().stream()
            .map(
                row ->
                    Triple.of(
                        row.getString("urn"), row.getString("aspect"), row.getLong("version")))
            .collect(Collectors.toSet());

    // Assert State
    Set<Triple<String, String, Long>> additions =
        actualAspectIds.stream()
            .filter(id -> !generatedAspectIds.contains(id))
            // Exclude default aspects
            .filter(
                id ->
                    !Set.of("browsePaths", "browsePathsV2", "dataPlatformInstance")
                        .contains(id.getMiddle()))
            .filter(id -> !id.getMiddle().endsWith("Key"))
            .collect(Collectors.toSet());
    assertEquals(
        additions.size(), 0, String.format("Expected no additional aspects. Found: %s", additions));

    Set<Triple<String, String, Long>> missing =
        generatedAspectIds.stream()
            .filter(id -> !actualAspectIds.contains(id))
            .collect(Collectors.toSet());
    assertEquals(
        missing.size(),
        0,
        String.format("Expected all generated aspects to be inserted. Missing: %s", missing));
  }

  private static void executeThreadingTest(
      OperationContext operationContext,
      EntityServiceImpl entityService,
      List<List<MetadataChangeProposal>> testData,
      int threadCount) {
    Database server = ((EbeanAspectDao) entityService.aspectDao).getServer();
    server.sqlUpdate("truncate metadata_aspect_v2");

    int count =
        Objects.requireNonNull(
                server.sqlQuery("select count(*) as cnt from metadata_aspect_v2").findOne())
            .getInteger("cnt");
    assertEquals(count, 0, "Expected exactly 0 rows at the start.");

    // Create ingest proposals in parallel, mimic the smoke-test ingestion
    final LinkedBlockingQueue<List<MetadataChangeProposal>> queue =
        new LinkedBlockingQueue<>(threadCount * 2);

    // Spin up workers
    List<Thread> writeThreads =
        IntStream.range(0, threadCount)
            .mapToObj(
                threadId ->
                    new Thread(new MultiThreadTestWorker(operationContext, queue, entityService)))
            .collect(Collectors.toList());
    writeThreads.forEach(Thread::start);

    testData.forEach(
        mcps -> {
          try {
            queue.put(mcps);
          } catch (InterruptedException e) {
            throw new RuntimeException(e);
          }
        });

    // Terminate workers with empty mcp
    IntStream.range(0, threadCount)
        .forEach(
            threadId -> {
              try {
                queue.put(List.of());
              } catch (InterruptedException e) {
                throw new RuntimeException(e);
              }
            });

    // Wait for threads to finish
    writeThreads.forEach(
        thread -> {
          try {
            thread.join(10000);
          } catch (InterruptedException e) {
            throw new RuntimeException(e);
          }
        });
  }

  /**
   * An aspect written for the first time while a bounded entity delete runs, committed after the
   * delete's locked check (which had no row of it to lock) and before its delete, survives and
   * keeps the entity. The write is committed from a separate transaction right after the check.
   */
  @Test
  public void testBoundedDeleteUrnKeepsAnAspectFirstWrittenDuringTheDelete() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:boundedDeleteFirstWriteDuring");
    String infoName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    CorpUserEditableInfo writtenDuring = new CorpUserEditableInfo().setAboutMe("written during");
    String editableName = AspectGenerationUtils.getAspectName(writtenDuring);
    _entityServiceImpl.ingestAspects(
        opContext,
        entityUrn,
        List.of(
            Pair.<String, RecordTemplate>of(
                infoName, AspectGenerationUtils.createCorpUserInfo("a@test.com"))),
        TEST_AUDIT_STAMP,
        AspectGenerationUtils.createSystemMetadata());
    DeleteCeiling ceiling = _entityServiceImpl.captureDeleteCeiling(opContext, entityUrn).get();

    EbeanAspectDao aspectDao = spy(_aspectDao);
    AtomicBoolean written = new AtomicBoolean();
    doAnswer(
            invocation -> {
              Object locked = invocation.callRealMethod();
              // The first locked read is the delete's check of every latest row.
              if (written.compareAndSet(false, true)) {
                try (Transaction transaction =
                    _aspectDao.getServer().beginTransaction(TxScope.requiresNew())) {
                  _aspectDao.insertAspect(
                      opContext,
                      TransactionContext.empty(transaction, 3),
                      EntityAspect.EntitySystemAspect.builder()
                          .forInsert(
                              EntityAspect.builder()
                                  .urn(entityUrn.toString())
                                  .aspect(editableName)
                                  .metadata(RecordUtils.toJsonString(writtenDuring))
                                  .createdBy(TEST_AUDIT_STAMP.getActor().toString())
                                  .createdOn(new Timestamp(TEST_AUDIT_STAMP.getTime()))
                                  .systemMetadata(
                                      RecordUtils.toJsonString(
                                          AspectGenerationUtils.createSystemMetadata()))
                                  .build(),
                              opContext.getEntityRegistry()),
                      ASPECT_LATEST_VERSION);
                  transaction.commit();
                }
              }
              return locked;
            })
        .when(aspectDao)
        .getLatestAspectsLocked(any(), any());
    EntityServiceImpl entityService =
        new EntityServiceImpl(
            aspectDao,
            _mockProducer,
            new PreProcessHooks(),
            new EntityServiceConfiguration().setAlwaysEmitChangeLog(false).setEnableBrowseV2(true),
            metricUtils);
    entityService.setUpdateIndicesService(_mockUpdateIndicesService);

    RollbackRunResult result = entityService.deleteUrn(opContext, entityUrn, ceiling);

    assertTrue(written.get());
    assertTrue(
        result.getRollbackResults().stream()
            .noneMatch(r -> Boolean.TRUE.equals(r.getKeyAffected())));
    assertNotNull(
        _entityServiceImpl.getLatestAspect(
            opContext, entityUrn, opContext.getKeyAspectName(entityUrn)));
    assertTrue(
        DataTemplateUtil.areEqual(
            writtenDuring, _entityServiceImpl.getLatestAspect(opContext, entityUrn, editableName)));
  }

  private static class MultiThreadTestWorker implements Runnable {
    private final OperationContext operationContext;
    private final EntityServiceImpl entityService;
    private final LinkedBlockingQueue<List<MetadataChangeProposal>> queue;

    public MultiThreadTestWorker(
        OperationContext operationContext,
        LinkedBlockingQueue<List<MetadataChangeProposal>> queue,
        EntityServiceImpl entityService) {
      this.operationContext = operationContext;
      this.queue = queue;
      this.entityService = entityService;
    }

    public void run() {
      try {
        while (true) {
          List<MetadataChangeProposal> mcps = queue.take();
          if (mcps.isEmpty()) {
            break;
          }
          final AuditStamp auditStamp = new AuditStamp();
          auditStamp.setActor(Urn.createFromString("urn:li:corpuser:datahub"));
          auditStamp.setTime(System.currentTimeMillis());
          AspectsBatchImpl batch =
              AspectsBatchImpl.builder()
                  .mcps(mcps, auditStamp, operationContext.getRetrieverContext())
                  .build(operationContext);
          entityService.ingestProposal(operationContext, batch, false);
        }
      } catch (InterruptedException | URISyntaxException ie) {
        throw new RuntimeException(ie);
      }
    }
  }

  @AfterMethod
  public void cleanup() {
    // Shutdown all Database instances to prevent thread pool and connection leaks
    // This includes the "gma.heartBeat" thread and connection pools
    EbeanTestUtils.shutdownDatabaseFromAspectDao(_aspectDao);
  }

  @Test
  public void testTolerantRollbackRestoresThePreviousVersionAsStored() {
    // The restored version must keep the references only a newer version knows, which reads
    // drop: the older row is deleted after the copy.
    assertTrue(
        rollBackOverStoredUnknownOwner("rb_tolerant", TolerantHandling.INSTANCE)
            .contains(NEWER_OWNER));
  }

  @Test
  public void testStrictRollbackRestoresThePreviousVersionAsBefore() {
    // Strict reads drop nothing, so the stored row is restored as it was before tolerance. The
    // change event for the restored row still fails strict validation afterwards, as before.
    assertTrue(
        rollBackOverStoredUnknownOwner("rb_strict", StrictHandling.INSTANCE).contains(NEWER_OWNER));
  }

  /**
   * Run r1 stores ownership [alice, NEWER_OWNER] (as a newer version wrote it), run r2 writes
   * [alice, bob] over it with tolerance on (strict handling rejects writing over such a row), and
   * r2 is rolled back under {@code rollbackHandling}. Returns the latest stored ownership row.
   */
  private String rollBackOverStoredUnknownOwner(String name, UnknownDataHandling rollbackHandling) {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    Urn dataset = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + name + ",PROD)");
    String run1 = name + "-r1";
    String run2 = name + "-r2";
    ingestOwnership(dataset, run1, "urn:li:corpuser:alice");
    _aspectDao
        .getServer()
        .sqlUpdate(
            "UPDATE metadata_aspect_v2 SET metadata = :metadata"
                + " WHERE urn = :urn AND aspect = 'ownership' AND version = 0")
        .setParameter(
            "metadata",
            "{\"owners\":[{\"owner\":\"urn:li:corpuser:alice\",\"type\":\"DATAOWNER\"},"
                + "{\"owner\":\""
                + NEWER_OWNER
                + "\",\"type\":\"DATAOWNER\"}],"
                + "\"lastModified\":{\"time\":0,\"actor\":\"urn:li:corpuser:datahub\"}}")
        .setParameter("urn", dataset.toString())
        .execute();
    ingestOwnership(dataset, run2, "urn:li:corpuser:alice", "urn:li:corpuser:bob");

    AspectRowSummary row = new AspectRowSummary();
    row.setRunId(run2);
    row.setAspectName("ownership");
    row.setUrn(dataset.toString());
    UnknownDataHandlingsForTests.use(rollbackHandling);
    try {
      _entityServiceImpl.rollbackRun(opContext, ImmutableList.of(row), run2, true);
    } catch (ValidationException e) {
      // Strict handling only: emitting the restored row's change event rejects the unknown urn.
      assertTrue(rollbackHandling instanceof StrictHandling);
    }

    EntityAspect latest = _aspectDao.getAspect(opContext, dataset.toString(), "ownership", 0);
    assertEquals(
        _aspectDao.getVersionRange(opContext, dataset.toString(), "ownership").getSecond(), 0L);
    return latest.getMetadata();
  }

  @Test
  public void testRollbackSideEffectsSkipAspectsTheRunStillOwns() {
    // A cleanup write to an aspect the rolled-back run wrote all of would make the run no longer
    // its only writer, and the rollback would keep the entity. Writes elsewhere still apply, and
    // so does one to an aspect the rollback restores to another writer's version, which can still
    // hold what the cleanup removes.
    String run = "rb_side_effects-r1";
    String other = "rb_side_effects-other";
    Urn owned = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_se_owned,PROD)");
    Urn rewritten =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_se_rewritten,PROD)");
    Urn restored = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_se_restored,PROD)");
    Urn foreign = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_se_foreign,PROD)");
    Urn missing = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_se_missing,PROD)");
    ingestOwnership(owned, run, "urn:li:corpuser:alice");
    ingestOwnership(rewritten, run, "urn:li:corpuser:alice");
    ingestOwnership(rewritten, run, "urn:li:corpuser:alice", "urn:li:corpuser:bob");
    ingestOwnership(restored, other, "urn:li:corpuser:alice");
    ingestOwnership(restored, run, "urn:li:corpuser:alice", "urn:li:corpuser:bob");
    ingestOwnership(foreign, other, "urn:li:corpuser:alice");

    List<MCPItem> sideEffects =
        List.of(owned, rewritten, restored, foreign, missing).stream()
            .map(this::clearOwnershipWrite)
            .collect(Collectors.toList());

    List<Urn> kept =
        _entityServiceImpl.withoutWritesToRunOwnedAspects(opContext, sideEffects, run).stream()
            .map(MCPItem::getUrn)
            .collect(Collectors.toList());

    assertEquals(kept, List.of(restored, foreign, missing));
  }

  @Test
  public void testOnlyRunRollbackDropsSideEffectWritesToRunOwnedAspects() {
    // Every post-commit side effect run below yields one write to the target's ownership, which
    // the run wrote. Rolling the run back must drop it; an ordinary delete must still send it.
    String run = "rb_side_effects_wiring-r1";
    Urn rolledBack =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_sew_rolled_back,PROD)");
    Urn deleted = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_sew_deleted,PROD)");
    Urn target = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_sew_target,PROD)");
    ingestOwnership(rolledBack, run, "urn:li:corpuser:alice");
    ingestOwnership(deleted, run, "urn:li:corpuser:alice");
    ingestOwnership(target, run, "urn:li:corpuser:alice");
    reset(_mockProducer);

    try (MockedStatic<AspectsBatch> sideEffects = sideEffectsWritingTo(target)) {
      RollbackRunResult result =
          _entityServiceImpl.rollbackRun(
              opContext, List.of(ownershipRow(rolledBack, run)), run, true);
      assertEquals(result.getRowsRolledBack().size(), 1);
      // Held back for the replay after the rollback, not discarded.
      assertEquals(
          result.getDroppedSideEffects().stream().map(MCPItem::getUrn).collect(Collectors.toList()),
          List.of(target));
      sideEffects.verify(
          () -> AspectsBatch.applyPostMCPSideEffects(any(), any(), any()), atLeastOnce());
      verify(_mockProducer, never())
          .produceMetadataChangeProposal(any(), eq(target), any(MCPItem.class));

      _entityServiceImpl.deleteAspect(
          opContext, deleted.toString(), "ownership", Map.of(), true, false);
      verify(_mockProducer).produceMetadataChangeProposal(any(), eq(target), any(MCPItem.class));
    }
  }

  @Test
  public void testHeldBackRollbackSideEffectsReplayOnlyWhereTheTargetIsKept() {
    // After the rollback: a target it removed gets nothing. A patch to a target another writer
    // changed during the rollback is applied to the current value. A full write over that writer's
    // row is skipped, as it would undo that write. A full write to a target still the run's (the
    // rollback did not reach it) is applied.
    String run = "rb_replay-r1";
    String other = "rb_replay-other";
    Urn removed = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_rp_removed,PROD)");
    Urn changed = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_rp_changed,PROD)");
    Urn stillTheRuns =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_rp_still_the_runs,PROD)");
    ingestOwnership(changed, run, "urn:li:corpuser:alice");
    ingestOwnership(changed, other, "urn:li:corpuser:alice", "urn:li:corpuser:bob");
    ingestOwnership(stillTheRuns, run, "urn:li:corpuser:alice");
    MCPItem patchToRemoved = ownershipPatch(removed);
    MCPItem patchToChanged = ownershipPatch(changed);
    MCPItem fullWriteToChanged = clearOwnershipWrite(changed);
    MCPItem fullWriteToStillTheRuns = clearOwnershipWrite(stillTheRuns);
    EntityServiceImpl entityService = spy(_entityServiceImpl);
    doNothing().when(entityService).applyPostCommitMcpSideEffects(any(), any(), anyBoolean());

    entityService.applyDroppedRollbackSideEffects(
        opContext,
        run,
        List.of(patchToRemoved, patchToChanged, fullWriteToChanged, fullWriteToStillTheRuns));

    verify(entityService)
        .applyPostCommitMcpSideEffects(
            any(), eq(List.of(patchToChanged, fullWriteToStillTheRuns)), eq(false));
  }

  @Test
  public void testHeldBackRollbackSideEffectsAreNotReplayedWhenTheTargetsCannotBeRead() {
    // A replayed write to a target the rollback removed could create its entity again, so a failed
    // read replays nothing.
    Urn target = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_rp_unread,PROD)");
    EbeanAspectDao aspectDao = spy(_aspectDao);
    doThrow(new IllegalStateException("read failed"))
        .when(aspectDao)
        .getLatestAspects(any(), any(), anyBoolean());
    EntityServiceImpl entityService = spy(entityServiceOn(aspectDao));

    entityService.applyDroppedRollbackSideEffects(
        opContext, "rb_replay_unread-r1", List.of(ownershipPatch(target)));

    verify(entityService, never()).applyPostCommitMcpSideEffects(any(), any(), anyBoolean());
  }

  @Test
  public void testRollbackRestoringAnEarlierVersionKeepsItsSideEffectWrites() {
    // The rolled-back row has an earlier version by another run, so the rollback restores it. Its
    // side effects run as for any other write, even one to an aspect the run wrote all of.
    String run = "rb_side_effects_restore-r1";
    String other = "rb_side_effects_restore-other";
    Urn restored =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_ser_restored,PROD)");
    Urn target = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_ser_target,PROD)");
    ingestOwnership(restored, other, "urn:li:corpuser:alice");
    ingestOwnership(restored, run, "urn:li:corpuser:alice", "urn:li:corpuser:bob");
    ingestOwnership(target, run, "urn:li:corpuser:alice");
    reset(_mockProducer);

    try (MockedStatic<AspectsBatch> sideEffects = sideEffectsWritingTo(target)) {
      RollbackRunResult result =
          _entityServiceImpl.rollbackRun(
              opContext, List.of(ownershipRow(restored, run)), run, true);

      assertEquals(result.getRowsRolledBack().size(), 1);
      verify(_mockProducer, atLeastOnce())
          .produceMetadataChangeProposal(any(), eq(target), any(MCPItem.class));
    }
  }

  @Test
  public void testRollbackKeepsSideEffectWritesWhenTheTargetHistoryCannotBeRead() {
    // If the filter cannot read the target's history, the rollback still completes and the write
    // is kept, as it was before the filter existed.
    String run = "rb_side_effects_fail_open-r1";
    Urn rolledBack =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_sefo_rolled_back,PROD)");
    Urn target = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_sefo_target,PROD)");
    ingestOwnership(rolledBack, run, "urn:li:corpuser:alice");
    ingestOwnership(target, run, "urn:li:corpuser:alice");
    ingestOwnership(target, run, "urn:li:corpuser:alice", "urn:li:corpuser:bob");
    EntityAspectIdentifier targetHistory =
        new EntityAspectIdentifier(target.toString(), "ownership", 1L);
    EbeanAspectDao aspectDao = spy(_aspectDao);
    doAnswer(
            invocation -> {
              Set<EntityAspectIdentifier> keys = invocation.getArgument(1);
              if (keys.contains(targetHistory)) {
                throw new IllegalStateException("history read failed");
              }
              return invocation.callRealMethod();
            })
        .when(aspectDao)
        .batchGet(any(), any(), anyBoolean());
    EntityServiceImpl entityService = entityServiceOn(aspectDao);
    reset(_mockProducer);

    try (MockedStatic<AspectsBatch> sideEffects = sideEffectsWritingTo(target)) {
      RollbackRunResult result =
          entityService.rollbackRun(opContext, List.of(ownershipRow(rolledBack, run)), run, true);

      assertEquals(result.getRowsRolledBack().size(), 1);
      verify(_mockProducer, atLeastOnce())
          .produceMetadataChangeProposal(any(), eq(target), any(MCPItem.class));
    }
  }

  @Test
  public void testRollbackSideEffectsKeepWritesWhenTheVersionRangeIsEmpty() {
    // As the rollback's own guard: a target whose version range can't be read is not shown to be
    // the run's alone, so its write is kept.
    String run = "rb_side_effects_range-r1";
    Urn target =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_serange_target,PROD)");
    ingestOwnership(target, run, "urn:li:corpuser:alice");
    EbeanAspectDao aspectDao = spy(_aspectDao);
    doReturn(Pair.of(-1L, -1L))
        .when(aspectDao)
        .getVersionRange(any(), eq(target.toString()), eq("ownership"));
    EntityServiceImpl entityService = entityServiceOn(aspectDao);

    List<Urn> kept =
        entityService
            .withoutWritesToRunOwnedAspects(opContext, List.of(clearOwnershipWrite(target)), run)
            .stream()
            .map(MCPItem::getUrn)
            .collect(Collectors.toList());

    assertEquals(kept, List.of(target));
  }

  @Test
  public void testRollbackSideEffectsReadHistoryInChunks() {
    // More history keys than one query takes are read in chunks, and every chunk counts: the
    // restored target's other-run version must still be found. The widened version ranges are
    // mostly gaps, which are skipped as the rollback skips them.
    String run = "rb_side_effects_chunks-r1";
    String other = "rb_side_effects_chunks-other";
    Urn owned = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_sechunk_owned,PROD)");
    Urn restored =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_sechunk_restored,PROD)");
    ingestOwnership(owned, run, "urn:li:corpuser:alice");
    ingestOwnership(owned, run, "urn:li:corpuser:alice", "urn:li:corpuser:bob");
    ingestOwnership(restored, other, "urn:li:corpuser:alice");
    ingestOwnership(restored, run, "urn:li:corpuser:alice", "urn:li:corpuser:bob");
    long maxVersion = EntityServiceImpl.MAX_KEYS_PER_QUERY - 100L;
    EbeanAspectDao aspectDao = spy(_aspectDao);
    doReturn(Pair.of(0L, maxVersion))
        .when(aspectDao)
        .getVersionRange(any(), anyString(), eq("ownership"));
    List<Integer> historyReadSizes = new ArrayList<>();
    doAnswer(
            invocation -> {
              Set<EntityAspectIdentifier> keys = invocation.getArgument(1);
              if (keys.stream().anyMatch(key -> key.getVersion() > 0)) {
                historyReadSizes.add(keys.size());
              }
              return invocation.callRealMethod();
            })
        .when(aspectDao)
        .batchGet(any(), any(), anyBoolean());
    EntityServiceImpl entityService = entityServiceOn(aspectDao);

    List<Urn> kept =
        entityService
            .withoutWritesToRunOwnedAspects(
                opContext, List.of(clearOwnershipWrite(owned), clearOwnershipWrite(restored)), run)
            .stream()
            .map(MCPItem::getUrn)
            .collect(Collectors.toList());

    assertEquals(kept, List.of(restored));
    assertEquals(historyReadSizes.stream().mapToInt(Integer::intValue).sum(), 2 * maxVersion);
    assertTrue(historyReadSizes.size() > 1);
    assertTrue(
        historyReadSizes.stream().allMatch(size -> size <= EntityServiceImpl.MAX_KEYS_PER_QUERY));
  }

  @Test
  public void testSoftRollbackKeepsSideEffectWritesToRunOwnedAspects() {
    // A soft rollback lists only rows of entities that are not soft-deleted, so it may never
    // remove the target; the cleanup write must still be sent.
    String run = "rb_side_effects_soft-r1";
    Urn rolledBack =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_sesoft_rolled_back,PROD)");
    Urn target = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_sesoft_target,PROD)");
    ingestOwnership(rolledBack, run, "urn:li:corpuser:alice");
    ingestOwnership(target, run, "urn:li:corpuser:alice");
    reset(_mockProducer);

    try (MockedStatic<AspectsBatch> sideEffects = sideEffectsWritingTo(target)) {
      RollbackRunResult result =
          _entityServiceImpl.rollbackRun(
              opContext, List.of(ownershipRow(rolledBack, run)), run, false);

      assertEquals(result.getRowsRolledBack().size(), 1);
      verify(_mockProducer, atLeastOnce())
          .produceMetadataChangeProposal(any(), eq(target), any(MCPItem.class));
    }
  }

  @Test
  public void testRollbackSideEffectsStopReadingHistoryAtAnotherWritersVersion() {
    // As the rollback's walk, the history check stops at the newest version by another writer:
    // only the first page is read, though the range reaches much further down.
    String run = "rb_side_effects_stop-r1";
    String other = "rb_side_effects_stop-other";
    Urn target = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rb_sestop_target,PROD)");
    ingestOwnership(target, other, "urn:li:corpuser:alice");
    ingestOwnership(target, run, "urn:li:corpuser:alice", "urn:li:corpuser:bob");
    long maxVersion = 10L * EntityServiceImpl.HISTORY_PAGE_SIZE;
    EntityAspectIdentifier foreignKey =
        new EntityAspectIdentifier(target.toString(), "ownership", maxVersion - 1);
    EntityAspectIdentifier realForeign =
        new EntityAspectIdentifier(target.toString(), "ownership", 1L);
    EbeanAspectDao aspectDao = spy(_aspectDao);
    doReturn(Pair.of(0L, maxVersion))
        .when(aspectDao)
        .getVersionRange(any(), eq(target.toString()), eq("ownership"));
    List<EntityAspectIdentifier> historyKeysRead = new ArrayList<>();
    doAnswer(
            invocation -> {
              Set<EntityAspectIdentifier> keys = invocation.getArgument(1);
              @SuppressWarnings("unchecked")
              Map<EntityAspectIdentifier, EntityAspect> found =
                  new HashMap<>(
                      (Map<EntityAspectIdentifier, EntityAspect>) invocation.callRealMethod());
              if (keys.contains(foreignKey)) {
                historyKeysRead.addAll(keys);
                found.putAll(
                    _aspectDao.batchGet(opContext, Set.of(realForeign), false).entrySet().stream()
                        .collect(Collectors.toMap(e -> foreignKey, Map.Entry::getValue)));
              } else if (keys.stream().anyMatch(key -> key.getVersion() > 0)) {
                historyKeysRead.addAll(keys);
              }
              return found;
            })
        .when(aspectDao)
        .batchGet(any(), any(), anyBoolean());
    EntityServiceImpl entityService = entityServiceOn(aspectDao);

    List<Urn> kept =
        entityService
            .withoutWritesToRunOwnedAspects(opContext, List.of(clearOwnershipWrite(target)), run)
            .stream()
            .map(MCPItem::getUrn)
            .collect(Collectors.toList());

    assertEquals(kept, List.of(target));
    assertEquals(historyKeysRead.size(), EntityServiceImpl.HISTORY_PAGE_SIZE);
  }

  /** Every post-commit side effect run yields one write to {@code target}'s ownership. */
  private static MCPItem ownershipPatch(Urn urn) {
    MCPItem patch = mock(MCPItem.class);
    when(patch.getUrn()).thenReturn(urn);
    when(patch.getAspectName()).thenReturn("ownership");
    when(patch.getChangeType()).thenReturn(ChangeType.PATCH);
    return patch;
  }

  private MockedStatic<AspectsBatch> sideEffectsWritingTo(Urn target) {
    return Mockito.mockStatic(
        AspectsBatch.class,
        invocation ->
            "applyPostMCPSideEffects".equals(invocation.getMethod().getName())
                ? Stream.of(clearOwnershipWrite(target))
                : invocation.callRealMethod());
  }

  private EntityServiceImpl entityServiceOn(EbeanAspectDao aspectDao) {
    EntityServiceImpl entityService =
        new EntityServiceImpl(
            aspectDao,
            _mockProducer,
            new PreProcessHooks(),
            new EntityServiceConfiguration().setAlwaysEmitChangeLog(false).setEnableBrowseV2(true),
            metricUtils);
    entityService.setUpdateIndicesService(_mockUpdateIndicesService);
    return entityService;
  }

  private static AspectRowSummary ownershipRow(Urn urn, String runId) {
    return new AspectRowSummary().setRunId(runId).setUrn(urn.toString()).setAspectName("ownership");
  }

  private MCPItem clearOwnershipWrite(Urn urn) {
    return ChangeItemImpl.builder()
        .urn(urn)
        .aspectName("ownership")
        .recordTemplate(
            new Ownership().setOwners(new OwnerArray()).setLastModified(TEST_AUDIT_STAMP))
        .auditStamp(TEST_AUDIT_STAMP)
        .build(opContext.getAspectRetriever());
  }

  private void ingestOwnership(Urn dataset, String runId, String... owners) {
    OwnerArray ownerArray = new OwnerArray();
    for (String owner : owners) {
      ownerArray.add(new Owner().setOwner(UrnUtils.getUrn(owner)).setType(OwnershipType.DATAOWNER));
    }
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(
                List.of(
                    ChangeItemImpl.builder()
                        .urn(dataset)
                        .aspectName("ownership")
                        .recordTemplate(
                            new Ownership().setOwners(ownerArray).setLastModified(TEST_AUDIT_STAMP))
                        .systemMetadata(
                            AspectGenerationUtils.createSystemMetadata(1625792689, runId))
                        .auditStamp(TEST_AUDIT_STAMP)
                        .build(opContext.getAspectRetriever())))
            .build(opContext),
        true,
        true);
  }
}
