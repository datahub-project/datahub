package com.linkedin.datahub.upgrade.loadindices;

import static org.mockito.Mockito.*;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeReport;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.ebean.PassThroughScopedTransactionFactory;
import com.linkedin.metadata.entity.ebean.PlainAspectTableResolver;
import com.linkedin.metadata.entity.restoreindices.RestoreIndicesArgs;
import com.linkedin.metadata.entity.storage.PrimaryStorageResolver;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.SearchableFieldSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.BackfillHeaders;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.upgrade.DataHubUpgradeState;
import io.datahubproject.metadata.context.ActorContext;
import io.datahubproject.metadata.context.OperationContext;
import io.ebean.Database;
import io.ebean.annotation.TxIsolation;
import java.io.IOException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class LoadIndicesStepTest {

  private LoadIndicesStep loadIndicesStep;
  private AspectIndexLoader loader;
  private Database database;
  @Mock private UpdateIndicesService mockUpdateIndicesService;
  @Mock private LoadIndicesIndexManager mockIndexManager;
  @Mock private UpgradeContext mockUpgradeContext;
  @Mock private UpgradeReport mockUpgradeReport;
  @Mock private OperationContext mockOperationContext;
  @Mock private EntityRegistry mockEntityRegistry;
  @Mock private ActorContext mockActorContext;

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @BeforeMethod
  public void setup() {
    MockitoAnnotations.openMocks(this);

    // Create a real H2 in-memory database for testing with a unique name to avoid conflicts
    String instanceId = "loadindices_" + UUID.randomUUID().toString().replace("-", "");
    String serverName = "loadindices_test_" + UUID.randomUUID().toString().replace("-", "");
    database = EbeanTestUtils.createNamedTestServer(instanceId, serverName);

    // Setup test database with some sample data
    setupTestDatabase();

    loader = new AspectIndexLoader(aspectDao(database), mockUpdateIndicesService);
    loadIndicesStep = new LoadIndicesStep(loader, mockUpdateIndicesService, mockIndexManager);

    when(mockUpgradeContext.report()).thenReturn(mockUpgradeReport);
    when(mockUpgradeContext.opContext()).thenReturn(mockOperationContext);
    when(mockOperationContext.getEntityRegistry()).thenReturn(mockEntityRegistry);
    when(mockOperationContext.getActorContext()).thenReturn(mockActorContext);
    EntitySpec defaultEntitySpec = mock(EntitySpec.class);
    AspectSpec containerAspectSpec = mock(AspectSpec.class);
    AspectSpec ownershipAspectSpec = mock(AspectSpec.class);
    when(mockEntityRegistry.getEntitySpec("dataset")).thenReturn(defaultEntitySpec);
    // Dataset urns nest a dataPlatform urn in their key, which rows are checked against.
    when(mockEntityRegistry.getEntitySpec("dataPlatform")).thenReturn(mock(EntitySpec.class));
    when(mockEntityRegistry.findEntitySpec(any())).thenCallRealMethod();
    when(mockEntityRegistry.findAspectSpec(any(), any())).thenCallRealMethod();
    when(defaultEntitySpec.getAspectSpec("container")).thenReturn(containerAspectSpec);
    when(defaultEntitySpec.getAspectSpec("ownership")).thenReturn(ownershipAspectSpec);
    when(containerAspectSpec.getDataTemplateClass())
        .thenReturn((Class) com.linkedin.container.Container.class);
    when(ownershipAspectSpec.getDataTemplateClass())
        .thenReturn((Class) com.linkedin.common.Ownership.class);

    stubUnconvertibleAspect("invalidAspect");

    // Mock authentication context
    com.datahub.authentication.Authentication mockAuth =
        mock(com.datahub.authentication.Authentication.class);
    com.datahub.authentication.Actor mockActor = mock(com.datahub.authentication.Actor.class);
    when(mockActorContext.getAuthentication()).thenReturn(mockAuth);
    when(mockAuth.getActor()).thenReturn(mockActor);
    when(mockActor.toUrnStr()).thenReturn("urn:li:corpuser:testUser");
  }

  /** The loader reads through a real DAO over the test database, as the Spring bean does. */
  private static EbeanAspectDao aspectDao(Database database) {
    EbeanAspectDao aspectDao =
        new EbeanAspectDao(
            PrimaryStorageResolver.forSingleEbeanDatabase(database),
            EbeanConfiguration.testDefault,
            null,
            Collections.emptyList(),
            null,
            new PlainAspectTableResolver(),
            new PassThroughScopedTransactionFactory(database));
    aspectDao.setConnectionValidated(true);
    return aspectDao;
  }

  @AfterMethod
  public void cleanup() {
    UnknownDataHandlingsForTests.reset();
    if (database != null) {
      database.shutdown();
    }
  }

  private void setupTestDatabase() {
    // Insert a few test rows to simulate real data
    insertTestRow("urn:li:dataset:(urn:li:dataPlatform:hdfs,SampleDataset1,PROD)", "container");
    insertTestRow("urn:li:dataset:(urn:li:dataPlatform:hdfs,SampleDataset2,PROD)", "container");
    insertTestRow("urn:li:dataset:(urn:li:dataPlatform:hdfs,SampleDataset3,PROD)", "ownership");
  }

  private void insertTestRow(String urn, String aspect) {
    insertRow(urn, aspect, "{}", "testUser");
  }

  private void insertContainerRow(String urn) {
    insertRow(
        urn, "container", "{\"container\":{\"urn\":\"" + urn + "\"}}", "urn:li:corpuser:testUser");
  }

  private void insertRow(String urn, String aspect, String metadata, String createdBy) {
    EbeanAspectV2 aspectV2 = new EbeanAspectV2();
    aspectV2.setUrn(urn);
    aspectV2.setAspect(aspect);
    aspectV2.setVersion(0);
    aspectV2.setMetadata(metadata);
    aspectV2.setCreatedOn(Timestamp.from(Instant.now().truncatedTo(ChronoUnit.MILLIS)));
    aspectV2.setCreatedBy(createdBy);
    database.save(aspectV2);
  }

  private static LoadIndicesArgs loadArgs(int batchSize, int limit, String... aspectNames) {
    LoadIndicesArgs args = new LoadIndicesArgs();
    args.batchSize = batchSize;
    args.limit = limit;
    args.aspectNames = List.of(aspectNames);
    return args;
  }

  private LoadIndicesResult load(LoadIndicesArgs args) {
    return load(args, msg -> null);
  }

  private LoadIndicesResult load(LoadIndicesArgs args, Function<String, Void> report) {
    return loader.load(
        mockOperationContext, args, report, null, mockUpdateIndicesService::handleChangeEvents);
  }

  private void assertLoadDrains(LoadIndicesArgs args) {
    assertNotNull(load(args));
    verify(mockUpdateIndicesService, atLeastOnce()).flushAndWait();
  }

  private static Function<String, Void> collectInto(List<String> messages) {
    return msg -> {
      messages.add(msg);
      return null;
    };
  }

  private void stubParsedArgs(String limit, String aspectNames) {
    when(mockUpgradeContext.parsedArgs())
        .thenReturn(
            Map.of(
                LoadIndices.LIMIT_ARG_NAME,
                Optional.of(limit),
                LoadIndices.ASPECT_NAMES_ARG_NAME,
                Optional.of(aspectNames)));
  }

  private static void failRowClassification() {
    UnknownDataHandling failingClassification = mock(UnknownDataHandling.class);
    when(failingClassification.admitUrn(any(), any(), any(), any(), any()))
        .thenThrow(new IllegalStateException("cannot classify"));
    UnknownDataHandlingsForTests.use(failingClassification);
  }

  // The reflective calls below let InvocationTargetException through: tests inspect its cause.

  private LoadIndicesArgs getArgs() throws Exception {
    var method = LoadIndicesStep.class.getDeclaredMethod("getArgs", UpgradeContext.class);
    method.setAccessible(true);
    return (LoadIndicesArgs) method.invoke(loadIndicesStep, mockUpgradeContext);
  }

  @SuppressWarnings("unchecked")
  private Set<String> getDefaultAspectNames(OperationContext opContext) throws Exception {
    var method =
        AspectIndexLoader.class.getDeclaredMethod("getDefaultAspectNames", OperationContext.class);
    method.setAccessible(true);
    return (Set<String>) method.invoke(loader, opContext);
  }

  private RestoreIndicesArgs convertToRestoreIndicesArgs(LoadIndicesArgs args) throws Exception {
    var method =
        AspectIndexLoader.class.getDeclaredMethod(
            "convertToRestoreIndicesArgs", LoadIndicesArgs.class, int.class);
    method.setAccessible(true);
    return (RestoreIndicesArgs) method.invoke(loader, args, 1000);
  }

  private MetadataChangeLog convertToBaselineChangeLog(EbeanAspectV2 aspect) throws Exception {
    var method =
        AspectIndexLoader.class.getDeclaredMethod(
            "convertToMetadataChangeLog",
            OperationContext.class,
            EbeanAspectV2.class,
            LoadIndicesArgs.class,
            boolean.class);
    method.setAccessible(true);
    LoadIndicesArgs args = new LoadIndicesArgs();
    args.v3BackfillMode = BackfillHeaders.MODE_BASELINE;
    return (MetadataChangeLog) method.invoke(loader, mockOperationContext, aspect, args, false);
  }

  private void writeBatchWithRetry(List<MetadataChangeLog> batch) throws Exception {
    var method =
        AspectIndexLoader.class.getDeclaredMethod(
            "writeBatchWithRetry",
            OperationContext.class,
            List.class,
            Function.class,
            AspectIndexLoader.BatchWriter.class,
            int.class);
    method.setAccessible(true);
    method.invoke(
        loader,
        mockOperationContext,
        batch,
        (Function<String, Void>) msg -> null,
        (AspectIndexLoader.BatchWriter) mockUpdateIndicesService::handleChangeEvents,
        0);
  }

  private static List<MetadataChangeLog> mockBatch(int size) {
    return Stream.generate(() -> mock(MetadataChangeLog.class))
        .limit(size)
        .collect(Collectors.toCollection(ArrayList::new));
  }

  private static EbeanAspectV2 containerAspect() {
    EbeanAspectV2 aspect = new EbeanAspectV2();
    aspect.setKey(
        new EbeanAspectV2.PrimaryKey(
            "urn:li:dataset:(urn:li:dataPlatform:hdfs,SampleDataset,PROD)", "container", 0));
    aspect.setMetadata("{\"container\":{\"urn\":\"urn:li:container:test\"}}");
    aspect.setCreatedOn(Timestamp.from(Instant.now()));
    aspect.setCreatedBy("testUser");
    return aspect;
  }

  private void stubDatasetWithOnlyContainer() {
    EntitySpec entitySpec = mock(EntitySpec.class);
    AspectSpec aspectSpec = mock(AspectSpec.class);
    when(entitySpec.getAspectSpec("container")).thenReturn(aspectSpec);
    when(aspectSpec.getDataTemplateClass())
        .thenReturn((Class) com.linkedin.container.Container.class);
    when(mockEntityRegistry.getEntitySpec("dataset")).thenReturn(entitySpec);
  }

  private static void assertRestatesDatasetContainer(MetadataChangeLog event) {
    assertNotNull(event);
    assertEquals(event.getEntityType(), "dataset");
    assertEquals(event.getChangeType(), ChangeType.RESTATE);
    assertEquals(event.getAspectName(), "container");
  }

  private static final String PAGED_URN_PREFIX = "urn:li:dataset:(urn:li:dataPlatform:paged,";

  private void seedPagedEntities(int count) {
    for (int i = 0; i < count; i++) {
      String urn = PAGED_URN_PREFIX + "entity" + i + ",PROD)";
      insertTestRow(urn, "container");
      insertTestRow(urn, "ownership");
    }
  }

  private static LoadIndicesArgs pagedArgs(int batchSize, int limit) {
    LoadIndicesArgs args = new LoadIndicesArgs();
    args.batchSize = batchSize;
    args.limit = limit;
    args.urnLike = PAGED_URN_PREFIX + "%";
    return args;
  }

  private List<List<MetadataChangeLog>> loadPaged(LoadIndicesArgs args) {
    List<List<MetadataChangeLog>> batches = new ArrayList<>();
    loader.load(
        mockOperationContext,
        args,
        msg -> null,
        null,
        (opContext, batch) -> batches.add(new ArrayList<>(batch)));
    return batches;
  }

  private static boolean stampedComplete(MetadataChangeLog event) {
    return event.getHeaders() != null
        && Boolean.parseBoolean(
            event.getHeaders().get(BackfillHeaders.COMPLETE_ENTITY_HEADER_NAME));
  }

  @Test
  public void testPagesHoldWholeEntitiesAndStampThemComplete() {
    seedPagedEntities(3);
    LoadIndicesArgs args = pagedArgs(3, Integer.MAX_VALUE);

    List<List<MetadataChangeLog>> batches = loadPaged(args);

    // A three-row page cuts the second entity in half; the loader completes it, so the first page
    // holds two whole entities and the second page the third.
    assertEquals(batches.size(), 2);
    assertEquals(batches.get(0).size(), 4);
    assertEquals(batches.get(1).size(), 2);
    for (List<MetadataChangeLog> batch : batches) {
      Map<String, Long> aspectsPerUrn =
          batch.stream()
              .collect(
                  Collectors.groupingBy(e -> e.getEntityUrn().toString(), Collectors.counting()));
      assertTrue(
          aspectsPerUrn.values().stream().allMatch(n -> n == 2L),
          "every entity in a page is whole: " + aspectsPerUrn);
      assertTrue(batch.stream().allMatch(LoadIndicesStepTest::stampedComplete));
    }
  }

  @Test
  public void testResumeFromACheckpointReReadsTheCheckpointedEntityWhole() {
    seedPagedEntities(3);
    LoadIndicesArgs args = pagedArgs(100, Integer.MAX_VALUE);
    // A checkpoint names the last entity written; the resume starts at its first row so a
    // partially written entity is rewritten whole, and nothing before it is read again.
    args.lastUrn = PAGED_URN_PREFIX + "entity1,PROD)";

    List<List<MetadataChangeLog>> batches = loadPaged(args);

    assertEquals(batches.size(), 1);
    List<String> urns =
        batches.get(0).stream()
            .map(e -> e.getEntityUrn().toString())
            .distinct()
            .collect(Collectors.toList());
    assertEquals(
        urns, List.of(PAGED_URN_PREFIX + "entity1,PROD)", PAGED_URN_PREFIX + "entity2,PROD)"));
    assertEquals(batches.get(0).size(), 4);
    assertTrue(batches.get(0).stream().allMatch(LoadIndicesStepTest::stampedComplete));
  }

  @Test
  public void testAspectFilterLeavesEntitiesUnstamped() {
    seedPagedEntities(2);
    LoadIndicesArgs args = loadArgs(100, Integer.MAX_VALUE, "container");
    args.urnLike = PAGED_URN_PREFIX + "%";

    List<List<MetadataChangeLog>> batches = loadPaged(args);

    assertEquals(batches.size(), 1);
    assertEquals(batches.get(0).size(), 2);
    assertTrue(batches.get(0).stream().noneMatch(LoadIndicesStepTest::stampedComplete));
  }

  @Test
  public void testRowLimitDoesNotCompleteTheTruncatedEntity() {
    seedPagedEntities(2);
    LoadIndicesArgs args = pagedArgs(100, 1);

    List<List<MetadataChangeLog>> batches = loadPaged(args);

    // The row cap, not the page size, cut this page: the cap is honoured and the half-read entity
    // is left for hydration rather than stamped complete.
    assertEquals(batches.size(), 1);
    assertEquals(batches.get(0).size(), 1);
    assertFalse(stampedComplete(batches.get(0).get(0)));
  }

  @Test
  public void testId() {
    assertEquals(loadIndicesStep.id(), "LoadIndicesStep");
  }

  @Test
  public void testRetryCount() {
    assertEquals(loadIndicesStep.retryCount(), 0);
  }

  @Test
  public void testExecutableSuccess() throws IOException {
    var executable = loadIndicesStep.executable();
    assertNotNull(executable);
    stubParsedArgs("0", "nonexistent");

    // Mock successful index manager operations
    doNothing().when(mockIndexManager).optimizeForBulkOperations(any(OperationContext.class));
    when(mockIndexManager.isSettingsOptimized()).thenReturn(true);
    doNothing().when(mockIndexManager).restoreFromConfiguration(any(OperationContext.class));

    // Execute the step
    UpgradeStepResult result = executable.apply(mockUpgradeContext);

    assertNotNull(result);
    assertEquals(result.stepId(), "LoadIndicesStep");
    assertTrue(result.result() == DataHubUpgradeState.SUCCEEDED);

    // Verify index manager was called
    verify(mockIndexManager, times(1)).optimizeForBulkOperations(any(OperationContext.class));
    verify(mockIndexManager, times(1)).restoreFromConfiguration(any(OperationContext.class));
  }

  @Test
  public void testExecutableFailsOnFlushException() {
    doThrow(new RuntimeException("flush failed")).when(mockUpdateIndicesService).flushAndWait();

    assertExecutableFailsAfterDrain();
  }

  @Test
  public void testExecutableDrainsAfterExhaustedWriteFailure() throws IOException {
    stubParsedArgs("1", "container");
    doThrow(new RuntimeException("write failed"))
        .when(mockUpdateIndicesService)
        .handleChangeEvents(any(), any());
    when(mockIndexManager.isSettingsOptimized()).thenReturn(true);

    UpgradeStepResult result = loadIndicesStep.executable().apply(mockUpgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    verify(mockUpdateIndicesService, times(4)).handleChangeEvents(any(), any());
    var ordered = inOrder(mockUpdateIndicesService, mockIndexManager);
    ordered.verify(mockUpdateIndicesService).flushAndWait();
    ordered.verify(mockIndexManager).restoreFromConfiguration(any());
  }

  private void assertExecutableFailsAfterDrain() {
    stubParsedArgs("0", "nonexistent");

    UpgradeStepResult result = loadIndicesStep.executable().apply(mockUpgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    verify(mockUpdateIndicesService).flushAndWait();
  }

  @Test
  public void testExecutableWithIndexManagerDisableFailure() throws IOException {
    var executable = loadIndicesStep.executable();
    assertNotNull(executable);

    // Mock index manager disable failure
    doThrow(new IOException("Failed to optimize settings"))
        .when(mockIndexManager)
        .optimizeForBulkOperations(any(OperationContext.class));

    // Execute the step
    UpgradeStepResult result = executable.apply(mockUpgradeContext);

    assertNotNull(result);
    assertEquals(result.stepId(), "LoadIndicesStep");
    assertTrue(result.result() == DataHubUpgradeState.FAILED);

    // Verify index manager was called
    verify(mockIndexManager, times(1)).optimizeForBulkOperations(any(OperationContext.class));
    verify(mockIndexManager, never()).restoreFromConfiguration(any(OperationContext.class));
  }

  @Test
  public void testExecutableWithIndexManagerRestoreFailure() throws IOException {
    var executable = loadIndicesStep.executable();
    assertNotNull(executable);
    stubParsedArgs("0", "nonexistent");

    // Mock successful optimization but failed restore
    doNothing().when(mockIndexManager).optimizeForBulkOperations(any(OperationContext.class));
    when(mockIndexManager.isSettingsOptimized()).thenReturn(true);
    doThrow(new IOException("Failed to restore settings"))
        .when(mockIndexManager)
        .restoreFromConfiguration(any(OperationContext.class));

    // Execute the step
    UpgradeStepResult result = executable.apply(mockUpgradeContext);

    assertNotNull(result);
    assertEquals(result.stepId(), "LoadIndicesStep");
    // The step should still succeed even if restore fails, as it logs the error but doesn't fail
    // the step
    assertTrue(result.result() == DataHubUpgradeState.SUCCEEDED);

    // Verify index manager was called
    verify(mockIndexManager, times(1)).optimizeForBulkOperations(any(OperationContext.class));
    verify(mockIndexManager, times(1)).restoreFromConfiguration(any(OperationContext.class));
  }

  @Test
  public void testProcessAllDataDirectly() throws Exception {
    // Test the processAllDataDirectly method directly
    // This method processes data from the database and calls updateIndicesService

    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());

    // Create test args
    LoadIndicesArgs args = loadArgs(100, 10, "container", "ownership");

    // Call the method via reflection since it's private - it takes 3 parameters

    // This should complete successfully with our test data
    load(args);

    // The loader drains through the service once the run is over.
    verify(mockUpdateIndicesService, atLeastOnce()).flushAndWait();
  }

  @Test
  public void testProcessAllDataDirectlySkipsConversionErrorsWhenEnabled() throws Exception {
    // "status" resolves to a spec whose data-template class cannot be loaded, so
    // convertToMetadataChangeLog throws - a stand-in for a corrupt/unconvertible aspect.
    stubUnconvertibleAspect("status");
    insertTestRow("urn:li:dataset:(urn:li:dataPlatform:hdfs,SampleBadAspect,PROD)", "status");
    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());

    LoadIndicesArgs args = loadArgs(100, 10, "status");
    args.skipConversionErrors = true;

    LoadIndicesResult result = load(args);

    assertEquals(result.conversionErrorsSkipped, 1L);
  }

  @Test
  public void testProcessAllDataDirectlyFailsHardOnConversionErrorByDefault() throws Exception {
    stubUnconvertibleAspect("status");
    insertTestRow("urn:li:dataset:(urn:li:dataPlatform:hdfs,SampleBadAspect,PROD)", "status");

    LoadIndicesArgs args = loadArgs(100, 10, "status");
    // skipConversionErrors defaults to false - the run must fail loudly.

    try {
      load(args);
      fail("Expected conversion error to fail the run when skipConversionErrors is off");
    } catch (RuntimeException expected) {
    }
  }

  @Test
  public void testProcessAllDataDirectlySkipsARowThatCannotBeClassifiedWhenEnabled()
      throws Exception {
    // Classifying the row (known vs a newer version's) throws: skipConversionErrors keeps the run
    // going past it, as it does for a row that can't be converted.
    failRowClassification();
    insertTestRow("urn:li:dataset:(urn:li:dataPlatform:hdfs,UnclassifiableRow,PROD)", "status");

    LoadIndicesArgs args = loadArgs(100, 10, "status");
    args.skipConversionErrors = true;

    LoadIndicesResult result = load(args);

    assertEquals(result.conversionErrorsSkipped, 1L);
    assertEquals(result.unknownToRegistrySkipped, 0L);
  }

  @Test
  public void testProcessAllDataDirectlyFailsOnARowThatCannotBeClassifiedByDefault()
      throws Exception {
    failRowClassification();
    insertTestRow("urn:li:dataset:(urn:li:dataPlatform:hdfs,UnclassifiableRow,PROD)", "status");

    LoadIndicesArgs args = loadArgs(100, 10, "status");

    expectThrows(RuntimeException.class, () -> load(args));
  }

  @Test
  public void testGetArgsSkipConversionErrors() throws Exception {
    when(mockUpgradeContext.parsedArgs()).thenReturn(new HashMap<>());
    LoadIndicesArgs defaults = getArgs();
    assertFalse(defaults.skipConversionErrors);

    Map<String, Optional<String>> parsedArgs = new HashMap<>();
    parsedArgs.put(LoadIndices.SKIP_CONVERSION_ERRORS_ARG_NAME, Optional.of("true"));
    when(mockUpgradeContext.parsedArgs()).thenReturn(parsedArgs);
    LoadIndicesArgs enabled = getArgs();
    assertTrue(enabled.skipConversionErrors);
  }

  /**
   * Registers an aspect whose data-template class cannot be resolved, so conversion fails. An
   * aspect missing from the registry is skipped instead (rows written by a newer version).
   */
  private void stubUnconvertibleAspect(String aspectName) {
    AspectSpec aspectSpec = mock(AspectSpec.class);
    when(aspectSpec.getDataTemplateClass()).thenThrow(new IllegalStateException("unconvertible"));
    when(mockEntityRegistry.getEntitySpec("dataset").getAspectSpec(aspectName))
        .thenReturn(aspectSpec);
  }

  @Test
  public void testProcessAllDataDirectlySkipsRowsUnknownToRegistry() throws Exception {
    // Rows written by a newer version: an aspect unknown on a known entity type, and a shared
    // aspect name on an entity type this registry does not know. Neither may fail the run, even
    // with skipConversionErrors off.
    insertTestRow("urn:li:dataset:(urn:li:dataPlatform:hdfs,SampleFuture,PROD)", "futureAspect");
    insertTestRow("urn:li:futureEntity:fe1", "ownership");
    when(mockEntityRegistry.getEntitySpec("futureEntity"))
        .thenThrow(new IllegalArgumentException("Failed to find entity with name futureEntity"));
    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());

    LoadIndicesArgs args = loadArgs(100, 10, "container", "ownership", "futureAspect");

    LoadIndicesResult result = load(args);

    assertEquals(result.unknownToRegistrySkipped, 2L);
    assertEquals(result.conversionErrorsSkipped, 0L);
  }

  @Test
  public void testStrictHandlingDoesNotSkipRowsUnknownToRegistry() throws Exception {
    // Without tolerance an unknown aspect is not skipped up front; it fails conversion as before.
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    insertTestRow("urn:li:dataset:(urn:li:dataPlatform:hdfs,SampleFuture,PROD)", "futureAspect");
    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());

    LoadIndicesArgs args = loadArgs(100, 10, "futureAspect");
    args.skipConversionErrors = true;

    LoadIndicesResult result = load(args);

    assertEquals(result.unknownToRegistrySkipped, 0L);
    assertEquals(result.conversionErrorsSkipped, 1L);
  }

  @Test
  public void testGetDefaultAspectNames() throws Exception {
    // Test the getDefaultAspectNames method

    // Mock entity registry to return some entity specs
    Map<String, EntitySpec> entitySpecs = new HashMap<>();
    when(mockEntityRegistry.getEntitySpecs()).thenReturn(entitySpecs);

    Set<String> result = getDefaultAspectNames(mockOperationContext);

    assertNotNull(result);
    // Result should be empty since we have no entity specs
    assertTrue(result.isEmpty());
  }

  @Test(expectedExceptions = RuntimeException.class)
  public void testGetDefaultAspectNamesWithNullOperationContext() {
    // Test with null operation context - should throw NullPointerException wrapped in
    // RuntimeException
    try {
      getDefaultAspectNames(null);
      fail("Expected RuntimeException to be thrown");
    } catch (Exception e) {
      // The actual exception will be wrapped in InvocationTargetException
      if (e.getCause() instanceof RuntimeException) {
        throw (RuntimeException) e.getCause();
      }
      throw new RuntimeException(e);
    }
  }

  @Test(expectedExceptions = RuntimeException.class)
  public void testGetDefaultAspectNamesWithNullEntityRegistry() {
    // Test with null entity registry - should throw NullPointerException wrapped in
    // RuntimeException
    when(mockOperationContext.getEntityRegistry()).thenReturn(null);

    try {
      getDefaultAspectNames(mockOperationContext);
      fail("Expected RuntimeException to be thrown");
    } catch (Exception e) {
      // The actual exception will be wrapped in InvocationTargetException
      if (e.getCause() instanceof RuntimeException) {
        throw (RuntimeException) e.getCause();
      }
      throw new RuntimeException(e);
    }
  }

  @Test
  public void testContainsKey() throws Exception {
    // Test the containsKey method
    var method = LoadIndicesStep.class.getDeclaredMethod("containsKey", Map.class, String.class);
    method.setAccessible(true);

    Map<String, Optional<String>> testMap = new HashMap<>();
    testMap.put("key1", Optional.of("value1"));
    testMap.put("key2", Optional.of("value2"));
    testMap.put("key3", Optional.empty());

    // Test with existing key that has a value
    boolean result1 = (Boolean) method.invoke(loadIndicesStep, testMap, "key1");
    assertTrue(result1);

    // Test with existing key that has empty optional
    boolean result2 = (Boolean) method.invoke(loadIndicesStep, testMap, "key3");
    assertTrue(!result2);

    // Test with non-existing key
    boolean result3 = (Boolean) method.invoke(loadIndicesStep, testMap, "key4");
    assertTrue(!result3);

    // Test with null map - this should throw NullPointerException
    try {
      method.invoke(loadIndicesStep, null, "key1");
      fail("Expected NullPointerException for null map");
    } catch (Exception e) {
      assertTrue(e.getCause() instanceof NullPointerException);
    }
  }

  @Test
  public void testGetArgs() throws Exception {
    // Test the getArgs method

    // Test with empty parsed args
    Map<String, Optional<String>> parsedArgs = new HashMap<>();
    when(mockUpgradeContext.parsedArgs()).thenReturn(parsedArgs);

    LoadIndicesArgs result = getArgs();

    assertNotNull(result);
    assertEquals(result.batchSize, 10000); // Default batch size
    assertEquals(result.limit, Integer.MAX_VALUE); // Default limit
    assertEquals(result.v3BackfillMode, BackfillHeaders.MODE_BASELINE);
    assertEquals(result.txIsolation, TxIsolation.READ_UNCOMMITTED);
  }

  @Test
  public void testGetArgsWithAllArguments() throws Exception {
    // Test with all arguments provided
    Map<String, Optional<String>> parsedArgs = new HashMap<>();
    parsedArgs.put(LoadIndices.BATCH_SIZE_ARG_NAME, Optional.of("5000"));
    parsedArgs.put(LoadIndices.LIMIT_ARG_NAME, Optional.of("1000"));
    parsedArgs.put(LoadIndices.URN_LIKE_ARG_NAME, Optional.of("urn:li:dataset:%"));
    parsedArgs.put(LoadIndices.LE_PIT_EPOCH_MS_ARG_NAME, Optional.of("1640995200000"));
    parsedArgs.put(LoadIndices.GE_PIT_EPOCH_MS_ARG_NAME, Optional.of("1640908800000"));
    parsedArgs.put(LoadIndices.ASPECT_NAMES_ARG_NAME, Optional.of("container,ownership"));
    parsedArgs.put(LoadIndices.LAST_URN_ARG_NAME, Optional.of("urn:li:dataset:test"));
    parsedArgs.put(
        LoadIndices.V3_BACKFILL_MODE_ARG_NAME, Optional.of(BackfillHeaders.MODE_CATCH_UP));

    when(mockUpgradeContext.parsedArgs()).thenReturn(parsedArgs);

    LoadIndicesArgs result = getArgs();

    assertNotNull(result);
    assertEquals(result.batchSize, 5000);
    assertEquals(result.limit, 1000);
    assertEquals(result.urnLike, "urn:li:dataset:%");
    assertEquals(result.lePitEpochMs, Long.valueOf(1640995200000L));
    assertEquals(result.gePitEpochMs, Long.valueOf(1640908800000L));
    assertEquals(result.aspectNames, Arrays.asList("container", "ownership"));
    assertEquals(result.lastUrn, "urn:li:dataset:test");
    assertEquals(result.v3BackfillMode, BackfillHeaders.MODE_CATCH_UP);

    // Verify report messages were added
    verify(mockUpgradeReport, atLeastOnce()).addLine(anyString());
  }

  @Test
  public void testGetArgsRejectsInvalidV3BackfillMode() throws Exception {
    Map<String, Optional<String>> parsedArgs = new HashMap<>();
    parsedArgs.put(LoadIndices.V3_BACKFILL_MODE_ARG_NAME, Optional.of("invalid"));
    when(mockUpgradeContext.parsedArgs()).thenReturn(parsedArgs);

    try {
      getArgs();
      fail("Expected invalid v3BackfillMode to be rejected");
    } catch (Exception e) {
      assertTrue(e.getCause() instanceof IllegalArgumentException);
    }
  }

  @Test
  public void testGetArgsWithLimitMaxValue() throws Exception {
    Map<String, Optional<String>> parsedArgs = new HashMap<>();
    parsedArgs.put(LoadIndices.LIMIT_ARG_NAME, Optional.of(String.valueOf(Integer.MAX_VALUE)));
    when(mockUpgradeContext.parsedArgs()).thenReturn(parsedArgs);

    LoadIndicesArgs result = getArgs();

    assertEquals(result.limit, Integer.MAX_VALUE);
    verify(mockUpgradeReport).addLine("limit is not applied (processing all matching records)");
  }

  @Test
  public void testGetArgsWithDefaultAspectNames() throws Exception {
    // Mock entity registry with searchable aspects
    Map<String, EntitySpec> entitySpecs = new HashMap<>();
    EntitySpec mockEntitySpec = mock(EntitySpec.class);
    AspectSpec mockAspectSpec = mock(AspectSpec.class);

    when(mockEntitySpec.getAspectSpecs()).thenReturn(Arrays.asList(mockAspectSpec));
    when(mockAspectSpec.getSearchableFieldSpecs())
        .thenReturn(Arrays.asList()); // Empty list for simplicity
    when(mockAspectSpec.getName()).thenReturn("container");
    when(mockEntitySpec.getKeyAspectName()).thenReturn("datasetKey");

    entitySpecs.put("dataset", mockEntitySpec);
    when(mockEntityRegistry.getEntitySpecs()).thenReturn(entitySpecs);

    Map<String, Optional<String>> parsedArgs = new HashMap<>();
    when(mockUpgradeContext.parsedArgs()).thenReturn(parsedArgs);

    LoadIndicesArgs result = getArgs();

    assertNotNull(result.aspectNames);
    // Since we have no searchable aspects, the result should be empty
    assertTrue(result.aspectNames.isEmpty());
  }

  @Test
  public void testGetBatchSize() throws Exception {
    var method = LoadIndicesStep.class.getDeclaredMethod("getBatchSize", Map.class);
    method.setAccessible(true);

    Map<String, Optional<String>> parsedArgs = new HashMap<>();
    parsedArgs.put(LoadIndices.BATCH_SIZE_ARG_NAME, Optional.of("5000"));

    int result = (Integer) method.invoke(loadIndicesStep, parsedArgs);
    assertEquals(result, 5000);

    // Test with empty args (should return default)
    Map<String, Optional<String>> emptyArgs = new HashMap<>();
    int defaultResult = (Integer) method.invoke(loadIndicesStep, emptyArgs);
    assertEquals(defaultResult, 10000);
  }

  @Test
  public void testGetLimit() throws Exception {
    var method = LoadIndicesStep.class.getDeclaredMethod("getLimit", Map.class);
    method.setAccessible(true);

    Map<String, Optional<String>> parsedArgs = new HashMap<>();
    parsedArgs.put(LoadIndices.LIMIT_ARG_NAME, Optional.of("1000"));

    int result = (Integer) method.invoke(loadIndicesStep, parsedArgs);
    assertEquals(result, 1000);

    // Test with empty args (should return default)
    Map<String, Optional<String>> emptyArgs = new HashMap<>();
    int defaultResult = (Integer) method.invoke(loadIndicesStep, emptyArgs);
    assertEquals(defaultResult, Integer.MAX_VALUE);
  }

  @Test
  public void testGetInt() throws Exception {
    var method =
        LoadIndicesStep.class.getDeclaredMethod("getInt", Map.class, int.class, String.class);
    method.setAccessible(true);

    Map<String, Optional<String>> parsedArgs = new HashMap<>();
    parsedArgs.put("testKey", Optional.of("42"));

    int result = (Integer) method.invoke(loadIndicesStep, parsedArgs, 10, "testKey");
    assertEquals(result, 42);

    // Test with missing key (should return default)
    int defaultResult = (Integer) method.invoke(loadIndicesStep, parsedArgs, 10, "missingKey");
    assertEquals(defaultResult, 10);
  }

  @Test
  public void testConvertToRestoreIndicesArgs() throws Exception {
    LoadIndicesArgs args = new LoadIndicesArgs();
    args.aspectNames = Arrays.asList("container", "ownership");
    args.urnLike = "urn:li:dataset:%";
    args.gePitEpochMs = 1640908800000L;
    args.lePitEpochMs = 1640995200000L;

    RestoreIndicesArgs result = convertToRestoreIndicesArgs(args);

    assertNotNull(result);
    assertEquals(result.aspectNames, Arrays.asList("container", "ownership"));
    assertEquals(result.urnLike, "urn:li:dataset:%");
    assertEquals(result.gePitEpochMs, Long.valueOf(1640908800000L));
    assertEquals(result.lePitEpochMs, Long.valueOf(1640995200000L));
    assertEquals(result.limit, 1000);
    // The cursor is applied per page by the loader, not by the conversion.
    assertFalse(result.urnBasedPagination);
  }

  @Test
  public void testConvertToRestoreIndicesArgsWithNulls() throws Exception {
    LoadIndicesArgs args = new LoadIndicesArgs();
    // All fields are null

    RestoreIndicesArgs result = convertToRestoreIndicesArgs(args);

    assertNotNull(result);
    assertTrue(result.aspectNames == null || result.aspectNames.isEmpty());
    assertTrue(result.urnLike == null);
    assertEquals(result.gePitEpochMs, Long.valueOf(0L));
    assertEquals(result.lePitEpochMs, Long.valueOf(0L));
    assertEquals(result.limit, 1000);
    assertFalse(result.urnBasedPagination);
    assertTrue(result.lastUrn == null || result.lastUrn.isEmpty());
  }

  @Test
  public void testConvertToMetadataChangeLog() throws Exception {
    // Create test aspect with proper key
    EbeanAspectV2 aspect = containerAspect();

    // Mock entity registry
    stubDatasetWithOnlyContainer();

    MetadataChangeLog result = convertToBaselineChangeLog(aspect);

    assertRestatesDatasetContainer(result);
    assertEquals(
        result.getHeaders().get(BackfillHeaders.MODE_HEADER_NAME), BackfillHeaders.MODE_BASELINE);
  }

  @Test
  public void testConvertToMetadataChangeLogWithSystemMetadata() throws Exception {
    // Create test aspect with proper key and system metadata
    EbeanAspectV2 aspect = containerAspect();

    // Set system metadata to test the systemMetadata handling
    aspect.setSystemMetadata("{\"lastObserved\":1234567890,\"runId\":\"test-run-id\"}");

    // Mock entity registry
    stubDatasetWithOnlyContainer();

    MetadataChangeLog result = convertToBaselineChangeLog(aspect);

    assertRestatesDatasetContainer(result);

    // Verify that systemMetadata was properly set
    assertNotNull(result.getSystemMetadata());
    assertEquals(result.getSystemMetadata().getLastObserved(), 1234567890L);
    assertEquals(result.getSystemMetadata().getRunId(), "test-run-id");
  }

  @Test
  public void testConvertToMetadataChangeLogWithNullSystemMetadata() throws Exception {
    // Create test aspect with proper key but no system metadata
    EbeanAspectV2 aspect = containerAspect();

    // Explicitly set systemMetadata to null to test the null handling
    aspect.setSystemMetadata(null);

    // Mock entity registry
    stubDatasetWithOnlyContainer();

    MetadataChangeLog result = convertToBaselineChangeLog(aspect);

    assertRestatesDatasetContainer(result);

    // Verify that systemMetadata is null when input is null
    assertNull(result.getSystemMetadata());
  }

  @Test(expectedExceptions = Exception.class)
  public void testConvertToMetadataChangeLogWithInvalidUrn() throws Exception {
    // Create test aspect with invalid URN
    EbeanAspectV2 aspect = new EbeanAspectV2();
    aspect.setUrn("invalid-urn");
    aspect.setAspect("container");
    aspect.setVersion(0);
    aspect.setMetadata("{}");
    aspect.setCreatedOn(Timestamp.from(Instant.now()));
    aspect.setCreatedBy("testUser");

    convertToBaselineChangeLog(aspect);
  }

  @Test
  public void testWriteBatchWithRetrySuccess() throws Exception {
    List<MetadataChangeLog> batch = mockBatch(1);

    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());

    writeBatchWithRetry(batch);

    verify(mockUpdateIndicesService, times(1)).handleChangeEvents(any(), any());
  }

  @Test
  public void testWriteBatchWithRetryFailureAndSplit() throws Exception {
    List<MetadataChangeLog> batch = mockBatch(4);

    // First call fails, second succeeds
    doThrow(new RuntimeException("First attempt fails"))
        .doNothing()
        .when(mockUpdateIndicesService)
        .handleChangeEvents(any(), any());

    writeBatchWithRetry(batch);

    // Should have been called multiple times due to retry and split
    verify(mockUpdateIndicesService, atLeast(2)).handleChangeEvents(any(), any());
  }

  @Test
  public void testWriteBatchWithRetryMaxRetriesExceeded() throws Exception {
    List<MetadataChangeLog> batch = mockBatch(4);

    // Always fail
    doThrow(new RuntimeException("Always fails"))
        .when(mockUpdateIndicesService)
        .handleChangeEvents(any(), any());

    try {
      writeBatchWithRetry(batch);
      fail("Expected exhausted batch writes to fail");
    } catch (Exception e) {
      assertTrue(e.getCause() instanceof RuntimeException);
    }

    verify(mockUpdateIndicesService, atLeast(4)).handleChangeEvents(any(), any());
  }

  @Test
  public void testWriteBatchWithRetrySuccessAfterRetries() throws Exception {
    List<MetadataChangeLog> batch = mockBatch(2);

    // Fail first 2 times, succeed on 3rd attempt
    doThrow(new RuntimeException("Fail attempt 1"))
        .doThrow(new RuntimeException("Fail attempt 2"))
        .doNothing()
        .when(mockUpdateIndicesService)
        .handleChangeEvents(any(), any());

    writeBatchWithRetry(batch);

    verify(mockUpdateIndicesService, times(4)).handleChangeEvents(any(), any());
  }

  @Test
  public void testWriteBatchWithRetryMaxRetriesExceededWithSmallBatch() throws Exception {
    List<MetadataChangeLog> batch = mockBatch(2);

    // Always fail - should exceed max retries (3) and split batch
    doThrow(new RuntimeException("Always fails"))
        .when(mockUpdateIndicesService)
        .handleChangeEvents(any(), any());

    try {
      writeBatchWithRetry(batch);
      fail("Expected exhausted split writes to fail");
    } catch (Exception e) {
      assertTrue(e.getCause() instanceof RuntimeException);
    }

    verify(mockUpdateIndicesService, atLeast(8)).handleChangeEvents(any(), any());
  }

  @Test
  public void testWriteBatchWithRetryBatchSplitting() throws Exception {
    List<MetadataChangeLog> batch = mockBatch(4);

    // Fail on full batch, succeed on split batches
    doThrow(new RuntimeException("Full batch fails"))
        .doNothing() // First half succeeds
        .doNothing() // Second half succeeds
        .when(mockUpdateIndicesService)
        .handleChangeEvents(any(), any());

    writeBatchWithRetry(batch);

    // Should have been called 3 times: 1 full batch failure + 2 successful split batches
    verify(mockUpdateIndicesService, times(3)).handleChangeEvents(any(), any());
  }

  @Test
  public void testWriteBatchWithRetryFirstHalfFailure() throws Exception {
    List<MetadataChangeLog> batch = mockBatch(4);

    // Fail on full batch and first half, succeed on second half
    doThrow(new RuntimeException("Full batch fails"))
        .doThrow(new RuntimeException("First half fails"))
        .doNothing() // Second half succeeds
        .when(mockUpdateIndicesService)
        .handleChangeEvents(any(), any());

    writeBatchWithRetry(batch);

    verify(mockUpdateIndicesService, times(5)).handleChangeEvents(any(), any());
  }

  @Test
  public void testWriteBatchWithRetrySingleItemFailure() throws Exception {
    List<MetadataChangeLog> batch = mockBatch(1);

    // Always fail
    doThrow(new RuntimeException("Always fails"))
        .when(mockUpdateIndicesService)
        .handleChangeEvents(any(), any());

    try {
      writeBatchWithRetry(batch);
      fail("Expected exhausted single-event write to fail");
    } catch (Exception e) {
      assertTrue(e.getCause() instanceof RuntimeException);
    }

    verify(mockUpdateIndicesService, times(4)).handleChangeEvents(any(), any());
  }

  @Test
  public void testProcessAllDataDirectlyFailsWithConversionIdentity() throws Exception {
    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());

    // Create test args with limit
    LoadIndicesArgs args = loadArgs(100, 10, "invalidAspect");

    // Add a test row with invalid metadata to cause conversion error
    insertTestRow("urn:li:dataset:(urn:li:dataPlatform:hdfs,InvalidDataset,PROD)", "invalidAspect");

    try {
      load(args);
      fail("Expected conversion failure");
    } catch (RuntimeException e) {
      assertTrue(e.getMessage().contains("urn:li:dataset:"));
      assertTrue(e.getMessage().contains("invalidAspect"));
    }
    verify(mockUpdateIndicesService).flushAndWait();
  }

  @Test
  public void testProcessingFailureSuppressesDrainFailure() throws Exception {
    RuntimeException drainFailure = new RuntimeException("drain failed");
    doThrow(drainFailure).when(mockUpdateIndicesService).flushAndWait();

    LoadIndicesArgs args = loadArgs(100, 10, "invalidAspect");
    insertTestRow(
        "urn:li:dataset:(urn:li:dataPlatform:hdfs,InvalidSuppressionDataset,PROD)",
        "invalidAspect");

    try {
      load(args);
      fail("Expected processing failure");
    } catch (RuntimeException e) {
      Throwable processingFailure = e;
      assertTrue(processingFailure.getMessage().contains("InvalidSuppressionDataset"));
      assertEquals(processingFailure.getSuppressed().length, 1);
      assertSame(processingFailure.getSuppressed()[0], drainFailure);
    }
    verify(mockUpdateIndicesService).flushAndWait();
  }

  @Test
  public void testProcessAllDataDirectlyWithLimit() throws Exception {
    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());

    LoadIndicesArgs args = loadArgs(100, 1, "container"); // Very small limit

    assertLoadDrains(args);
  }

  @Test
  public void testProcessAllDataDirectlyWithUrnLike() throws Exception {
    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());

    LoadIndicesArgs args = loadArgs(100, 10, "container");
    args.urnLike = "urn:li:dataset:%";

    assertLoadDrains(args);
  }

  @Test
  public void testProcessAllDataDirectlyWithTimeFilters() throws Exception {
    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());

    LoadIndicesArgs args = loadArgs(100, 10, "container");
    args.gePitEpochMs = Instant.now().minusSeconds(3600).toEpochMilli(); // 1 hour ago
    args.lePitEpochMs = Instant.now().toEpochMilli(); // now

    assertLoadDrains(args);
  }

  @Test
  public void testProcessAllDataDirectlyWithLastUrn() throws Exception {
    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());

    LoadIndicesArgs args = loadArgs(100, 10, "container");
    args.lastUrn = "urn:li:dataset:(urn:li:dataPlatform:hdfs,SampleDataset1,PROD)";

    assertLoadDrains(args);
  }

  @Test
  public void testProcessAllDataDirectlyWithEmptyBatch() throws Exception {
    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());

    LoadIndicesArgs args = loadArgs(100, 10, "nonexistent"); // No matching aspects

    assertLoadDrains(args);
  }

  @Test
  public void testProcessAllDataDirectlyWithFinalFlushFailure() throws Exception {
    // Mock successful batch processing but fail on final flush
    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());
    doThrow(new RuntimeException("Flush failed")).when(mockUpdateIndicesService).flushAndWait();

    LoadIndicesArgs args = loadArgs(100, 10, "container");

    try {
      load(args);
      fail("Expected final flush failure");
    } catch (RuntimeException expected) {
    }
    verify(mockUpdateIndicesService, times(2)).flushAndWait();
  }

  @Test
  public void testGetDefaultAspectNamesWithSearchableAspects() throws Exception {
    // Create mock entity specs with searchable aspects
    EntitySpec mockEntitySpec1 = mock(EntitySpec.class);
    EntitySpec mockEntitySpec2 = mock(EntitySpec.class);

    // Create mock aspect specs
    AspectSpec mockAspectSpec1 = mock(AspectSpec.class);
    AspectSpec mockAspectSpec2 = mock(AspectSpec.class);
    AspectSpec mockKeyAspectSpec = mock(AspectSpec.class);

    // Create mock searchable field specs
    SearchableFieldSpec mockSearchableFieldSpec = mock(SearchableFieldSpec.class);

    // Setup entity registry mock
    when(mockEntityRegistry.getEntitySpecs())
        .thenReturn(
            Map.of(
                "dataset", mockEntitySpec1,
                "chart", mockEntitySpec2));

    when(mockEntityRegistry.getEntitySpec("dataset")).thenReturn(mockEntitySpec1);
    when(mockEntityRegistry.getEntitySpec("chart")).thenReturn(mockEntitySpec2);

    // Setup entity specs
    when(mockEntitySpec1.getAspectSpecs()).thenReturn(List.of(mockAspectSpec1, mockKeyAspectSpec));
    when(mockEntitySpec2.getAspectSpecs()).thenReturn(List.of(mockAspectSpec2));

    // Setup aspect specs - first has searchable fields, second doesn't
    when(mockAspectSpec1.getName()).thenReturn("datasetProperties");
    when(mockAspectSpec1.getSearchableFieldSpecs()).thenReturn(List.of(mockSearchableFieldSpec));

    when(mockAspectSpec2.getName()).thenReturn("chartInfo");
    when(mockAspectSpec2.getSearchableFieldSpecs()).thenReturn(List.of());

    when(mockKeyAspectSpec.getName()).thenReturn("datasetKey");
    when(mockKeyAspectSpec.getSearchableFieldSpecs()).thenReturn(List.of());

    // Setup key aspect names
    when(mockEntitySpec1.getKeyAspectName()).thenReturn("datasetKey");
    when(mockEntitySpec2.getKeyAspectName()).thenReturn("chartKey");

    // Execute method
    Set<String> result = getDefaultAspectNames(mockOperationContext);

    // Verify results
    assertNotNull(result);
    assertTrue(result.contains("datasetProperties")); // Has searchable fields
    assertTrue(result.contains("datasetKey")); // Key aspect included
    assertFalse(result.contains("chartInfo")); // No searchable fields, not included
    assertFalse(result.contains("chartKey")); // Key aspect not included since no searchable aspects
  }

  @Test
  public void testGetDefaultAspectNamesWithEntityProcessingError() throws Exception {
    // Create mock entity specs
    EntitySpec mockEntitySpec1 = mock(EntitySpec.class);
    EntitySpec mockEntitySpec2 = mock(EntitySpec.class);

    // Setup entity registry mock
    when(mockEntityRegistry.getEntitySpecs())
        .thenReturn(
            Map.of(
                "dataset", mockEntitySpec1,
                "chart", mockEntitySpec2));

    // First entity works fine
    when(mockEntityRegistry.getEntitySpec("dataset")).thenReturn(mockEntitySpec1);
    AspectSpec mockAspectSpec1 = mock(AspectSpec.class);
    when(mockEntitySpec1.getAspectSpecs()).thenReturn(List.of(mockAspectSpec1));
    when(mockAspectSpec1.getName()).thenReturn("datasetProperties");
    when(mockAspectSpec1.getSearchableFieldSpecs())
        .thenReturn(List.of(mock(SearchableFieldSpec.class)));
    when(mockEntitySpec1.getKeyAspectName()).thenReturn("datasetKey");

    // Second entity throws exception
    when(mockEntityRegistry.getEntitySpec("chart"))
        .thenThrow(new RuntimeException("Entity processing failed"));

    // Execute method - should not throw exception
    Set<String> result = getDefaultAspectNames(mockOperationContext);

    // Verify results - should still include aspects from first entity
    assertNotNull(result);
    assertTrue(result.contains("datasetProperties"));
    assertTrue(result.contains("datasetKey"));
  }

  @Test
  public void testGetDefaultAspectNamesWithNoSearchableAspects() throws Exception {
    // Create mock entity spec with no searchable aspects
    EntitySpec mockEntitySpec = mock(EntitySpec.class);
    AspectSpec mockAspectSpec = mock(AspectSpec.class);

    // Setup entity registry mock
    when(mockEntityRegistry.getEntitySpecs()).thenReturn(Map.of("dataset", mockEntitySpec));
    when(mockEntityRegistry.getEntitySpec("dataset")).thenReturn(mockEntitySpec);

    // Setup aspect spec with no searchable fields
    when(mockEntitySpec.getAspectSpecs()).thenReturn(List.of(mockAspectSpec));
    when(mockAspectSpec.getName()).thenReturn("datasetProperties");
    when(mockAspectSpec.getSearchableFieldSpecs()).thenReturn(List.of());
    when(mockEntitySpec.getKeyAspectName()).thenReturn("datasetKey");

    // Execute method
    Set<String> result = getDefaultAspectNames(mockOperationContext);

    // Verify results - should be empty since no searchable aspects
    assertNotNull(result);
    assertTrue(result.isEmpty());
  }

  @Test
  public void testProcessAllDataDirectlyWithNonEmptyBatchButAllConversionErrors() throws Exception {
    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());

    // Create test args with small batch size to ensure we hit the batch processing logic
    LoadIndicesArgs args =
        loadArgs(2, 10, "invalidAspect"); // Small batch size to trigger batch processing

    // Rows of an aspect whose data-template class cannot be resolved, so conversion fails
    // This will create a batch that is not empty but all aspects fail conversion
    insertTestRow(
        "urn:li:dataset:(urn:li:dataPlatform:hdfs,InvalidDataset1,PROD)", "invalidAspect");

    insertTestRow(
        "urn:li:dataset:(urn:li:dataPlatform:hdfs,InvalidDataset2,PROD)", "invalidAspect");

    // Add a valid row to ensure we have some data to process
    insertTestRow("urn:li:dataset:(urn:li:dataPlatform:hdfs,ValidDataset,PROD)", "invalidAspect");

    try {
      load(args);
      fail("Expected conversion failure");
    } catch (RuntimeException expected) {
    }
  }

  @Test
  public void testProcessAllDataDirectlyWithBatchProcessing() throws Exception {
    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());

    // Setup entity registry mock for dataset entity
    stubDatasetWithOnlyContainer();

    // Create test args with small batch size to ensure batch processing is triggered
    LoadIndicesArgs args =
        loadArgs(2, 5, "container"); // Small batch size to trigger batch processing

    // Add test rows with valid aspect data to ensure we have data to process
    insertContainerRow("urn:li:dataset:(urn:li:dataPlatform:hdfs,TestDataset1,PROD)");

    insertContainerRow("urn:li:dataset:(urn:li:dataPlatform:hdfs,TestDataset2,PROD)");

    // Call the method
    assertLoadDrains(args);

    // The key test is that the method doesn't throw an exception when processing batches
    // This tests the !mclBatch.isEmpty() logic path
  }

  @Test
  public void testProcessAllDataDirectlyWithProgressReporting() throws Exception {
    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());

    // Setup entity registry mock for dataset entity
    stubDatasetWithOnlyContainer();

    // Create test args with small batch size to trigger progress reporting
    LoadIndicesArgs args =
        loadArgs(2, 10, "container"); // Small batch size to trigger batch processing

    // Add multiple test rows with valid aspect data
    for (int i = 0; i < 5; i++) {
      insertContainerRow("urn:li:dataset:(urn:li:dataPlatform:hdfs,TestDataset" + i + ",PROD)");
    }

    // Track progress messages
    List<String> progressMessages = new ArrayList<>();

    // Call the method
    Object result = load(args, collectInto(progressMessages));

    assertNotNull(result);
    verify(mockUpdateIndicesService, atLeastOnce()).flushAndWait();

    // Verify that progress messages were generated
    assertTrue(progressMessages.size() > 0);

    // Check that we have "Last URN processed" messages
    boolean hasLastUrnMessage = progressMessages.stream().anyMatch(msg -> msg.contains("Last URN"));
    assertTrue(hasLastUrnMessage, "Should have 'Last URN' messages");
  }

  @Test
  public void testProcessAllDataDirectlyWithLargeDatasetETA() throws Exception {
    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());

    // Create test args that will trigger ETA calculation (>50000 processed)
    LoadIndicesArgs args =
        loadArgs(1000, 60000, "container"); // Set limit to trigger ETA calculation

    // Add many test rows to simulate large dataset
    for (int i = 0; i < 100; i++) {
      insertTestRow(
          "urn:li:dataset:(urn:li:dataPlatform:hdfs,LargeDataset" + i + ",PROD)", "container");
    }

    // Track progress messages
    List<String> progressMessages = new ArrayList<>();

    // Call the method
    Object result = load(args, collectInto(progressMessages));

    assertNotNull(result);
    verify(mockUpdateIndicesService, atLeastOnce()).flushAndWait();

    // Verify that progress messages were generated
    assertTrue(progressMessages.size() > 0);

    // Check for ETA-related messages (though they may not appear due to test data size)
    boolean hasProgressMessage =
        progressMessages.stream().anyMatch(msg -> msg.contains("aspects/sec"));
    assertTrue(hasProgressMessage, "Should have throughput messages");
  }

  @Test
  public void testProcessAllDataDirectlyWithFlushFailure() throws Exception {
    doNothing().when(mockUpdateIndicesService).handleChangeEvents(any(), any());
    doThrow(new RuntimeException("Flush failed")).when(mockUpdateIndicesService).flushAndWait();

    LoadIndicesArgs args = loadArgs(100, 10, "container");

    try {
      load(args);
      fail("Expected flush failure");
    } catch (RuntimeException expected) {
    }
    verify(mockUpdateIndicesService, atLeastOnce()).flushAndWait();
  }

  @Test
  public void testLoadReportsEachBatchWithCumulativeCountsAndDistinctUrns() {
    // SampleDataset1 already has a container row; a second aspect on it must not count twice.
    insertTestRow("urn:li:dataset:(urn:li:dataPlatform:hdfs,SampleDataset1,PROD)", "ownership");
    List<long[]> batches = new ArrayList<>();
    List<String> lastUrns = new ArrayList<>();
    AspectIndexLoader.BatchListener listener = mock(AspectIndexLoader.BatchListener.class);
    doAnswer(
            invocation -> {
              lastUrns.add(invocation.getArgument(0));
              long rows = invocation.getArgument(1);
              long urns = invocation.getArgument(2);
              batches.add(new long[] {rows, urns});
              return null;
            })
        .when(listener)
        .onBatch(any(), anyLong(), anyLong());

    LoadIndicesArgs args = loadArgs(2, Integer.MAX_VALUE, "container", "ownership");

    LoadIndicesResult result =
        loader.load(
            mockOperationContext,
            args,
            msg -> null,
            listener,
            mockUpdateIndicesService::handleChangeEvents);

    assertEquals(result.rowsProcessed, 4);
    assertEquals(result.urnsProcessed, 3);
    assertEquals(batches.size(), 2);
    assertEquals(batches.get(0)[0], 2L);
    assertEquals(batches.get(1)[0], 4L);
    assertEquals(batches.get(1)[1], 3L);
    assertEquals(lastUrns.get(1), "urn:li:dataset:(urn:li:dataPlatform:hdfs,SampleDataset3,PROD)");
    // Each page is drained before it is reported, then the run drains once more on the way out.
    var ordered = inOrder(mockUpdateIndicesService, listener);
    ordered.verify(mockUpdateIndicesService).handleChangeEvents(any(), any());
    ordered.verify(mockUpdateIndicesService).flushAndWait();
    ordered.verify(listener).onBatch(any(), eq(2L), anyLong());
    ordered.verify(mockUpdateIndicesService).handleChangeEvents(any(), any());
    ordered.verify(mockUpdateIndicesService).flushAndWait();
    ordered.verify(listener).onBatch(any(), eq(4L), eq(3L));
    ordered.verify(mockUpdateIndicesService).flushAndWait();
  }

  @Test
  public void testLoadStopsAfterTheReportedBatchOnceTheDeadlineHasPassed() {
    List<String> checkpointed = new ArrayList<>();
    LoadIndicesArgs args = loadArgs(1, Integer.MAX_VALUE, "container", "ownership");
    args.deadlineEpochMs = System.currentTimeMillis() - 1;

    try {
      loader.load(
          mockOperationContext,
          args,
          msg -> null,
          (lastUrn, rows, urns) -> checkpointed.add(lastUrn),
          mockUpdateIndicesService::handleChangeEvents);
      fail("Expected the deadline to stop the run");
    } catch (AspectIndexLoader.DeadlineExceeded e) {
      assertEquals(e.rowsProcessed(), 1L);
      assertEquals(e.lastUrn(), checkpointed.get(0));
    }
    // The reported batch was drained before the listener ran. The exit drain runs after the
    // deadline.
    assertEquals(checkpointed.size(), 1);
    verify(mockUpdateIndicesService, times(1)).handleChangeEvents(any(), any());
    verify(mockUpdateIndicesService, times(2)).flushAndWait();
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testTargetIndexTravelsOnEveryBaselineEvent() {
    List<MetadataChangeLog> written = new ArrayList<>();
    LoadIndicesArgs args = loadArgs(100, Integer.MAX_VALUE, "container");
    args.v3TargetIndex = "primaryindex_v3_0_14_0-0_1679000000000";

    loader.load(
        mockOperationContext, args, msg -> null, null, (ctx, batch) -> written.addAll(batch));

    assertEquals(written.size(), 2);
    for (MetadataChangeLog event : written) {
      assertEquals(
          event.getHeaders().get(BackfillHeaders.TARGET_INDEX_HEADER_NAME), args.v3TargetIndex);
    }

    written.clear();
    args.v3BackfillMode = BackfillHeaders.MODE_CATCH_UP;
    loader.load(
        mockOperationContext, args, msg -> null, null, (ctx, batch) -> written.addAll(batch));
    for (MetadataChangeLog event : written) {
      assertFalse(event.getHeaders().containsKey(BackfillHeaders.TARGET_INDEX_HEADER_NAME));
    }
  }
}
