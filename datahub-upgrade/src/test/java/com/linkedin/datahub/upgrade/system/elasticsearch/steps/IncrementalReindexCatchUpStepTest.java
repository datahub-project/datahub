package com.linkedin.datahub.upgrade.system.elasticsearch.steps;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringMap;
import com.linkedin.datahub.upgrade.Upgrade;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.config.SystemMetadataServiceConfig;
import com.linkedin.metadata.config.search.BuildIndicesConfiguration;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.EntityUtils;
import com.linkedin.metadata.entity.IngestResult;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.ebean.PartitionedStream;
import com.linkedin.metadata.entity.restoreindices.RestoreIndicesArgs;
import com.linkedin.metadata.graph.elastic.ESGraphQueryDAO;
import com.linkedin.metadata.graph.elastic.ESGraphWriteDAO;
import com.linkedin.metadata.graph.elastic.ElasticSearchGraphService;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.LineageRegistry;
import com.linkedin.metadata.search.elasticsearch.ElasticSearchService;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.BackfillHeaders;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.IncrementalReindexState;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ReindexConfig;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.search.elasticsearch.update.ESWriteDAO;
import com.linkedin.metadata.service.IncrementalReindexWriteTargets;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.shared.ElasticSearchIndexed;
import com.linkedin.metadata.systemmetadata.ESSystemMetadataDAO;
import com.linkedin.metadata.systemmetadata.ElasticSearchSystemMetadataService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.elasticsearch.EntityIndexVersion;
import com.linkedin.metadata.utils.elasticsearch.IndexConvention;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.upgrade.DataHubUpgradeResult;
import com.linkedin.upgrade.DataHubUpgradeState;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.MockitoAnnotations;
import org.opensearch.index.query.QueryBuilder;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class IncrementalReindexCatchUpStepTest {

  private static final String UPGRADE_VERSION = "0.14.0-0";
  private static final String INDEX_NAME = "datasetindex_v2";
  private static final String TIMESERIES_INDEX = "dataset_datasetprofileaspect_v1";

  @Mock private EntityService<?> entityService;
  @Mock private AspectDao aspectDao;
  @Mock private UpgradeContext upgradeContext;
  @Mock private Upgrade upgrade;
  @Mock private ElasticSearchIndexed indexedService;
  @Mock private ESIndexBuilder indexBuilder;
  @Mock private UpdateIndicesService updateIndicesService;

  private OperationContext opContext;

  public static EntityIndexConfiguration allEnabledConfig() {
    SemanticSearchConfiguration semantic = new SemanticSearchConfiguration();
    semantic.setEnabled(true);
    return EntityIndexConfiguration.builder()
        .v2(EntityIndexVersionConfiguration.builder().enabled(true).build())
        .v3(EntityIndexVersionConfiguration.builder().enabled(true).build())
        .semanticSearch(semantic)
        .build();
  }

  public static EntityIndexConfiguration v3OnlyConfig() {
    return EntityIndexConfiguration.builder()
        .v2(EntityIndexVersionConfiguration.builder().enabled(false).build())
        .v3(EntityIndexVersionConfiguration.builder().enabled(true).build())
        .build();
  }

  public static EntityIndexConfiguration v2OnlyConfig() {
    return EntityIndexConfiguration.builder()
        .v2(EntityIndexVersionConfiguration.builder().enabled(true).build())
        .v3(EntityIndexVersionConfiguration.builder().enabled(false).build())
        .build();
  }

  private IncrementalReindexCatchUpStep step;

  @BeforeMethod
  public void setup() throws Exception {
    MockitoAnnotations.openMocks(this);
    opContext = TestOperationContexts.systemContextNoValidate();

    when(upgradeContext.opContext()).thenReturn(opContext);
    when(upgradeContext.upgrade()).thenReturn(upgrade);
    when(upgrade.getUpgradeResult(any(), any(), any())).thenReturn(Optional.empty());
    when(entityService.getLatestEnvelopedAspect(any(), any(), any(), any())).thenReturn(null);
    when(entityService.ingestProposal(any(), any(), any(), anyBoolean()))
        .thenReturn(mock(IngestResult.class));

    step =
        new IncrementalReindexCatchUpStep(
            opContext,
            entityService,
            aspectDao,
            List.of(indexedService),
            Set::of,
            UPGRADE_VERSION,
            new BuildIndicesConfiguration(),
            updateIndicesService,
            allEnabledConfig());
  }

  @Test
  public void testIdIncludesVersion() {
    assertEquals(step.id(), "IncrementalReindexCatchUp_0.14.0-0");
  }

  @Test
  public void testSucceedsWhenNoPhase1State() {
    UpgradeStepResult result = step.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testCatchesUpSettingsOnlyIndices() {
    // Even settings-only reindexes (requiresDataBackfill=false) need catch-up for the T0 gap
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            false, // requiresDataBackfill = false
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 2000L);

    setupPhase1Result(phase1State);

    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(
                        PartitionedStream.<EbeanAspectV2>builder()
                            .delegateStream(Stream.empty())
                            .build()));

    UpgradeStepResult result = step.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);

    // Should still stream aspects for the T0 gap window
    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(aspectDao).streamAspectBatches(any(OperationContext.class), argsCaptor.capture(), any());
    RestoreIndicesArgs capturedArgs = argsCaptor.getValue();
    assertEquals(capturedArgs.urnLike, "urn:li:dataset:%");
    assertEquals(capturedArgs.gePitEpochMs, 1000L);
    assertEquals(capturedArgs.lePitEpochMs, 2000L);
    assertEquals(capturedArgs.batchSize, 50);
  }

  @Test
  public void testCatchUpUsesConfiguredSqlPageSize() {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            false,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 2000L);
    setupPhase1Result(phase1State);

    BuildIndicesConfiguration config = new BuildIndicesConfiguration();
    config.setCatchUpSqlPageSize(25);
    IncrementalReindexCatchUpStep configuredStep =
        new IncrementalReindexCatchUpStep(
            opContext,
            entityService,
            aspectDao,
            List.of(indexedService),
            Set::of,
            UPGRADE_VERSION,
            config,
            updateIndicesService,
            allEnabledConfig());

    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(
                        PartitionedStream.<EbeanAspectV2>builder()
                            .delegateStream(Stream.empty())
                            .build()));

    configuredStep.executable().apply(upgradeContext);

    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(aspectDao).streamAspectBatches(any(OperationContext.class), argsCaptor.capture(), any());
    assertEquals(argsCaptor.getValue().batchSize, 25);
  }

  @Test
  public void testShouldFlushTriggersOnRowOrByteThreshold() {
    assertTrue(IncrementalReindexCatchUpStep.shouldFlush(500, 0, 500, 0));
    assertFalse(IncrementalReindexCatchUpStep.shouldFlush(499, 0, 500, 0));
    assertTrue(IncrementalReindexCatchUpStep.shouldFlush(1, 1024, 500, 1024));
    assertFalse(IncrementalReindexCatchUpStep.shouldFlush(1, 1023, 500, 1024));
    assertFalse(IncrementalReindexCatchUpStep.shouldFlush(499, 999999, 500, 0));
  }

  @Test
  public void testMetadataColumnCharLengthUsesRawStringLength() {
    assertEquals(IncrementalReindexCatchUpStep.metadataColumnCharLength("abc"), 3);
    assertEquals(IncrementalReindexCatchUpStep.metadataColumnCharLength(""), 0);
    assertEquals(IncrementalReindexCatchUpStep.metadataColumnCharLength(null), 0);
  }

  @Test
  public void testFlushEventProducerOnRowInterval() throws Exception {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 2000L);
    setupPhase1Result(phase1State);

    BuildIndicesConfiguration config = new BuildIndicesConfiguration();
    config.setCatchUpSqlPageSize(50);
    config.setCatchUpFlushInterval(500);
    config.setCatchUpFlushBytesThreshold(0);
    IncrementalReindexCatchUpStep flushStep =
        new IncrementalReindexCatchUpStep(
            opContext,
            entityService,
            aspectDao,
            List.of(indexedService),
            Set::of,
            UPGRADE_VERSION,
            config,
            updateIndicesService,
            allEnabledConfig());

    SystemAspect mockAspect = createMockSystemAspect("urn:li:dataset:ds1");

    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(streamWithPagedAspects(600, 50)));

    when(entityService.alwaysProduceMCLAsync(any(), any(), any(), any(MetadataChangeLog.class)))
        .thenReturn(Pair.of(CompletableFuture.completedFuture(null), true));

    try (MockedStatic<EntityUtils> entityUtilsMock = mockStatic(EntityUtils.class)) {
      entityUtilsMock
          .when(() -> EntityUtils.toSystemAspectFromEbeanAspects(any(), any(), any()))
          .thenAnswer(
              invocation -> {
                List<EbeanAspectV2> aspects = invocation.getArgument(2);
                return aspects.stream().map(a -> mockAspect).toList();
              });

      flushStep.executable().apply(upgradeContext);
    }

    verify(entityService, times(2)).flushEventProducer();
  }

  @Test
  public void testReplayedChangeLogsAreMarkedAsCatchUp() throws Exception {
    // A replayed row can describe an entity that was hard-deleted and recreated after the row was
    // read; only the catch-up mark makes the V3 writer rebuild from primary storage instead of
    // overlaying the pre-delete value, so every replayed change log must carry it.
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 2000L);
    setupPhase1Result(phase1State);
    SystemAspect mockAspect = createMockSystemAspect("urn:li:dataset:ds1");
    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(streamWithPagedAspects(3, 50)));
    when(entityService.alwaysProduceMCLAsync(any(), any(), any(), any(MetadataChangeLog.class)))
        .thenReturn(Pair.of(CompletableFuture.completedFuture(null), true));

    try (MockedStatic<EntityUtils> entityUtilsMock = mockStatic(EntityUtils.class)) {
      entityUtilsMock
          .when(() -> EntityUtils.toSystemAspectFromEbeanAspects(any(), any(), any()))
          .thenAnswer(
              invocation -> {
                List<EbeanAspectV2> aspects = invocation.getArgument(2);
                return aspects.stream().map(a -> mockAspect).toList();
              });
      step.executable().apply(upgradeContext);
    }

    ArgumentCaptor<MetadataChangeLog> changeLogs = ArgumentCaptor.forClass(MetadataChangeLog.class);
    verify(entityService, atLeastOnce())
        .alwaysProduceMCLAsync(any(), any(), any(), changeLogs.capture());
    assertEquals(changeLogs.getAllValues().size(), 3);
    for (MetadataChangeLog changeLog : changeLogs.getAllValues()) {
      assertEquals(changeLog.getChangeType(), ChangeType.RESTATE);
      assertEquals(changeLog.getEntityUrn(), mockAspect.getUrn());
      assertEquals(
          changeLog.getHeaders().get(BackfillHeaders.MODE_HEADER_NAME),
          BackfillHeaders.MODE_CATCH_UP);
    }
  }

  @Test
  public void testDefersFutureGetWhileUnderFlushLimit() throws Exception {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 2000L);
    setupPhase1Result(phase1State);

    BuildIndicesConfiguration config = new BuildIndicesConfiguration();
    config.setCatchUpSqlPageSize(50);
    config.setCatchUpFlushInterval(500);
    config.setCatchUpFlushBytesThreshold(0);
    IncrementalReindexCatchUpStep flushStep =
        new IncrementalReindexCatchUpStep(
            opContext,
            entityService,
            aspectDao,
            List.of(indexedService),
            Set::of,
            UPGRADE_VERSION,
            config,
            updateIndicesService,
            allEnabledConfig());

    SystemAspect mockAspect = createMockSystemAspect("urn:li:dataset:ds1");
    AtomicInteger pending = new AtomicInteger();
    AtomicInteger maxPending = new AtomicInteger();

    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(streamWithPagedAspects(600, 50)));

    when(entityService.alwaysProduceMCLAsync(any(), any(), any(), any(MetadataChangeLog.class)))
        .thenAnswer(
            invocation -> {
              pending.incrementAndGet();
              maxPending.updateAndGet(current -> Math.max(current, pending.get()));
              Future<?> future = mock(Future.class);
              when(future.get())
                  .thenAnswer(
                      i -> {
                        pending.decrementAndGet();
                        return null;
                      });
              return Pair.of(future, true);
            });

    try (MockedStatic<EntityUtils> entityUtilsMock = mockStatic(EntityUtils.class)) {
      entityUtilsMock
          .when(() -> EntityUtils.toSystemAspectFromEbeanAspects(any(), any(), any()))
          .thenAnswer(
              invocation -> {
                List<EbeanAspectV2> aspects = invocation.getArgument(2);
                return aspects.stream().map(a -> mockAspect).toList();
              });

      flushStep.executable().apply(upgradeContext);
    }

    assertEquals(maxPending.get(), 500);
    assertEquals(pending.get(), 0);
  }

  @Test
  public void testFlushEventProducerOnByteThresholdBeforeRowInterval() throws Exception {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 2000L);
    setupPhase1Result(phase1State);

    BuildIndicesConfiguration config = new BuildIndicesConfiguration();
    config.setCatchUpSqlPageSize(2);
    config.setCatchUpFlushInterval(10_000);
    config.setCatchUpFlushBytesThreshold(1000L);
    IncrementalReindexCatchUpStep flushStep =
        new IncrementalReindexCatchUpStep(
            opContext,
            entityService,
            aspectDao,
            List.of(indexedService),
            Set::of,
            UPGRADE_VERSION,
            config,
            updateIndicesService,
            allEnabledConfig());

    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(streamWithLargePagedAspects(4, 2, 600)));

    when(entityService.alwaysProduceMCLAsync(any(), any(), any(), any(MetadataChangeLog.class)))
        .thenReturn(Pair.of(CompletableFuture.completedFuture(null), true));

    try (MockedStatic<EntityUtils> entityUtilsMock = mockStatic(EntityUtils.class)) {
      entityUtilsMock
          .when(() -> EntityUtils.toSystemAspectFromEbeanAspects(any(), any(), any()))
          .thenAnswer(
              invocation -> {
                List<EbeanAspectV2> aspects = invocation.getArgument(2);
                return aspects.stream()
                    .map(row -> createMockSystemAspect(row.getUrn(), row.getAspect()))
                    .toList();
              });

      flushStep.executable().apply(upgradeContext);
    }

    verify(entityService, times(2)).flushEventProducer();
  }

  @Test
  public void testSkipsWhenCatchUpWindowEmpty() {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            100L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    // Set dual write start time equal to reindex start time (empty window)
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 100L);

    DataHubUpgradeResult phase1Result = mock(DataHubUpgradeResult.class);
    when(phase1Result.getResult()).thenReturn(new StringMap(phase1State));
    when(phase1Result.getState()).thenReturn(DataHubUpgradeState.SUCCEEDED);

    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Object urnArg = invocation.getArgument(1);
              if (urnArg.toString().contains("BuildIndicesIncremental")) {
                return Optional.of(phase1Result);
              }
              return Optional.empty();
            });

    UpgradeStepResult result = step.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);

    verify(aspectDao, never()).streamAspectBatches(any(OperationContext.class), any(), any());
  }

  @Test
  public void testFillInFlightGetsNoCatchUpStatusHere() {
    // The fill replays its own window once it completes; recording SKIPPED here would make that
    // later pass find the row already terminal.
    String v3Index = "primaryindex_v3";
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            v3Index,
            v3Index + "_0_14_0-0_1679000000000",
            null,
            1000L,
            0L,
            null,
            false,
            IncrementalReindexState.Status.BACKFILL_PENDING);
    phase1State = IncrementalReindexState.setBackfillPending(phase1State, v3Index, v3Index, 1000L);

    DataHubUpgradeResult phase1Result = mock(DataHubUpgradeResult.class);
    when(phase1Result.getResult()).thenReturn(new StringMap(phase1State));
    when(phase1Result.getState()).thenReturn(DataHubUpgradeState.IN_PROGRESS);
    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Object urnArg = invocation.getArgument(1);
              if (urnArg.toString().contains("BuildIndicesIncremental")) {
                return Optional.of(phase1Result);
              }
              return Optional.empty();
            });

    UpgradeStepResult result = step.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    verify(aspectDao, never()).streamAspectBatches(any(OperationContext.class), any(), any());
    ArgumentCaptor<MetadataChangeProposal> proposals =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    // Whatever this run persisted, none of it may carry a catch-up status for the fill row.
    verify(entityService, atLeast(0))
        .ingestProposal(any(), proposals.capture(), any(), anyBoolean());
    for (MetadataChangeProposal proposal : proposals.getAllValues()) {
      DataHubUpgradeResult persisted =
          GenericRecordUtils.deserializeAspect(
              proposal.getAspect().getValue(),
              proposal.getAspect().getContentType(),
              DataHubUpgradeResult.class);
      assertFalse(
          persisted.getResult() != null
              && persisted
                  .getResult()
                  .containsKey(
                      IncrementalReindexState.key(
                          v3Index, IncrementalReindexState.CATCH_UP_STATUS)),
          "fill rows must not receive a catch-up status from this step");
    }
    // And nothing this run persisted may let a later run treat catch-up as finished: the fill
    // row has a window and no terminal status, so the next run still has work to do here.
    assertFalse(IncrementalReindexState.isCatchUpCompleteForAllIndices(phase1State, Map.of()));
  }

  @Test
  public void testFailedFillDropsAStoredCatchUpStatusAndDoesNotReplay() {
    Map<String, String> phase1State = failedFill(INDEX_NAME);
    Map<String, String> catchUpState =
        IncrementalReindexState.setCatchUpStatus(
            null, INDEX_NAME, IncrementalReindexState.CatchUpStatus.COMPLETED);
    // The cursor belongs to the failed attempt's window. Keeping it would resume the rebuilt
    // index's catch-up partway through. Another index's cursor is not this fill's.
    catchUpState.put(INDEX_NAME + ".lastUrn", "urn:li:dataset:stale");
    catchUpState.put(INDEX_NAME + ".dataset.lastUrn", "urn:li:dataset:stale-type");
    catchUpState.put("chartindex_v2.lastUrn", "urn:li:chart:kept");
    stubUpgradeResults(phase1State, catchUpState, DataHubUpgradeState.SUCCEEDED);

    UpgradeStepResult result = step.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    verify(aspectDao, never()).streamAspectBatches(any(OperationContext.class), any(), any());
    Map<String, String> persisted = lastPersistedCatchUpResult();
    assertEquals(IncrementalReindexState.getCatchUpStatus(persisted, INDEX_NAME), Optional.empty());
    assertFalse(persisted.containsKey(INDEX_NAME + ".lastUrn"));
    assertFalse(persisted.containsKey(INDEX_NAME + ".dataset.lastUrn"));
    assertEquals(persisted.get("chartindex_v2.lastUrn"), "urn:li:chart:kept");
  }

  @Test
  public void testFailedFillDropsAResumeCursorLeftWithoutAVerdict() {
    Map<String, String> phase1State = failedFill(INDEX_NAME);
    Map<String, String> catchUpState = new HashMap<>();
    // A crashed replay checkpoints the cursor before it records a verdict.
    catchUpState.put(INDEX_NAME + ".lastUrn", "urn:li:dataset:stale");
    catchUpState.put(INDEX_NAME + ".dataset.lastUrn", "urn:li:dataset:stale-type");
    catchUpState.put("chartindex_v2.lastUrn", "urn:li:chart:kept");
    stubUpgradeResults(phase1State, catchUpState, DataHubUpgradeState.IN_PROGRESS);

    UpgradeStepResult result = step.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    verify(aspectDao, never()).streamAspectBatches(any(OperationContext.class), any(), any());
    Map<String, String> persisted = lastPersistedCatchUpResult();
    assertEquals(IncrementalReindexState.getCatchUpStatus(persisted, INDEX_NAME), Optional.empty());
    assertFalse(persisted.containsKey(INDEX_NAME + ".lastUrn"));
    assertFalse(persisted.containsKey(INDEX_NAME + ".dataset.lastUrn"));
    assertEquals(persisted.get("chartindex_v2.lastUrn"), "urn:li:chart:kept");
  }

  @Test
  public void testAFailedRowDoesNotSkipCatchUpOfACompletedPeer() {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            "chartindex_v2",
            "chartindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            false,
            IncrementalReindexState.Status.FAILED);
    phase1State =
        IncrementalReindexState.setPhase1State(
            phase1State,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 2000L);
    stubUpgradeResults(phase1State, Map.of(), DataHubUpgradeState.IN_PROGRESS);
    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(
                        PartitionedStream.<EbeanAspectV2>builder()
                            .delegateStream(Stream.empty())
                            .build()));

    UpgradeStepResult result = step.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    ArgumentCaptor<RestoreIndicesArgs> args = ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(aspectDao).streamAspectBatches(any(OperationContext.class), args.capture(), any());
    assertEquals(args.getValue().urnLike, "urn:li:dataset:%");
  }

  @Test
  public void testCatchUpRunsOnceAFailedFillHasCompleted() {
    // First run: the fill is FAILED, and the earlier attempt left a verdict and a resume cursor.
    Map<String, String> staleCatchUp =
        IncrementalReindexState.setCatchUpStatus(
            null, INDEX_NAME, IncrementalReindexState.CatchUpStatus.COMPLETED);
    staleCatchUp.put(INDEX_NAME + ".lastUrn", "urn:li:dataset:stale");
    stubUpgradeResults(failedFill(INDEX_NAME), staleCatchUp, DataHubUpgradeState.SUCCEEDED);

    assertEquals(step.executable().apply(upgradeContext).result(), DataHubUpgradeState.FAILED);
    Map<String, String> afterFailure = lastPersistedCatchUpResult();

    // Second run: Phase 1 planned the index again and it completed. The replay covers the whole
    // window from the start; the dropped cursor is not resumed, and the verdict is recorded afresh.
    Map<String, String> completed =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_200",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    completed = IncrementalReindexState.setDualWriteStartTime(completed, INDEX_NAME, 2000L);
    stubUpgradeResults(completed, afterFailure, DataHubUpgradeState.IN_PROGRESS);
    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(
                        PartitionedStream.<EbeanAspectV2>builder()
                            .delegateStream(Stream.empty())
                            .build()));

    UpgradeStepResult result = step.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(aspectDao).streamAspectBatches(any(OperationContext.class), argsCaptor.capture(), any());
    assertNull(argsCaptor.getValue().lastUrn, "the dropped cursor is not resumed");
    assertEquals(
        argsCaptor.getValue().gePitEpochMs, 1000L, "the window is replayed from its start");
    assertEquals(
        IncrementalReindexState.getCatchUpStatus(lastPersistedCatchUpResult(), INDEX_NAME),
        Optional.of(IncrementalReindexState.CatchUpStatus.COMPLETED));
  }

  private static Map<String, String> failedFill(String indexName) {
    return IncrementalReindexState.setPhase1State(
        null,
        indexName,
        indexName + "_0_14_0-0_100",
        null,
        1000L,
        0L,
        null,
        true,
        IncrementalReindexState.Status.FAILED);
  }

  private void stubUpgradeResults(
      Map<String, String> phase1State,
      Map<String, String> catchUpState,
      DataHubUpgradeState catchUpUpgradeState) {
    DataHubUpgradeResult phase1Result = mock(DataHubUpgradeResult.class);
    when(phase1Result.getResult()).thenReturn(new StringMap(phase1State));
    when(phase1Result.getState()).thenReturn(DataHubUpgradeState.IN_PROGRESS);
    DataHubUpgradeResult catchUpResult = mock(DataHubUpgradeResult.class);
    when(catchUpResult.getResult()).thenReturn(new StringMap(catchUpState));
    when(catchUpResult.getState()).thenReturn(catchUpUpgradeState);
    // doAnswer so a second call in the same test does not invoke the earlier answer with matchers.
    doAnswer(
            invocation -> {
              Object urnArg = invocation.getArgument(1);
              if (urnArg.toString().contains("BuildIndicesIncremental")) {
                return Optional.of(phase1Result);
              }
              if (urnArg.toString().contains("IncrementalReindexCatchUp")) {
                return Optional.of(catchUpResult);
              }
              return Optional.empty();
            })
        .when(upgrade)
        .getUpgradeResult(any(), any(), any());
  }

  private Map<String, String> lastPersistedCatchUpResult() {
    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> persisted = ArgumentCaptor.forClass(Map.class);
    verify(upgrade, atLeastOnce())
        .setUpgradeResult(any(), any(), any(), any(), persisted.capture());
    return persisted.getValue();
  }

  /**
   * The last catch-up status any checkpoint of the run recorded for the index. Every checkpoint is
   * read, not only the last: each per-index checkpoint starts from the stored result, which the
   * mocked upgrade never updates, so statuses do not accumulate across checkpoints.
   */
  private Optional<IncrementalReindexState.CatchUpStatus> persistedCatchUpStatus(String indexName) {
    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> persisted = ArgumentCaptor.forClass(Map.class);
    verify(upgrade, atLeastOnce())
        .setUpgradeResult(any(), any(), any(), any(), persisted.capture());
    Optional<IncrementalReindexState.CatchUpStatus> status = Optional.empty();
    for (Map<String, String> checkpoint : persisted.getAllValues()) {
      Optional<IncrementalReindexState.CatchUpStatus> recorded =
          IncrementalReindexState.getCatchUpStatus(checkpoint, indexName);
      if (recorded.isPresent()) {
        status = recorded;
      }
    }
    return status;
  }

  @Test
  public void testSkipsWhenMissingReindexStartTime() {
    // Manually build state without reindexStartTime
    Map<String, String> phase1State = new HashMap<>();
    phase1State.put(
        IncrementalReindexState.key(INDEX_NAME, IncrementalReindexState.STATUS),
        IncrementalReindexState.Status.COMPLETED.name());
    phase1State.put(
        IncrementalReindexState.key(INDEX_NAME, IncrementalReindexState.REQUIRES_DATA_BACKFILL),
        "true");
    // No REINDEX_START_TIME set

    DataHubUpgradeResult phase1Result = mock(DataHubUpgradeResult.class);
    when(phase1Result.getResult()).thenReturn(new StringMap(phase1State));
    when(phase1Result.getState()).thenReturn(DataHubUpgradeState.SUCCEEDED);

    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Object urnArg = invocation.getArgument(1);
              if (urnArg.toString().contains("BuildIndicesIncremental")) {
                return Optional.of(phase1Result);
              }
              return Optional.empty();
            });

    UpgradeStepResult result = step.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);

    verify(aspectDao, never()).streamAspectBatches(any(OperationContext.class), any(), any());
  }

  @Test
  public void testEntityScopingViaUrnLike() {
    // Set up Phase 1 state with a valid catch-up window
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 2000L);

    setupPhase1Result(phase1State);

    // Mock empty stream so we don't need real aspects
    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(
                        PartitionedStream.<EbeanAspectV2>builder()
                            .delegateStream(Stream.empty())
                            .build()));

    UpgradeStepResult result = step.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);

    // Verify the stream query was scoped to the dataset entity type
    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(aspectDao).streamAspectBatches(any(OperationContext.class), argsCaptor.capture(), any());
    RestoreIndicesArgs capturedArgs = argsCaptor.getValue();
    assertEquals(capturedArgs.urnLike, "urn:li:dataset:%");
    assertEquals(capturedArgs.gePitEpochMs, 1000L);
    assertEquals(capturedArgs.lePitEpochMs, 2000L);
    assertTrue(capturedArgs.urnBasedPagination);
  }

  @Test
  public void testPerIndexResumeKeys() {
    // Set up two indices that both need catch-up
    String index2 = "chartindex_v2";
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 2000L);
    phase1State =
        IncrementalReindexState.setPhase1State(
            phase1State,
            index2,
            "chartindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, index2, 2000L);

    setupPhase1Result(phase1State);

    // Return a fresh empty stream for each call (PartitionedStream is closed after use)
    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            invocation ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        invocation.getArgument(2))
                    .apply(
                        PartitionedStream.<EbeanAspectV2>builder()
                            .delegateStream(Stream.empty())
                            .build()));

    UpgradeStepResult result = step.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);

    // Verify two separate streams were opened, one per entity type
    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(aspectDao, org.mockito.Mockito.times(2))
        .streamAspectBatches(any(OperationContext.class), argsCaptor.capture(), any());

    java.util.List<RestoreIndicesArgs> allArgs = argsCaptor.getAllValues();
    java.util.Set<String> urnLikes =
        allArgs.stream().map(args -> args.urnLike).collect(java.util.stream.Collectors.toSet());
    assertTrue(urnLikes.contains("urn:li:dataset:%"));
    assertTrue(urnLikes.contains("urn:li:chart:%"));
  }

  @Test
  public void testV3IndexReplaysEveryEntityTypeFromTheFillStart() throws Exception {
    String alias = v3Alias();
    List<String> entityNames = v3EntityNames();
    // reindexStartTime differs from backfillStartTime here only to show which one opens the window.
    setupPhase1Result(completedV3Row(alias, 1000L, 5000L));
    stubIndexBuilderFor(alias);
    mockEmptyAspectStream();

    UpgradeStepResult result = step.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(aspectDao, times(entityNames.size()))
        .streamAspectBatches(any(OperationContext.class), argsCaptor.capture(), any());
    List<RestoreIndicesArgs> allArgs = argsCaptor.getAllValues();
    assertEquals(
        allArgs.stream().map(args -> args.urnLike).collect(Collectors.toList()),
        entityNames.stream().map(name -> "urn:li:" + name + ":%").collect(Collectors.toList()));
    for (RestoreIndicesArgs args : allArgs) {
      assertEquals(args.gePitEpochMs, 1000L);
      // No old backing index means no dual-write start; "now" closes the window.
      assertTrue(args.lePitEpochMs > 5000L);
    }
  }

  @Test
  public void testV3ReindexRowUsesTheReindexWindow() throws Exception {
    String alias = v3Alias();
    Map<String, String> phase1State = completedV3Row(alias, null, 1000L);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, alias, 2000L);
    setupPhase1Result(phase1State);
    mockEmptyAspectStream();

    UpgradeStepResult result = step.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(aspectDao, times(v3EntityNames().size()))
        .streamAspectBatches(any(OperationContext.class), argsCaptor.capture(), any());
    for (RestoreIndicesArgs args : argsCaptor.getAllValues()) {
      assertEquals(args.gePitEpochMs, 1000L);
      assertEquals(args.lePitEpochMs, 2000L);
    }
    // A _reindex row's index carries no migration mark.
    verify(indexBuilder, never()).markMigrationComplete(any(OperationContext.class), anyString());
  }

  @Test
  public void testV3ResumeCursorIsKeyedByEntityType() throws Exception {
    String alias = v3Alias();
    List<String> entityNames = v3EntityNames();
    String entityType = entityNames.get(0);
    String resumeUrn = "urn:li:" + entityType + ":resume";
    DataHubUpgradeResult phase1Result = mock(DataHubUpgradeResult.class);
    when(phase1Result.getResult()).thenReturn(new StringMap(completedV3Row(alias, 1000L, 1000L)));
    stubIndexBuilderFor(alias);
    when(phase1Result.getState()).thenReturn(DataHubUpgradeState.SUCCEEDED);
    DataHubUpgradeResult catchUpResult = mock(DataHubUpgradeResult.class);
    when(catchUpResult.getResult())
        .thenReturn(
            new StringMap(
                Map.of(
                    alias + "." + entityType + "." + IncrementalReindexCatchUpStep.LAST_URN_KEY,
                    resumeUrn)));
    when(catchUpResult.getState()).thenReturn(DataHubUpgradeState.IN_PROGRESS);
    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenAnswer(
            invocation ->
                invocation.getArgument(1).toString().contains("BuildIndicesIncremental")
                    ? Optional.of(phase1Result)
                    : Optional.of(catchUpResult));
    mockEmptyAspectStream();

    UpgradeStepResult result = step.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(aspectDao, times(entityNames.size()))
        .streamAspectBatches(any(OperationContext.class), argsCaptor.capture(), any());
    Map<String, String> lastUrnByType =
        argsCaptor.getAllValues().stream()
            .collect(
                java.util.HashMap::new,
                (map, args) -> map.put(args.urnLike, args.lastUrn),
                Map::putAll);
    assertEquals(lastUrnByType.get("urn:li:" + entityType + ":%"), resumeUrn);
  }

  @Test
  public void testGlobalIndexCatchUpUsesUnscopedUrnLike() {
    // With the graph and system metadata on Elasticsearch, both of their indices are "global":
    // catch-up emits MCLs for ALL entities (urnLike = "%"). The expected names are the ones the
    // step used to hard-code, so the Elasticsearch services' own names must match them.
    IndexConvention indexConvention = opContext.getSearchContext().getIndexConvention();
    String graphIndexName =
        indexConvention.getIndexName(
            opContext, SearchComponent.GRAPH, ElasticSearchGraphService.INDEX_NAME);
    String systemMetadataIndexName =
        indexConvention.getIndexName(
            opContext,
            SearchComponent.SYSTEM_METADATA,
            ElasticSearchSystemMetadataService.INDEX_NAME);
    setupGlobalIndexPhase1State(graphIndexName, systemMetadataIndexName);

    IncrementalReindexCatchUpStep defaultStep =
        stepWithIndexedServices(
            List.of(
                indexedService,
                esGraphService(indexConvention),
                esSystemMetadataService(indexConvention)));

    UpgradeStepResult result = defaultStep.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);

    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(aspectDao, times(2))
        .streamAspectBatches(any(OperationContext.class), argsCaptor.capture(), any());
    assertTrue(argsCaptor.getAllValues().stream().allMatch(args -> "%".equals(args.urnLike)));
    assertEquals(
        persistedCatchUpStatus(graphIndexName),
        Optional.of(IncrementalReindexState.CatchUpStatus.COMPLETED));
    assertEquals(
        persistedCatchUpStatus(systemMetadataIndexName),
        Optional.of(IncrementalReindexState.CatchUpStatus.COMPLETED));
  }

  @Test
  public void testGraphIndexIsNotGlobalWhenGraphServiceIsNotOnElasticsearch() {
    // A graph on another backend (e.g. Neo4j) is filtered out of the indexed services, so the ES
    // graph index name is not caught up as global; the system metadata index still is.
    IndexConvention indexConvention = opContext.getSearchContext().getIndexConvention();
    String graphIndexName =
        indexConvention.getIndexName(
            opContext, SearchComponent.GRAPH, ElasticSearchGraphService.INDEX_NAME);
    String systemMetadataIndexName =
        indexConvention.getIndexName(
            opContext,
            SearchComponent.SYSTEM_METADATA,
            ElasticSearchSystemMetadataService.INDEX_NAME);
    setupGlobalIndexPhase1State(graphIndexName, systemMetadataIndexName);

    IncrementalReindexCatchUpStep nonEsGraphStep =
        stepWithIndexedServices(List.of(indexedService, esSystemMetadataService(indexConvention)));

    UpgradeStepResult result = nonEsGraphStep.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);

    // Only the system metadata index is replayed (unscoped); the graph index resolves as nothing
    // and is skipped.
    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(aspectDao, times(1))
        .streamAspectBatches(any(OperationContext.class), argsCaptor.capture(), any());
    assertEquals(argsCaptor.getValue().urnLike, "%");
    assertEquals(
        persistedCatchUpStatus(graphIndexName),
        Optional.of(IncrementalReindexState.CatchUpStatus.SKIPPED));
    assertEquals(
        persistedCatchUpStatus(systemMetadataIndexName),
        Optional.of(IncrementalReindexState.CatchUpStatus.COMPLETED));
  }

  private void setupGlobalIndexPhase1State(String... indexNames) {
    Map<String, String> phase1State = null;
    for (String indexName : indexNames) {
      phase1State =
          IncrementalReindexState.setPhase1State(
              phase1State,
              indexName,
              indexName + "_next",
              indexName + "_old",
              1000L,
              0L,
              null,
              true,
              IncrementalReindexState.Status.COMPLETED);
      phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, indexName, 2000L);
    }
    setupPhase1Result(phase1State);

    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(
                        PartitionedStream.<EbeanAspectV2>builder()
                            .delegateStream(Stream.empty())
                            .build()));
  }

  private ElasticSearchGraphService esGraphService(IndexConvention indexConvention) {
    return new ElasticSearchGraphService(
        mock(LineageRegistry.class),
        mock(ESBulkProcessor.class),
        indexConvention,
        mock(ESGraphWriteDAO.class),
        mock(ESGraphQueryDAO.class),
        indexBuilder,
        "MD5");
  }

  private ElasticSearchSystemMetadataService esSystemMetadataService(
      IndexConvention indexConvention) {
    return new ElasticSearchSystemMetadataService(
        mock(ESBulkProcessor.class),
        indexConvention,
        mock(ESSystemMetadataDAO.class),
        indexBuilder,
        "MD5",
        mock(SystemMetadataServiceConfig.class));
  }

  private IncrementalReindexCatchUpStep stepWithIndexedServices(
      List<ElasticSearchIndexed> indexedServices) {
    return new IncrementalReindexCatchUpStep(
        opContext,
        entityService,
        aspectDao,
        indexedServices,
        Set::of,
        UPGRADE_VERSION,
        new BuildIndicesConfiguration(),
        updateIndicesService,
        allEnabledConfig());
  }

  @Test
  public void testMarksDualWriteDisabledWhenRollbackNotEnabled() {
    // When rollbackDualWriteEnabled=false, catch-up should mark completed indices as
    // DUAL_WRITE_DISABLED
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 2000L);

    DataHubUpgradeResult phase1Result = mock(DataHubUpgradeResult.class);
    when(phase1Result.getResult()).thenReturn(new StringMap(phase1State));
    when(phase1Result.getState()).thenReturn(DataHubUpgradeState.SUCCEEDED);

    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Object urnArg = invocation.getArgument(1);
              if (urnArg.toString().contains("BuildIndicesIncremental")) {
                return Optional.of(phase1Result);
              }
              return Optional.empty();
            });

    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(
                        PartitionedStream.<EbeanAspectV2>builder()
                            .delegateStream(Stream.empty())
                            .build()));

    // rollbackDualWriteEnabled defaults to false in BuildIndicesConfiguration
    UpgradeStepResult result = step.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);

    // Should have called ingestProposal to persist DUAL_WRITE_DISABLED on the Phase 1 URN
    verify(entityService, atLeastOnce()).ingestProposal(eq(opContext), any(), any(), eq(false));
  }

  @Test
  public void testSuccessPersistsCatchUpStateWithResultMap() {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 2000L);

    setupPhase1Result(phase1State);

    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(
                        PartitionedStream.<EbeanAspectV2>builder()
                            .delegateStream(Stream.empty())
                            .build()));

    UpgradeStepResult result = step.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);

    ArgumentCaptor<DataHubUpgradeState> stateCaptor =
        ArgumentCaptor.forClass(DataHubUpgradeState.class);
    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> resultCaptor = ArgumentCaptor.forClass(Map.class);
    verify(upgrade, atLeastOnce())
        .setUpgradeResult(
            eq(opContext), any(), eq(entityService), stateCaptor.capture(), resultCaptor.capture());

    assertEquals(
        stateCaptor.getAllValues().get(stateCaptor.getAllValues().size() - 1),
        DataHubUpgradeState.SUCCEEDED);
    Map<String, String> finalResult =
        resultCaptor.getAllValues().get(resultCaptor.getAllValues().size() - 1);
    assertEquals(
        IncrementalReindexState.getCatchUpStatus(finalResult, INDEX_NAME),
        Optional.of(IncrementalReindexState.CatchUpStatus.COMPLETED));
    assertTrue(
        resultCaptor.getAllValues().stream().noneMatch(map -> map == null),
        "Catch-up upgrade result map must not be cleared on success");
  }

  @Test
  public void testEarlyExitWhenCatchUpAlreadyComplete() {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 2000L);

    Map<String, String> catchUpState =
        IncrementalReindexState.setCatchUpStatus(
            null, INDEX_NAME, IncrementalReindexState.CatchUpStatus.COMPLETED);

    DataHubUpgradeResult phase1Result = mock(DataHubUpgradeResult.class);
    when(phase1Result.getResult()).thenReturn(new StringMap(phase1State));
    when(phase1Result.getState()).thenReturn(DataHubUpgradeState.SUCCEEDED);

    DataHubUpgradeResult catchUpResult = mock(DataHubUpgradeResult.class);
    when(catchUpResult.getResult()).thenReturn(new StringMap(catchUpState));
    when(catchUpResult.getState()).thenReturn(DataHubUpgradeState.SUCCEEDED);

    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Object urnArg = invocation.getArgument(1);
              if (urnArg.toString().contains("BuildIndicesIncremental")) {
                return Optional.of(phase1Result);
              }
              if (urnArg.toString().contains("IncrementalReindexCatchUp")) {
                return Optional.of(catchUpResult);
              }
              return Optional.empty();
            });

    UpgradeStepResult result = step.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    verify(aspectDao, never()).streamAspectBatches(any(OperationContext.class), any(), any());
  }

  @Test
  public void testSetCatchUpStatusRoundTrip() {
    Map<String, String> state =
        IncrementalReindexState.setCatchUpStatus(
            null, INDEX_NAME, IncrementalReindexState.CatchUpStatus.SKIPPED);
    assertEquals(
        IncrementalReindexState.getCatchUpStatus(state, INDEX_NAME),
        Optional.of(IncrementalReindexState.CatchUpStatus.SKIPPED));
  }

  @Test
  public void testTimeseriesMissingOldBackingIndexSkipsCatchUp() throws Exception {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            TIMESERIES_INDEX,
            TIMESERIES_INDEX + "_next",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State =
        IncrementalReindexState.setDualWriteStartTime(phase1State, TIMESERIES_INDEX, 2000L);

    setupPhase1Result(phase1State);

    UpgradeStepResult result = step.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    verify(indexBuilder, never()).submitFilteredReindex(any(), any(), any(), any(), anyInt());
  }

  @Test
  public void testTimeseriesIndexNotFoundSkipsCatchUp() throws Exception {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            TIMESERIES_INDEX,
            TIMESERIES_INDEX + "_next",
            TIMESERIES_INDEX + "_old",
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State =
        IncrementalReindexState.setDualWriteStartTime(phase1State, TIMESERIES_INDEX, 2000L);

    setupPhase1Result(phase1State);

    ReindexConfig config = org.mockito.Mockito.mock(ReindexConfig.class);
    when(config.name()).thenReturn(TIMESERIES_INDEX);
    when(config.targetSettings()).thenReturn(Map.of("index", Map.of("number_of_shards", 1)));
    when(indexedService.buildReindexConfigs(any(), any())).thenReturn(List.of(config));
    when(indexedService.getIndexBuilder()).thenReturn(indexBuilder);
    when(indexedService.getIndexBuilder(anyString())).thenReturn(indexBuilder);
    when(indexBuilder.submitFilteredReindex(any(), any(), any(), any(QueryBuilder.class), anyInt()))
        .thenThrow(new RuntimeException("index_not_found_exception: no such index"));

    UpgradeStepResult result = step.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testUnresolvedIndexSkipsCatchUp() {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            "unknown_index_v1",
            "unknown_index_v1_next",
            "unknown_index_v1_old",
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State =
        IncrementalReindexState.setDualWriteStartTime(phase1State, "unknown_index_v1", 2000L);

    setupPhase1Result(phase1State);

    UpgradeStepResult result = step.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    verify(aspectDao, never()).streamAspectBatches(any(OperationContext.class), any(), any());
  }

  @Test
  public void testTimeseriesCatchUpCompletesSuccessfully() throws Throwable {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            TIMESERIES_INDEX,
            TIMESERIES_INDEX + "_next",
            TIMESERIES_INDEX + "_old",
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State =
        IncrementalReindexState.setDualWriteStartTime(phase1State, TIMESERIES_INDEX, 2000L);

    setupPhase1Result(phase1State);

    ReindexConfig config = org.mockito.Mockito.mock(ReindexConfig.class);
    when(config.name()).thenReturn(TIMESERIES_INDEX);
    when(config.targetSettings()).thenReturn(Map.of("index", Map.of("number_of_shards", 1)));
    when(indexedService.buildReindexConfigs(any(), any())).thenReturn(List.of(config));
    when(indexedService.getIndexBuilder()).thenReturn(indexBuilder);
    when(indexedService.getIndexBuilder(anyString())).thenReturn(indexBuilder);
    doReturn("task-1")
        .when(indexBuilder)
        .submitFilteredReindex(any(), any(), any(), any(QueryBuilder.class), anyInt());
    doReturn(Optional.empty()).when(indexBuilder).getTaskInfoByHeader(any(), any(), eq(true));
    when(indexBuilder.computeTimeoutAt()).thenReturn(System.currentTimeMillis() + 60_000L);

    BuildIndicesConfiguration configWithPoll = new BuildIndicesConfiguration();
    configWithPoll.setTaskPollIntervalSeconds(0);
    IncrementalReindexCatchUpStep timeseriesStep =
        new IncrementalReindexCatchUpStep(
            opContext,
            entityService,
            aspectDao,
            List.of(indexedService),
            Set::of,
            UPGRADE_VERSION,
            configWithPoll,
            updateIndicesService,
            allEnabledConfig());

    UpgradeStepResult result = timeseriesStep.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    verify(indexBuilder)
        .submitFilteredReindex(
            eq(opContext),
            eq(TIMESERIES_INDEX + "_old"),
            eq(TIMESERIES_INDEX + "_next"),
            any(QueryBuilder.class),
            anyInt());
  }

  @Test
  public void testTimeseriesWithoutIndexBuilderFailsAndRetries() throws Throwable {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            TIMESERIES_INDEX,
            TIMESERIES_INDEX + "_next",
            TIMESERIES_INDEX + "_old",
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State =
        IncrementalReindexState.setDualWriteStartTime(phase1State, TIMESERIES_INDEX, 2000L);

    setupPhase1Result(phase1State);
    when(indexedService.buildReindexConfigs(any(), any())).thenReturn(List.of());

    BuildIndicesConfiguration configWithPoll = new BuildIndicesConfiguration();
    configWithPoll.setTaskPollIntervalSeconds(0);
    IncrementalReindexCatchUpStep timeseriesStep =
        new IncrementalReindexCatchUpStep(
            opContext,
            entityService,
            aspectDao,
            List.of(indexedService),
            Set::of,
            UPGRADE_VERSION,
            configWithPoll,
            updateIndicesService,
            allEnabledConfig());

    UpgradeStepResult failed = timeseriesStep.executable().apply(upgradeContext);
    assertEquals(failed.result(), DataHubUpgradeState.FAILED);
    Map<String, String> afterFailure = lastPersistedCatchUpResult();
    assertEquals(
        IncrementalReindexState.getCatchUpStatus(afterFailure, TIMESERIES_INDEX),
        Optional.of(IncrementalReindexState.CatchUpStatus.FAILED));
    verify(indexBuilder, never()).submitFilteredReindex(any(), any(), any(), any(), anyInt());

    stubUpgradeResults(phase1State, afterFailure, DataHubUpgradeState.FAILED);
    ReindexConfig config = org.mockito.Mockito.mock(ReindexConfig.class);
    when(config.name()).thenReturn(TIMESERIES_INDEX);
    when(config.targetSettings()).thenReturn(Map.of("index", Map.of("number_of_shards", 1)));
    when(indexedService.buildReindexConfigs(any(), any())).thenReturn(List.of(config));
    when(indexedService.getIndexBuilder()).thenReturn(indexBuilder);
    when(indexedService.getIndexBuilder(anyString())).thenReturn(indexBuilder);
    doReturn("task-1")
        .when(indexBuilder)
        .submitFilteredReindex(any(), any(), any(), any(QueryBuilder.class), anyInt());
    doReturn(Optional.empty()).when(indexBuilder).getTaskInfoByHeader(any(), any(), eq(true));
    when(indexBuilder.computeTimeoutAt()).thenReturn(System.currentTimeMillis() + 60_000L);

    UpgradeStepResult retried = timeseriesStep.executable().apply(upgradeContext);
    assertEquals(retried.result(), DataHubUpgradeState.SUCCEEDED);
    verify(indexBuilder)
        .submitFilteredReindex(
            eq(opContext),
            eq(TIMESERIES_INDEX + "_old"),
            eq(TIMESERIES_INDEX + "_next"),
            any(QueryBuilder.class),
            anyInt());
    assertEquals(
        IncrementalReindexState.getCatchUpStatus(lastPersistedCatchUpResult(), TIMESERIES_INDEX),
        Optional.of(IncrementalReindexState.CatchUpStatus.COMPLETED));
  }

  @Test
  public void testEntityCatchUpFailureReturnsFailed() throws Exception {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 2000L);

    setupPhase1Result(phase1State);

    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenThrow(new RuntimeException("stream failed"));

    UpgradeStepResult result = step.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.FAILED);
  }

  @Test
  public void testACompletedCatchUpMarksTheIndexMigrated() throws Exception {
    String alias = v3Alias();
    setupPhase1Result(completedV3Row(alias, 1000L, 1000L));
    mockEmptyAspectStream();
    stubIndexBuilderFor(alias);

    UpgradeStepResult result = step.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    verify(indexBuilder).markMigrationComplete(opContext, alias);
  }

  @Test
  public void testIndexConfigurationsAreBuiltOnceForTheWholeCatchUp() throws Exception {
    String datasetAlias = v3AliasFor("dataset");
    String chartAlias = v3AliasFor("chart");
    Map<String, String> phase1State = completedV3Row(datasetAlias, 1000L, 1000L);
    phase1State.putAll(completedV3Row(chartAlias, 1000L, 1000L));
    setupPhase1Result(phase1State);
    mockEmptyAspectStream();

    ReindexConfig datasetConfig = mock(ReindexConfig.class);
    when(datasetConfig.name()).thenReturn(datasetAlias);
    ReindexConfig chartConfig = mock(ReindexConfig.class);
    when(chartConfig.name()).thenReturn(chartAlias);
    when(indexedService.buildReindexConfigs(any(), any()))
        .thenReturn(List.of(datasetConfig, chartConfig));
    when(indexedService.getIndexBuilder(anyString())).thenReturn(indexBuilder);

    UpgradeStepResult result = step.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    verify(indexedService, times(1)).buildReindexConfigs(any(), any());
    verify(indexBuilder).markMigrationComplete(opContext, datasetAlias);
    verify(indexBuilder).markMigrationComplete(opContext, chartAlias);
  }

  @Test
  public void testAnUnresolvedIndexDoesNotDropTheRestOfItsService() throws Exception {
    // Use two aliases that resolve to different V3 indices, so a failure on one does not drop
    // migration of the other.
    List<String> aliases = twoDistinctV3Aliases();
    String unresolvedAlias = aliases.get(0);
    String resolvedAlias = aliases.get(1);
    Map<String, String> phase1State = completedV3Row(unresolvedAlias, 1000L, 1000L);
    phase1State.putAll(completedV3Row(resolvedAlias, 1000L, 1000L));
    setupPhase1Result(phase1State);
    mockEmptyAspectStream();

    ReindexConfig unresolvedConfig = mock(ReindexConfig.class);
    when(unresolvedConfig.name()).thenReturn(unresolvedAlias);
    ReindexConfig resolvedConfig = mock(ReindexConfig.class);
    when(resolvedConfig.name()).thenReturn(resolvedAlias);
    when(indexedService.buildReindexConfigs(any(), any()))
        .thenReturn(List.of(unresolvedConfig, resolvedConfig));
    // getIndexBuilder(String) is a default method. when(...) runs it, which calls the no-arg
    // builder, so thenThrow would attach to getIndexBuilder() and the next stub would throw
    // during setup. doThrow/doReturn stub the overload itself.
    doThrow(new IllegalArgumentException("not a search index"))
        .when(indexedService)
        .getIndexBuilder(unresolvedAlias);
    doReturn(indexBuilder).when(indexedService).getIndexBuilder(resolvedAlias);

    UpgradeStepResult result = step.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    verify(indexBuilder, never())
        .markMigrationComplete(any(OperationContext.class), eq(unresolvedAlias));
    verify(indexBuilder).markMigrationComplete(opContext, resolvedAlias);
  }

  @Test
  public void testAFailedCatchUpLeavesTheIndexMarkedUnmigrated() throws Exception {
    String alias = v3Alias();
    setupPhase1Result(completedV3Row(alias, 1000L, 1000L));
    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenThrow(new RuntimeException("stream failed"));
    stubIndexBuilderFor(alias);

    UpgradeStepResult result = step.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    verify(indexBuilder, never()).markMigrationComplete(any(OperationContext.class), anyString());
  }

  @Test
  public void testAMigrationMarkThatCannotBeWrittenFailsTheIndex() throws Exception {
    String alias = v3Alias();
    setupPhase1Result(completedV3Row(alias, 1000L, 1000L));
    mockEmptyAspectStream();
    stubIndexBuilderFor(alias);
    doThrow(new IOException("put mapping refused"))
        .when(indexBuilder)
        .markMigrationComplete(opContext, alias);

    UpgradeStepResult result = step.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    assertEquals(
        IncrementalReindexState.getCatchUpStatus(lastPersistedCatchUpResult(), alias),
        Optional.of(IncrementalReindexState.CatchUpStatus.FAILED));
  }

  @Test
  public void testACompletedV3CatchUpRemovesTheTombstonesItsFillLeft() throws Exception {
    String alias = v3Alias();
    setupPhase1Result(completedV3Row(alias, 1000L, 1000L));
    mockEmptyAspectStream();
    ElasticSearchService searchService = searchServiceFor(alias);
    when(searchService.deleteV3Tombstones(opContext, alias))
        .thenReturn(ESWriteDAO.DeleteByQueryResult.builder().success(true).build());

    UpgradeStepResult result = stepWith(searchService).executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    // The window is replayed first: the cleanup must not run ahead of the replay it follows.
    InOrder order = inOrder(aspectDao, searchService);
    order
        .verify(aspectDao, times(v3EntityNames().size()))
        .streamAspectBatches(any(OperationContext.class), any(), any());
    order.verify(searchService).deleteV3Tombstones(opContext, alias);
    verify(indexBuilder).markMigrationComplete(opContext, alias);
  }

  @Test
  public void testASkippedV3CatchUpStillRemovesTheFillTombstones() throws Exception {
    // The window is empty, so there is nothing to replay, but the fill's tombstones are still
    // there and nothing can bring those entities back.
    String alias = v3Alias();
    Map<String, String> phase1State = completedV3Row(alias, null, 5000L);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, alias, 1000L);
    setupPhase1Result(phase1State);
    ElasticSearchService searchService = searchServiceFor(alias);
    when(searchService.deleteV3Tombstones(opContext, alias))
        .thenReturn(ESWriteDAO.DeleteByQueryResult.builder().success(true).build());

    UpgradeStepResult result = stepWith(searchService).executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    verify(aspectDao, never()).streamAspectBatches(any(OperationContext.class), any(), any());
    verify(searchService).deleteV3Tombstones(opContext, alias);
    assertEquals(
        IncrementalReindexState.getCatchUpStatus(lastPersistedCatchUpResult(), alias),
        Optional.of(IncrementalReindexState.CatchUpStatus.SKIPPED));
  }

  @Test
  public void testTombstonesStayWhileTheFillIsInFlight() throws Exception {
    // The fill creates only absent documents; removing a tombstone now would let it bring the
    // deleted entity back.
    String alias = v3Alias();
    Map<String, String> filling =
        IncrementalReindexState.setPhase1State(
            null,
            alias,
            alias + "_0_14_0-0_1679000000000",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    filling = IncrementalReindexState.setBackfillPending(filling, alias, alias, 1000L);
    setupPhase1Result(
        IncrementalReindexState.setIndexVersion(filling, alias, EntityIndexVersion.V3));
    mockEmptyAspectStream();
    ElasticSearchService searchService = searchServiceFor(alias);

    stepWith(searchService).executable().apply(upgradeContext);

    verify(searchService, never()).deleteV3Tombstones(any(OperationContext.class), anyString());
  }

  @Test
  public void testATombstoneCleanupThatDoesNotFinishFailsCatchUp() throws Exception {
    String alias = v3Alias();
    setupPhase1Result(completedV3Row(alias, 1000L, 1000L));
    mockEmptyAspectStream();
    ElasticSearchService searchService = searchServiceFor(alias);
    when(searchService.deleteV3Tombstones(opContext, alias))
        .thenReturn(
            ESWriteDAO.DeleteByQueryResult.builder()
                .success(false)
                .remainingDocuments(3)
                .failureReason("timed out")
                .build());

    UpgradeStepResult result = stepWith(searchService).executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.FAILED);
    // FAILED is not terminal, so the next run replays what is left and cleans up again.
    assertEquals(
        IncrementalReindexState.getCatchUpStatus(lastPersistedCatchUpResult(), alias),
        Optional.of(IncrementalReindexState.CatchUpStatus.FAILED));
    verify(indexBuilder, never()).markMigrationComplete(any(OperationContext.class), anyString());
  }

  private ElasticSearchService searchServiceFor(String indexName) throws Exception {
    ElasticSearchService searchService = mock(ElasticSearchService.class);
    ReindexConfig config = mock(ReindexConfig.class);
    when(config.name()).thenReturn(indexName);
    when(searchService.buildReindexConfigs(any(), any())).thenReturn(List.of(config));
    doReturn(indexBuilder).when(searchService).getIndexBuilder(anyString());
    return searchService;
  }

  private IncrementalReindexCatchUpStep stepWith(ElasticSearchService searchService) {
    return new IncrementalReindexCatchUpStep(
        opContext,
        entityService,
        aspectDao,
        List.of(searchService),
        Set::of,
        UPGRADE_VERSION,
        new BuildIndicesConfiguration(),
        null,
        v3OnlyConfig());
  }

  private void stubIndexBuilderFor(String indexName) throws Exception {
    ReindexConfig config = mock(ReindexConfig.class);
    when(config.name()).thenReturn(indexName);
    when(indexedService.buildReindexConfigs(any(), any())).thenReturn(List.of(config));
    when(indexedService.getIndexBuilder(anyString())).thenReturn(indexBuilder);
  }

  private String v3Alias() {
    return v3AliasFor("dataset");
  }

  private String v3AliasFor(String entityName) {
    String key = V3IndexKeys.resolve(opContext.getEntityRegistry().getEntitySpec(entityName));
    return opContext.getSearchContext().getIndexConvention().getEntityIndexNameV3(opContext, key);
  }

  private List<String> twoDistinctV3Aliases() {
    List<String> aliases =
        V3IndexKeys.groupEntitySpecs(opContext.getEntityRegistry()).values().stream()
            .map(specs -> v3AliasFor(specs.get(0).getName()))
            .distinct()
            .sorted()
            .limit(2)
            .collect(Collectors.toList());
    assertEquals(aliases.size(), 2);
    return aliases;
  }

  private List<String> v3EntityNames() {
    String key = V3IndexKeys.resolve(opContext.getEntityRegistry().getEntitySpec("dataset"));
    return V3IndexKeys.entitySpecsForKey(opContext.getEntityRegistry(), key).stream()
        .map(EntitySpec::getName)
        .sorted()
        .collect(Collectors.toList());
  }

  /** A V3 row after Phase 1 and, when {@code backfillStartTime} is given, after its fill. */
  private static Map<String, String> completedV3Row(
      String alias, Long backfillStartTime, long reindexStartTime) {
    Map<String, String> state =
        IncrementalReindexState.setPhase1State(
            null,
            alias,
            alias + "_0_14_0-0_1679000000000",
            null,
            reindexStartTime,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    if (backfillStartTime != null) {
      state = IncrementalReindexState.setBackfillPending(state, alias, alias, backfillStartTime);
      state = IncrementalReindexState.setPhase1Completed(state, alias);
    }
    return IncrementalReindexState.setIndexVersion(state, alias, EntityIndexVersion.V3);
  }

  private void mockEmptyAspectStream() {
    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            invocation ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        invocation.getArgument(2))
                    .apply(
                        PartitionedStream.<EbeanAspectV2>builder()
                            .delegateStream(Stream.empty())
                            .build()));
  }

  @Test
  public void testFailedDefinitionsReadFailsTheStepBeforeAnyIndex() {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            TIMESERIES_INDEX,
            TIMESERIES_INDEX + "_next",
            TIMESERIES_INDEX + "_old",
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State =
        IncrementalReindexState.setDualWriteStartTime(phase1State, TIMESERIES_INDEX, 2000L);
    setupPhase1Result(phase1State);
    IncrementalReindexCatchUpStep failingReadStep =
        new IncrementalReindexCatchUpStep(
            opContext,
            entityService,
            aspectDao,
            List.of(indexedService),
            () -> {
              throw new IllegalStateException("database unavailable");
            },
            UPGRADE_VERSION,
            new BuildIndicesConfiguration(),
            updateIndicesService,
            allEnabledConfig());

    assertEquals(
        failingReadStep.executable().apply(upgradeContext).result(), DataHubUpgradeState.FAILED);
    // The step fails as a whole; no index is processed or recorded as failed for it.
    verify(upgrade, never()).setUpgradeResult(any(), any(), any(), any(), any());
  }

  private void setupPhase1Result(Map<String, String> phase1State) {
    DataHubUpgradeResult phase1Result = mock(DataHubUpgradeResult.class);
    when(phase1Result.getResult()).thenReturn(new StringMap(phase1State));
    when(phase1Result.getState()).thenReturn(DataHubUpgradeState.SUCCEEDED);

    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Object urnArg = invocation.getArgument(1);
              if (urnArg.toString().contains("BuildIndicesIncremental")) {
                return Optional.of(phase1Result);
              }
              return Optional.empty();
            });
  }

  private SystemAspect createMockSystemAspect(String urnStr) {
    return createMockSystemAspect(urnStr, "testAspect");
  }

  private SystemAspect createMockSystemAspect(String urnStr, String aspectName) {
    SystemAspect aspect = mock(SystemAspect.class);
    when(aspect.getUrn()).thenReturn(UrnUtils.getUrn(urnStr));
    AspectSpec aspectSpec = mock(AspectSpec.class);
    when(aspectSpec.getName()).thenReturn(aspectName);
    when(aspect.getAspectSpec()).thenReturn(aspectSpec);
    when(aspect.getRecordTemplate()).thenReturn(null);
    SystemMetadata systemMetadata = new SystemMetadata();
    when(aspect.getSystemMetadata()).thenReturn(systemMetadata);
    return aspect;
  }

  private PartitionedStream<EbeanAspectV2> streamWithPagedAspects(int totalAspects, int pageSize) {
    return aspectsStream(totalAspects, "{}");
  }

  private PartitionedStream<EbeanAspectV2> streamWithLargePagedAspects(
      int totalAspects, int pageSize, int metadataLength) {
    return aspectsStream(totalAspects, "x".repeat(metadataLength));
  }

  private PartitionedStream<EbeanAspectV2> aspectsStream(int totalAspects, String metadata) {
    List<EbeanAspectV2> aspects = new ArrayList<>();
    Timestamp now = new Timestamp(System.currentTimeMillis());
    for (int i = 0; i < totalAspects; i++) {
      aspects.add(
          new EbeanAspectV2(
              "urn:li:dataset:ds" + i,
              "datasetProperties",
              0L,
              metadata,
              now,
              "tester",
              null,
              null));
    }
    return PartitionedStream.<EbeanAspectV2>builder().delegateStream(aspects.stream()).build();
  }

  @Test
  public void testDisabledV3CompletedRowIsSkippedWithoutFailingOrRecordingVerdict()
      throws Exception {
    String alias = v3Alias();
    setupPhase1Result(completedV3Row(alias, 1000L, 1000L));
    EntityIndexConfiguration v2Only = v2OnlyConfig();

    IncrementalReindexCatchUpStep v2OnlyStep =
        new IncrementalReindexCatchUpStep(
            opContext,
            entityService,
            aspectDao,
            List.of(indexedService),
            Set::of,
            UPGRADE_VERSION,
            new BuildIndicesConfiguration(),
            updateIndicesService,
            v2Only);

    UpgradeStepResult result = v2OnlyStep.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    verify(aspectDao, never()).streamAspectBatches(any(OperationContext.class), any(), any());
    verify(updateIndicesService, never()).deleteV3Tombstones(any(), anyString());
    verify(indexBuilder, never()).markMigrationComplete(any(OperationContext.class), anyString());
    assertTrue(
        IncrementalReindexState.getCatchUpStatus(lastPersistedCatchUpResult(), alias).isEmpty());
  }

  @Test
  public void testDisabledV3FailedRowDoesNotFailCatchUp() {
    String alias = v3Alias();
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            alias,
            alias,
            null,
            1000L,
            0L,
            null,
            false,
            IncrementalReindexState.Status.FAILED);
    setupPhase1Result(phase1State);
    EntityIndexConfiguration v2Only = v2OnlyConfig();

    IncrementalReindexCatchUpStep v2OnlyStep =
        new IncrementalReindexCatchUpStep(
            opContext,
            entityService,
            aspectDao,
            List.of(indexedService),
            Set::of,
            UPGRADE_VERSION,
            new BuildIndicesConfiguration(),
            updateIndicesService,
            v2Only);

    UpgradeStepResult result = v2OnlyStep.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
  }

  @Test
  public void testFastPathSkipsWhenOnlyDisabledV3RowsRemainUncaughtUp() throws Exception {
    String uncaughtUpV3Alias = v3Alias();
    String retiredV3Alias = "tagindex_v3";
    String retiredV3OldBacking = retiredV3Alias + "_1700000000000";
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_next",
            null,
            1000L,
            0L,
            null,
            false,
            IncrementalReindexState.Status.COMPLETED);
    phase1State.putAll(completedV3Row(uncaughtUpV3Alias, 1000L, 1000L));
    phase1State =
        IncrementalReindexState.setPhase1State(
            phase1State,
            retiredV3Alias,
            retiredV3Alias + "_next",
            retiredV3OldBacking,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State =
        IncrementalReindexState.setIndexVersion(phase1State, retiredV3Alias, EntityIndexVersion.V3);

    Map<String, String> persistedPhase1State = new HashMap<>(phase1State);
    DataHubUpgradeResult phase1Result =
        new DataHubUpgradeResult()
            .setState(DataHubUpgradeState.SUCCEEDED)
            .setResult(new StringMap(phase1State));
    Map<String, String> catchUpState =
        IncrementalReindexState.setCatchUpStatus(
            null, INDEX_NAME, IncrementalReindexState.CatchUpStatus.COMPLETED);
    catchUpState =
        IncrementalReindexState.setCatchUpStatus(
            catchUpState, retiredV3Alias, IncrementalReindexState.CatchUpStatus.COMPLETED);
    DataHubUpgradeResult prevCatchUp =
        new DataHubUpgradeResult()
            .setState(DataHubUpgradeState.SUCCEEDED)
            .setResult(new StringMap(catchUpState));
    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Object urnArg = invocation.getArgument(1);
              if (urnArg.toString().contains("BuildIndicesIncremental")) {
                return Optional.of(phase1Result);
              }
              if (urnArg.toString().contains("IncrementalReindexCatchUp")) {
                return Optional.of(prevCatchUp);
              }
              return Optional.empty();
            });
    when(entityService.getLatestEnvelopedAspect(any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              if (invocation.getArgument(2).toString().contains("BuildIndicesIncremental")) {
                DataHubUpgradeResult current =
                    new DataHubUpgradeResult()
                        .setState(DataHubUpgradeState.SUCCEEDED)
                        .setResult(new StringMap(persistedPhase1State));
                EnvelopedAspect env = new EnvelopedAspect();
                env.setValue(new com.linkedin.entity.Aspect(current.data()));
                return env;
              }
              return null;
            });
    when(entityService.ingestProposal(any(), any(), any(), anyBoolean()))
        .thenAnswer(
            invocation -> {
              com.linkedin.mxe.MetadataChangeProposal mcp = invocation.getArgument(1);
              if (mcp.getEntityUrn().toString().contains("BuildIndicesIncremental")) {
                DataHubUpgradeResult written =
                    com.linkedin.metadata.utils.GenericRecordUtils.deserializeAspect(
                        mcp.getAspect().getValue(),
                        mcp.getAspect().getContentType(),
                        DataHubUpgradeResult.class);
                persistedPhase1State.clear();
                persistedPhase1State.putAll(written.getResult());
              }
              return mock(IngestResult.class);
            });

    EntityIndexConfiguration v2Only = v2OnlyConfig();

    IncrementalReindexCatchUpStep v2OnlyStep =
        new IncrementalReindexCatchUpStep(
            opContext,
            entityService,
            aspectDao,
            List.of(indexedService),
            Set::of,
            UPGRADE_VERSION,
            new BuildIndicesConfiguration(),
            updateIndicesService,
            v2Only);

    UpgradeStepResult result = v2OnlyStep.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    verify(indexedService, never()).buildReindexConfigs(any(), any());
    assertEquals(
        IncrementalReindexState.getStatus(persistedPhase1State, retiredV3Alias),
        Optional.of(IncrementalReindexState.Status.DUAL_WRITE_DISABLED));
    assertFalse(
        IncrementalReindexWriteTargets.rollbackTargetsIn(persistedPhase1State)
            .containsKey(retiredV3Alias));
    assertEquals(
        IncrementalReindexState.getStatus(persistedPhase1State, uncaughtUpV3Alias),
        Optional.of(IncrementalReindexState.Status.COMPLETED));
    assertTrue(IncrementalReindexState.getCatchUpStatus(catchUpState, uncaughtUpV3Alias).isEmpty());
  }

  @Test
  public void testFailedV2SemanticIndexIsSkippedInV3OnlyModeWhileV3Completes() throws Exception {
    String v3 = v3Alias();
    String semanticIndex = "documentindex_v2_semantic";
    Map<String, String> phase1State = new HashMap<>(completedV3Row(v3, 1000L, 1000L));
    phase1State =
        IncrementalReindexState.setPhase1State(
            phase1State,
            semanticIndex,
            semanticIndex + "_next",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.FAILED);
    setupPhase1Result(phase1State);
    stubIndexBuilderFor(v3);

    IncrementalReindexCatchUpStep v3OnlyStep =
        new IncrementalReindexCatchUpStep(
            opContext,
            entityService,
            aspectDao,
            List.of(indexedService),
            Set::of,
            UPGRADE_VERSION,
            new BuildIndicesConfiguration(),
            updateIndicesService,
            v3OnlyConfig());

    UpgradeStepResult result = v3OnlyStep.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    verify(indexBuilder).markMigrationComplete(opContext, v3);
  }

  @Test
  public void testMainPathRetiresAlreadyCaughtUpDisabledV3Row() throws Exception {
    String retiredV3Alias = "tagindex_v3";
    String retiredV3OldBacking = retiredV3Alias + "_1700000000000";
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_next",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 2000L);
    phase1State =
        IncrementalReindexState.setPhase1State(
            phase1State,
            retiredV3Alias,
            retiredV3Alias + "_next",
            retiredV3OldBacking,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State =
        IncrementalReindexState.setIndexVersion(phase1State, retiredV3Alias, EntityIndexVersion.V3);

    Map<String, String> persistedPhase1State = new HashMap<>(phase1State);
    DataHubUpgradeResult phase1Result =
        new DataHubUpgradeResult()
            .setState(DataHubUpgradeState.SUCCEEDED)
            .setResult(new StringMap(phase1State));
    Map<String, String> prevCatchUpState =
        IncrementalReindexState.setCatchUpStatus(
            null, retiredV3Alias, IncrementalReindexState.CatchUpStatus.COMPLETED);
    DataHubUpgradeResult prevCatchUp =
        new DataHubUpgradeResult()
            .setState(DataHubUpgradeState.IN_PROGRESS)
            .setResult(new StringMap(prevCatchUpState));
    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Object urnArg = invocation.getArgument(1);
              if (urnArg.toString().contains("BuildIndicesIncremental")) {
                return Optional.of(phase1Result);
              }
              if (urnArg.toString().contains("IncrementalReindexCatchUp")) {
                return Optional.of(prevCatchUp);
              }
              return Optional.empty();
            });
    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            invocation ->
                PartitionedStream.<EbeanAspectV2>builder().delegateStream(Stream.empty()).build());
    when(entityService.getLatestEnvelopedAspect(any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              if (invocation.getArgument(2).toString().contains("BuildIndicesIncremental")) {
                DataHubUpgradeResult current =
                    new DataHubUpgradeResult()
                        .setState(DataHubUpgradeState.SUCCEEDED)
                        .setResult(new StringMap(persistedPhase1State));
                EnvelopedAspect env = new EnvelopedAspect();
                env.setValue(new com.linkedin.entity.Aspect(current.data()));
                return env;
              }
              return null;
            });
    when(entityService.ingestProposal(any(), any(), any(), anyBoolean()))
        .thenAnswer(
            invocation -> {
              com.linkedin.mxe.MetadataChangeProposal mcp = invocation.getArgument(1);
              if (mcp.getEntityUrn().toString().contains("BuildIndicesIncremental")) {
                DataHubUpgradeResult written =
                    com.linkedin.metadata.utils.GenericRecordUtils.deserializeAspect(
                        mcp.getAspect().getValue(),
                        mcp.getAspect().getContentType(),
                        DataHubUpgradeResult.class);
                persistedPhase1State.clear();
                persistedPhase1State.putAll(written.getResult());
              }
              return mock(IngestResult.class);
            });

    IncrementalReindexCatchUpStep v2OnlyStep =
        new IncrementalReindexCatchUpStep(
            opContext,
            entityService,
            aspectDao,
            List.of(indexedService),
            Set::of,
            UPGRADE_VERSION,
            new BuildIndicesConfiguration(),
            updateIndicesService,
            v2OnlyConfig());

    UpgradeStepResult result = v2OnlyStep.executable().apply(upgradeContext);

    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    assertEquals(
        IncrementalReindexState.getStatus(persistedPhase1State, retiredV3Alias),
        Optional.of(IncrementalReindexState.Status.DUAL_WRITE_DISABLED));
    assertFalse(
        IncrementalReindexWriteTargets.rollbackTargetsIn(persistedPhase1State)
            .containsKey(retiredV3Alias));
  }

  @Test
  public void testCatchUpPaginatesByCreatedOnKeysetAndResumesFromCheckpoint() throws Exception {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 5000L);
    setupPhase1Result(phase1State);

    BuildIndicesConfiguration config = new BuildIndicesConfiguration();
    config.setCatchUpSqlPageSize(2);
    config.setCatchUpFlushInterval(2);
    IncrementalReindexCatchUpStep pagedStep =
        new IncrementalReindexCatchUpStep(
            opContext,
            entityService,
            aspectDao,
            List.of(indexedService),
            Set::of,
            UPGRADE_VERSION,
            config,
            updateIndicesService,
            allEnabledConfig());

    Timestamp ts1 = Timestamp.from(java.time.Instant.ofEpochMilli(1100L));
    Timestamp ts2 = Timestamp.from(java.time.Instant.ofEpochMilli(1200L));
    Timestamp ts3 = Timestamp.from(java.time.Instant.ofEpochMilli(1300L));
    List<EbeanAspectV2> allRows =
        List.of(
            new EbeanAspectV2(
                "urn:li:dataset:ds0", "datasetProperties", 0L, "{}", ts1, "t", null, null),
            new EbeanAspectV2(
                "urn:li:dataset:ds1", "datasetProperties", 0L, "{}", ts1, "t", null, null),
            new EbeanAspectV2(
                "urn:li:dataset:ds2", "datasetProperties", 0L, "{}", ts2, "t", null, null),
            new EbeanAspectV2(
                "urn:li:dataset:ds3", "datasetProperties", 0L, "{}", ts2, "t", null, null),
            new EbeanAspectV2(
                "urn:li:dataset:ds4", "datasetProperties", 0L, "{}", ts3, "t", null, null));

    List<RestoreIndicesArgs> capturedCalls = new ArrayList<>();
    when(aspectDao.streamAspectBatches(any(OperationContext.class), any(), any()))
        .thenAnswer(
            inv -> {
              RestoreIndicesArgs a = inv.getArgument(1);
              capturedCalls.add(a);
              int startIdx = capturedCalls.size() == 1 ? 0 : capturedCalls.size() == 2 ? 2 : 4;
              int endIdx = Math.min(startIdx + a.limit, allRows.size());
              List<EbeanAspectV2> slice =
                  startIdx < allRows.size() ? allRows.subList(startIdx, endIdx) : List.of();
              return ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                      inv.getArgument(2))
                  .apply(
                      PartitionedStream.<EbeanAspectV2>builder()
                          .delegateStream(slice.stream())
                          .build());
            });

    when(entityService.alwaysProduceMCLAsync(any(), any(), any(), any(MetadataChangeLog.class)))
        .thenReturn(Pair.of(CompletableFuture.completedFuture(null), true));

    try (MockedStatic<EntityUtils> entityUtilsMock = mockStatic(EntityUtils.class)) {
      entityUtilsMock
          .when(() -> EntityUtils.toSystemAspectFromEbeanAspects(any(), any(), any()))
          .thenAnswer(
              inv -> {
                List<EbeanAspectV2> page = inv.getArgument(2);
                return page.stream()
                    .map(
                        row -> {
                          SystemAspect sa = createMockSystemAspect(row.getUrn());
                          when(sa.getAspectSpec().getName()).thenReturn(row.getAspect());
                          return sa;
                        })
                    .collect(java.util.stream.Collectors.toList());
              });

      UpgradeStepResult result = pagedStep.executable().apply(upgradeContext);
      assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);
    }

    assertEquals(capturedCalls.size(), 3, "5 rows with limit 2 should execute 3 bounded SQL pages");
    for (RestoreIndicesArgs call : capturedCalls) {
      assertTrue(call.orderByCreatedOn, "catch-up must order by createdOn to avoid filesort");
      assertEquals(call.limit, 2, "each SQL query must be bounded by LIMIT");
    }
    assertNull(capturedCalls.get(0).lastCreatedOn);
    assertEquals(capturedCalls.get(1).lastCreatedOn, ts1);
    assertEquals(capturedCalls.get(1).lastUrn, "urn:li:dataset:ds1");
    assertEquals(capturedCalls.get(1).lastAspect, "datasetProperties");
    assertEquals(capturedCalls.get(2).lastCreatedOn, ts2);
    assertEquals(capturedCalls.get(2).lastUrn, "urn:li:dataset:ds3");
    assertEquals(capturedCalls.get(2).lastAspect, "datasetProperties");

    @SuppressWarnings("unchecked")
    ArgumentCaptor<Map<String, String>> checkpointCaptor = ArgumentCaptor.forClass(Map.class);
    verify(upgrade, atLeastOnce())
        .setUpgradeResult(any(), any(), any(), any(), checkpointCaptor.capture());
    Map<String, String> lastFlushCheckpoint =
        checkpointCaptor.getAllValues().stream()
            .filter(
                m -> m.containsKey(INDEX_NAME + "." + IncrementalReindexCatchUpStep.LAST_URN_KEY))
            .reduce((first, second) -> second)
            .orElseThrow();
    assertEquals(
        lastFlushCheckpoint.get(INDEX_NAME + "." + IncrementalReindexCatchUpStep.LAST_URN_KEY),
        "urn:li:dataset:ds4");
    assertEquals(
        lastFlushCheckpoint.get(INDEX_NAME + "." + IncrementalReindexCatchUpStep.LAST_ASPECT_KEY),
        "datasetProperties");
    assertEquals(
        lastFlushCheckpoint.get(
            INDEX_NAME + "." + IncrementalReindexCatchUpStep.LAST_CREATED_ON_KEY),
        ts3.toInstant().toString());
  }

  @Test
  public void testCatchUpResumesFromCreatedOnCheckpoint() {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 5000L);

    DataHubUpgradeResult phase1Result = mock(DataHubUpgradeResult.class);
    when(phase1Result.getResult()).thenReturn(new StringMap(phase1State));
    when(phase1Result.getState()).thenReturn(DataHubUpgradeState.SUCCEEDED);

    String resumeInstantStr = "2026-12-16T00:00:01.123456Z";
    DataHubUpgradeResult prevCatchUp = mock(DataHubUpgradeResult.class);
    when(prevCatchUp.getState()).thenReturn(DataHubUpgradeState.IN_PROGRESS);
    when(prevCatchUp.getResult())
        .thenReturn(
            new StringMap(
                Map.of(
                    INDEX_NAME + "." + IncrementalReindexCatchUpStep.LAST_URN_KEY,
                    "urn:li:dataset:ds2",
                    INDEX_NAME + "." + IncrementalReindexCatchUpStep.LAST_ASPECT_KEY,
                    "datasetProperties",
                    INDEX_NAME + "." + IncrementalReindexCatchUpStep.LAST_CREATED_ON_KEY,
                    resumeInstantStr)));

    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenAnswer(
            inv ->
                inv.getArgument(1).toString().contains("BuildIndicesIncremental")
                    ? Optional.of(phase1Result)
                    : Optional.of(prevCatchUp));
    mockEmptyAspectStream();

    UpgradeStepResult result = step.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);

    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(aspectDao).streamAspectBatches(any(OperationContext.class), argsCaptor.capture(), any());
    RestoreIndicesArgs resumed = argsCaptor.getValue();
    assertTrue(resumed.orderByCreatedOn);
    assertEquals(resumed.lastCreatedOn, Timestamp.from(java.time.Instant.parse(resumeInstantStr)));
    assertEquals(resumed.lastUrn, "urn:li:dataset:ds2");
    assertEquals(resumed.lastAspect, "datasetProperties");
  }

  @Test
  public void testCatchUpFallsBackWhenCheckpointTimestampInvalid() {
    Map<String, String> phase1State =
        IncrementalReindexState.setPhase1State(
            null,
            INDEX_NAME,
            "datasetindex_v2_0_14_0-0_100",
            null,
            1000L,
            0L,
            null,
            true,
            IncrementalReindexState.Status.COMPLETED);
    phase1State = IncrementalReindexState.setDualWriteStartTime(phase1State, INDEX_NAME, 5000L);

    DataHubUpgradeResult phase1Result = mock(DataHubUpgradeResult.class);
    when(phase1Result.getResult()).thenReturn(new StringMap(phase1State));
    when(phase1Result.getState()).thenReturn(DataHubUpgradeState.SUCCEEDED);

    DataHubUpgradeResult prevCatchUp = mock(DataHubUpgradeResult.class);
    when(prevCatchUp.getState()).thenReturn(DataHubUpgradeState.IN_PROGRESS);
    when(prevCatchUp.getResult())
        .thenReturn(
            new StringMap(
                Map.of(
                    INDEX_NAME + "." + IncrementalReindexCatchUpStep.LAST_URN_KEY,
                    "urn:li:dataset:ds2",
                    INDEX_NAME + "." + IncrementalReindexCatchUpStep.LAST_CREATED_ON_KEY,
                    "not-a-timestamp")));

    when(upgrade.getUpgradeResult(any(), any(), any()))
        .thenAnswer(
            inv ->
                inv.getArgument(1).toString().contains("BuildIndicesIncremental")
                    ? Optional.of(phase1Result)
                    : Optional.of(prevCatchUp));
    mockEmptyAspectStream();

    UpgradeStepResult result = step.executable().apply(upgradeContext);
    assertEquals(result.result(), DataHubUpgradeState.SUCCEEDED);

    ArgumentCaptor<RestoreIndicesArgs> argsCaptor =
        ArgumentCaptor.forClass(RestoreIndicesArgs.class);
    verify(aspectDao).streamAspectBatches(any(OperationContext.class), argsCaptor.capture(), any());
    assertNull(
        argsCaptor.getValue().lastCreatedOn,
        "Malformed checkpoint timestamp should fall back to null so the window replays cleanly");
  }
}
