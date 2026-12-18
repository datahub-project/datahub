package com.linkedin.metadata.entity;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.datahub.util.RecordUtils;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MCPSideEffect;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.ebean.PassThroughScopedTransactionFactory;
import com.linkedin.metadata.entity.ebean.PlainAspectTableResolver;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.storage.PrimaryStorageTestUtils;
import com.linkedin.metadata.entity.versioning.sideeffects.LifecycleVersionSideEffect;
import com.linkedin.metadata.entity.versioning.sideeffects.VersionPropertiesSideEffect;
import com.linkedin.metadata.entity.versioning.sideeffects.VersionSetSideEffect;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.run.AspectRowSummary;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.ebean.Database;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * How many rows and change logs a versionProperties write makes through the real write path, with
 * the versioning side effects registered: one per real change. The side effect decides a written
 * version's isLatest on the write itself, so an unchanged re-send writes nothing, and every change
 * log already carries the flag (default search never sees an unflagged older version).
 *
 * <p>Also: a rollback's re-sends go out only after every row of the rollback is rolled back.
 */
public class VersionPropertiesWriteShapeTest {

  private static final Urn SET = UrnUtils.getUrn("urn:li:versionSet:(write-shape,dataset)");
  private static final Urn V1 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,write-shape-v1,PROD)");
  private static final Urn V2 =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,write-shape-v2,PROD)");
  private static final Urn ACTOR = UrnUtils.getUrn("urn:li:corpuser:datahub");

  private EntityServiceImpl entityService;
  private OperationContext opContext;
  private EventProducer producer;
  private Database server;
  private long time = 1000L;

  /** Proposals the producer was handed and the consumer hasn't applied yet, oldest first. */
  private final Deque<MCPItem> unconsumed = new ArrayDeque<>();

  /** What the producer was handed while a rollback ran, in order ("MCL ..." or "MCP ..."). */
  private final List<String> produced = new ArrayList<>();

  /**
   * While set, the consumer runs alongside the rollback, one row behind: the proposals queued by
   * the time a row's change log is produced are applied when the next row's change log is.
   */
  private boolean consumerAlongsideRollback;

  private int readyToConsume;

  private boolean consuming;

  @BeforeMethod
  public void setup() {
    server = EbeanTestUtils.createTestServer(getClass().getSimpleName());
    final EbeanAspectDao aspectDao =
        new EbeanAspectDao(
            PrimaryStorageTestUtils.ebeanResolver(server),
            EbeanConfiguration.testDefault,
            null,
            List.of(),
            null,
            new PlainAspectTableResolver(),
            new PassThroughScopedTransactionFactory(server));
    producer = mock(EventProducer.class);
    unconsumed.clear();
    produced.clear();
    consumerAlongsideRollback = false;
    readyToConsume = 0;
    when(producer.produceMetadataChangeLog(any(OperationContext.class), any(), any(), any()))
        .thenAnswer(
            i -> {
              final MetadataChangeLog mcl = i.getArgument(3);
              if (consumerAlongsideRollback && !consuming) {
                produced.add("MCL " + mcl.getEntityUrn() + " " + mcl.getAspectName());
                consume(readyToConsume);
                readyToConsume = unconsumed.size();
              }
              return CompletableFuture.completedFuture(null);
            });
    when(producer.produceMetadataChangeProposal(
            any(OperationContext.class), any(Urn.class), any(MCPItem.class)))
        .thenAnswer(
            i -> {
              final MCPItem item = i.getArgument(2);
              if (consumerAlongsideRollback && !consuming) {
                produced.add("MCP " + item.getUrn() + " " + item.getAspectName());
              }
              unconsumed.add(item);
              return CompletableFuture.completedFuture(null);
            });
    entityService =
        new EntityServiceImpl(
            aspectDao,
            producer,
            new PreProcessHooks(),
            new EntityServiceConfiguration().setAlwaysEmitChangeLog(false),
            mock(MetricUtils.class));
    entityService.setUpdateIndicesService(mock(UpdateIndicesService.class));
    // Keep history rows, as production retention does.
    final RetentionService retention = mock(RetentionService.class);
    when(retention.getMaxVersionsToKeepForWrite(any(), any(), any())).thenReturn(20);
    entityService.setRetentionService(retention);

    final EntityRegistry base = TestOperationContexts.defaultEntityRegistry();
    final List<MCPSideEffect> sideEffects =
        base.getAllMCPSideEffects().stream()
            .filter(s -> !s.getClass().getPackageName().contains(".versioning."))
            .collect(Collectors.toCollection(ArrayList::new));
    sideEffects.add(
        new VersionPropertiesSideEffect()
            .setConfig(
                config(
                    VersionPropertiesSideEffect.class,
                    List.of(
                        aspect("*", VERSION_PROPERTIES_ASPECT_NAME),
                        aspect("*", STATUS_ASPECT_NAME),
                        aspect(VERSION_SET_ENTITY_NAME, VERSION_SET_PROPERTIES_ASPECT_NAME)))));
    sideEffects.add(
        new LifecycleVersionSideEffect()
            .setConfig(
                config(
                    LifecycleVersionSideEffect.class,
                    List.of(
                        aspect("*", STATUS_ASPECT_NAME),
                        aspect("*", VERSION_PROPERTIES_ASPECT_NAME)))));
    sideEffects.add(
        new VersionSetSideEffect()
            .setConfig(
                config(
                    VersionSetSideEffect.class,
                    List.of(aspect(VERSION_SET_ENTITY_NAME, VERSION_SET_PROPERTIES_ASPECT_NAME)))));
    final List<AspectPayloadValidator> validators =
        base.getAllAspectPayloadValidators().stream()
            .filter(v -> !v.getClass().getPackageName().contains(".versioning."))
            .collect(Collectors.toList());
    final EntityRegistry registry = spy(base);
    doReturn(sideEffects).when(registry).getAllMCPSideEffects();
    doReturn(validators).when(registry).getAllAspectPayloadValidators();
    opContext =
        TestOperationContexts.systemContext(
            null,
            null,
            null,
            () -> registry,
            () ->
                RetrieverContext.builder()
                    .aspectRetriever(
                        EntityServiceAspectRetriever.builder()
                            .entityService(entityService)
                            .entityRegistry(registry)
                            .build())
                    .cachingAspectRetriever(
                        TestOperationContexts.emptyActiveUsersAspectRetriever(() -> registry))
                    .graphRetriever(GraphRetriever.EMPTY)
                    .searchRetriever(SearchRetriever.EMPTY)
                    .build(),
            null,
            c ->
                ((EntityServiceAspectRetriever) c.getAspectRetriever())
                    .setSystemOperationContext(c),
            null);
  }

  @Test
  public void testEachVersionPropertiesChangeIsOneRowAndOneFlaggedChangeLog() {
    // 1. First link: one row, one change log, already flagged latest.
    link(V1, "a", "run-1");
    assertEquals(rows(V1), 1, "rows of v1");
    assertEquals(flagsLogged(V1), List.of(Boolean.TRUE));
    final long v1Version = rowVersion(V1);

    // 2. Identical re-send: no history row, no change log, and the row's version doesn't move.
    link(V1, "a", "run-2");
    assertEquals(rows(V1), 1, "an unchanged re-send adds no history row");
    assertEquals(flagsLogged(V1), List.of(Boolean.TRUE), "and no change log");
    assertEquals(rowVersion(V1), v1Version);

    // 3. A higher version: one write on each version, each change log flagged.
    link(V2, "b", "run-3");
    assertEquals(rows(V2), 1, "rows of v2");
    assertEquals(flagsLogged(V2), List.of(Boolean.TRUE));
    assertEquals(rows(V1), 2, "v1 gains exactly one history row");
    assertEquals(flagsLogged(V1), List.of(Boolean.TRUE, Boolean.FALSE));
    assertTrue(rowVersion(V1) > v1Version, "the row's version never goes down");
  }

  /**
   * Run A writes v2 soft-deleted; run B restores and links it, so B also owns v1's flag and the
   * set's pointer. Rolling back B restores v2's status (hidden) before it removes v2's link. A
   * re-send applied in that window must not write v2's row (a flag write with another run id keeps
   * the link: the rollback then skips the row). So the re-sends go out only after every row is
   * rolled back, and are built from the final rows: none for v2, one for v1.
   */
  @Test
  public void testRollbackSendsItsResendsAfterEveryRowIsRolledBack() {
    final Urn set = UrnUtils.getUrn("urn:li:versionSet:(rollback-order,dataset)");
    final Urn v1 = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rollback-v1,PROD)");
    final Urn v2 = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,rollback-v2,PROD)");
    link(set, v1, "a", "setup");
    consume();
    writeStatus(v2, true, "A");
    consume();
    writeStatus(v2, false, "B");
    link(set, v2, "b", "B");
    consume();
    assertEquals(storedSet(set).getLatest(), v2, "B made v2 latest");

    // Rows of run B as the rollback lists them: by urn, then aspect.
    final List<AspectRowSummary> rows =
        List.of(
            row(v1, VERSION_PROPERTIES_ASPECT_NAME),
            row(v2, STATUS_ASPECT_NAME),
            row(v2, VERSION_PROPERTIES_ASPECT_NAME),
            row(set, VERSION_SET_PROPERTIES_ASPECT_NAME));
    consumerAlongsideRollback = true;
    entityService.rollbackRun(opContext, rows, "B", true);
    consumerAlongsideRollback = false;
    final List<String> resends = new ArrayList<>(produced);
    resends.removeIf(e -> e.startsWith("MCL "));
    consume();

    assertNull(storedVersionProperties(v2), "the rollback removed v2's link");
    assertEquals(storedSet(set).getLatest(), v1);
    assertEquals(storedVersionProperties(v1).isIsLatest(), Boolean.TRUE);

    // Every row's change log is produced before the first re-send.
    final int lastChangeLog =
        produced.stream()
            .filter(e -> e.startsWith("MCL "))
            .mapToInt(produced::lastIndexOf)
            .max()
            .orElse(-1);
    final int firstResend =
        produced.stream()
            .filter(e -> e.startsWith("MCP "))
            .mapToInt(produced::indexOf)
            .min()
            .orElse(-1);
    assertEquals(
        produced.stream().filter(e -> e.startsWith("MCL ")).count(), 4L, "one change log per row");
    assertTrue(firstResend > lastChangeLog, "re-sends after every row: " + produced);
    assertEquals(
        resends,
        List.of("MCP " + v1 + " " + VERSION_PROPERTIES_ASPECT_NAME),
        "one re-send of v1, none of v2");
  }

  /** Applies the produced proposals, as the MCP consumer would; a refused one is dropped. */
  private void consume() {
    consume(Integer.MAX_VALUE);
  }

  /** Applies the {@code count} oldest produced proposals. */
  private void consume(int count) {
    if (consuming) {
      return;
    }
    consuming = true;
    try {
      for (int applied = 0; applied < count && !unconsumed.isEmpty(); applied++) {
        final MCPItem item = unconsumed.poll();
        try {
          entityService.ingestProposal(
              opContext,
              AspectsBatchImpl.builder()
                  .mcps(
                      List.of(item.getMetadataChangeProposal()),
                      new AuditStamp().setTime(time).setActor(ACTOR),
                      opContext.getRetrieverContext())
                  .build(opContext),
              false);
        } catch (RuntimeException e) {
          // The consumer logs a refused proposal and moves on.
        }
      }
    } finally {
      consuming = false;
    }
  }

  private void writeStatus(Urn urn, boolean removed, String runId) {
    time += 1000L;
    entityService.ingestProposal(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(
                List.of(
                    ChangeItemImpl.builder()
                        .urn(urn)
                        .aspectName(STATUS_ASPECT_NAME)
                        .recordTemplate(new Status().setRemoved(removed))
                        .auditStamp(new AuditStamp().setTime(time).setActor(ACTOR))
                        .systemMetadata(new SystemMetadata().setRunId(runId).setLastObserved(time))
                        .build(opContext.getAspectRetriever())))
            .build(opContext),
        false);
  }

  private static AspectRowSummary row(Urn urn, String aspectName) {
    return new AspectRowSummary().setUrn(urn.toString()).setAspectName(aspectName);
  }

  private VersionProperties storedVersionProperties(Urn urn) {
    return (VersionProperties)
        entityService.getLatestAspect(opContext, urn, VERSION_PROPERTIES_ASPECT_NAME);
  }

  private VersionSetProperties storedSet(Urn set) {
    return (VersionSetProperties)
        entityService.getLatestAspect(opContext, set, VERSION_SET_PROPERTIES_ASPECT_NAME);
  }

  private void link(Urn urn, String sortId, String runId) {
    link(SET, urn, sortId, runId);
  }

  private void link(Urn set, Urn urn, String sortId, String runId) {
    time += 1000L;
    final VersionProperties properties =
        new VersionProperties()
            .setVersionSet(set)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setVersion(new VersionTag().setVersionTag(sortId))
            .setSortId(sortId);
    entityService.ingestProposal(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(
                List.of(
                    ChangeItemImpl.builder()
                        .urn(urn)
                        .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
                        .recordTemplate(properties)
                        .auditStamp(new AuditStamp().setTime(time).setActor(ACTOR))
                        .systemMetadata(new SystemMetadata().setRunId(runId).setLastObserved(time))
                        .build(opContext.getAspectRetriever())))
            .build(opContext),
        false);
  }

  /** Stored rows (the latest and its history) of {@code urn}'s versionProperties. */
  private int rows(Urn urn) {
    return storedRows(urn).size();
  }

  /** systemMetadata.version of the latest row (version 0). */
  private long rowVersion(Urn urn) {
    final EbeanAspectV2 latest =
        storedRows(urn).stream()
            .filter(r -> r.getKey().getVersion() == 0)
            .findFirst()
            .orElseThrow();
    return Long.parseLong(
        RecordUtils.toRecordTemplate(SystemMetadata.class, latest.getSystemMetadata())
            .getVersion());
  }

  private List<EbeanAspectV2> storedRows(Urn urn) {
    return server
        .find(EbeanAspectV2.class)
        .where()
        .eq("key.urn", urn.toString())
        .eq("key.aspect", VERSION_PROPERTIES_ASPECT_NAME)
        .findList();
  }

  /** The isLatest of every versionProperties change log of {@code urn}, in order. */
  private List<Boolean> flagsLogged(Urn urn) {
    return mockingDetails(producer).getInvocations().stream()
        .filter(i -> i.getMethod().getName().equals("produceMetadataChangeLog"))
        .map(i -> (MetadataChangeLog) i.getArgument(3))
        .filter(mcl -> VERSION_PROPERTIES_ASPECT_NAME.equals(mcl.getAspectName()))
        .filter(mcl -> urn.equals(mcl.getEntityUrn()))
        .map(
            mcl -> {
              assertNotNull(mcl.getAspect());
              final VersionProperties logged =
                  RecordUtils.toRecordTemplate(
                      VersionProperties.class,
                      mcl.getAspect().getValue().asString(StandardCharsets.UTF_8));
              return logged.hasIsLatest() ? logged.isIsLatest() : null;
            })
        .collect(Collectors.toList());
  }

  private static AspectPluginConfig.EntityAspectName aspect(String entity, String aspect) {
    return AspectPluginConfig.EntityAspectName.builder()
        .entityName(entity)
        .aspectName(aspect)
        .build();
  }

  private static AspectPluginConfig config(
      Class<?> clazz, List<AspectPluginConfig.EntityAspectName> aspects) {
    return AspectPluginConfig.builder()
        .className(clazz.getName())
        .enabled(true)
        .supportedOperations(List.of("CREATE", "CREATE_ENTITY", "UPSERT", "PATCH", "RESTATE"))
        .supportedEntityAspectNames(aspects)
        .build();
  }
}
