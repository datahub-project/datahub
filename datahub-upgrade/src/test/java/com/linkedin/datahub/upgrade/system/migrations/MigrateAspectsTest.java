package com.linkedin.datahub.upgrade.system.migrations;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.datahub.util.RecordUtils;
import com.linkedin.datahub.upgrade.Upgrade;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeReport;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutator;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutatorChain;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.ebean.PartitionedStream;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class MigrateAspectsTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();

  private EntityService<?> mockEntityService;
  private AspectDao mockAspectDao;

  @BeforeMethod
  public void setup() {
    mockEntityService = mock(EntityService.class);
    mockAspectDao = mock(AspectDao.class);
  }

  private static final String UPGRADE_VERSION = "v0.14.1-abc123def456abc123def456abc123def456abc1";

  @Test
  public void testDisabledFlagProducesNoSteps() {
    AspectMigrationMutator mutator = mutatorFor("testAspect", 1L, 2L);
    AspectMigrationMutatorChain chain = new AspectMigrationMutatorChain(List.of(mutator));

    MigrateAspects upgrade =
        new MigrateAspects(
            OP_CONTEXT, mockEntityService, mockAspectDao, chain, UPGRADE_VERSION, false, 100, 0, 0);

    assertTrue(upgrade.steps().isEmpty());
  }

  @Test
  public void testEmptyChainProducesNoSteps() {
    AspectMigrationMutatorChain emptyChain = new AspectMigrationMutatorChain(List.of());

    MigrateAspects upgrade =
        new MigrateAspects(
            OP_CONTEXT,
            mockEntityService,
            mockAspectDao,
            emptyChain,
            UPGRADE_VERSION,
            true,
            100,
            0,
            0);

    assertTrue(upgrade.steps().isEmpty());
  }

  @Test
  public void testDisabledChainWithMutatorsProducesNoSteps() {
    AspectMigrationMutatorChain chain =
        new AspectMigrationMutatorChain(List.of(mutatorFor("testAspect", 1L, 2L)), false);

    MigrateAspects upgrade =
        new MigrateAspects(
            OP_CONTEXT, mockEntityService, mockAspectDao, chain, UPGRADE_VERSION, true, 100, 0, 0);

    assertTrue(upgrade.steps().isEmpty());
  }

  @Test
  public void testEnabledChainWithMutatorsProducesTwoSteps() {
    AspectMigrationMutator mutator = mutatorFor("testAspect", 1L, 2L);
    AspectMigrationMutatorChain chain = new AspectMigrationMutatorChain(List.of(mutator));

    MigrateAspects upgrade =
        new MigrateAspects(
            OP_CONTEXT, mockEntityService, mockAspectDao, chain, UPGRADE_VERSION, true, 100, 0, 0);

    assertEquals(upgrade.steps().size(), 1);
    assertNotNull(upgrade.steps().get(0));
  }

  @Test
  public void testIdIsFullyQualifiedClassName() {
    AspectMigrationMutatorChain chain = new AspectMigrationMutatorChain(List.of());

    MigrateAspects upgrade =
        new MigrateAspects(
            OP_CONTEXT, mockEntityService, mockAspectDao, chain, UPGRADE_VERSION, false, 100, 0, 0);

    assertEquals(upgrade.id(), MigrateAspects.class.getName());
  }

  @Test
  public void testStepIdEncodesUpgradeVersion() {
    AspectMigrationMutator mutatorV2 = mutatorFor("aspectA", 1L, 2L);
    AspectMigrationMutatorChain chain = new AspectMigrationMutatorChain(List.of(mutatorV2));

    MigrateAspects upgrade =
        new MigrateAspects(
            OP_CONTEXT, mockEntityService, mockAspectDao, chain, UPGRADE_VERSION, true, 100, 0, 0);

    // Migration step ID should encode the software version, not an aspect schema version
    assertEquals(upgrade.steps().get(0).id(), "migrate-aspects-" + UPGRADE_VERSION);
  }

  @Test
  public void testAspectMigratedWithEmptyPatchIsPatchedAtItsStoredVersion() {
    AspectMigrationMutator patched = mutatorFor("structuredProperties", 1L, 2L);
    when(patched.migratesWithEmptyPatch()).thenReturn(true);
    AspectMigrationMutatorChain chain =
        new AspectMigrationMutatorChain(List.of(patched, mutatorFor("corpUserKey", 1L, 2L)));
    SystemMetadata stored = SystemMetadataUtils.createDefaultSystemMetadata();
    stored.setVersion("7");
    stored.setRunId("stored-run");
    when(mockAspectDao.streamAspectBatchesForMigration(any(), eq(0L), anyInt(), anyInt()))
        .thenReturn(
            PartitionedStream.<EbeanAspectV2>builder()
                .delegateStream(
                    Stream.of(
                        row(
                            "urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)",
                            "structuredProperties",
                            "{\"properties\":[]}",
                            stored),
                        row(
                            "urn:li:corpuser:alice",
                            "corpUserKey",
                            "{\"username\":\"alice\"}",
                            stored)))
                .build());
    AtomicReference<AspectsBatchImpl> captured = new AtomicReference<>();
    doAnswer(
            inv -> {
              captured.set(inv.getArgument(1));
              return null;
            })
        .when(mockEntityService)
        .ingestProposal(any(), any(AspectsBatchImpl.class), anyBoolean());
    UpgradeContext context = mock(UpgradeContext.class);
    Upgrade upgrade = mock(Upgrade.class);
    when(context.upgrade()).thenReturn(upgrade);
    when(context.report()).thenReturn(mock(UpgradeReport.class));
    when(upgrade.getUpgradeResult(any(), any(), any())).thenReturn(Optional.empty());

    new MigrateAspects(
            OP_CONTEXT, mockEntityService, mockAspectDao, chain, UPGRADE_VERSION, true, 100, 0, 0)
        .steps()
        .get(0)
        .executable()
        .apply(context);

    Map<String, BatchItem> items =
        captured.get().getItems().stream()
            .collect(Collectors.toMap(BatchItem::getAspectName, Function.identity()));
    PatchItemImpl patch = (PatchItemImpl) items.get("structuredProperties");
    assertEquals(patch.getChangeType(), ChangeType.PATCH);
    assertTrue(patch.getPatch().toJsonArray().isEmpty());
    assertEquals(patch.getSystemMetadata().getRunId(), "stored-run");
    assertEquals(patch.getSystemMetadata().getVersion(), "7");
    assertEquals(patch.getSystemMetadata().getProperties().get(APP_SOURCE), SYSTEM_UPDATE_SOURCE);
    assertEquals(patch.getHeader(HTTP_HEADER_IF_VERSION_MATCH).orElse(null), "7");
    assertEquals(items.get("corpUserKey").getChangeType(), ChangeType.UPSERT);
  }

  // ── helpers ────────────────────────────────────────────────────────────────

  private static EbeanAspectV2 row(
      String urn, String aspectName, String metadata, SystemMetadata systemMetadata) {
    return new EbeanAspectV2(
        urn,
        aspectName,
        0L,
        metadata,
        new Timestamp(1_000L),
        "urn:li:corpuser:datahub",
        null,
        RecordUtils.toJsonString(systemMetadata));
  }

  private static AspectMigrationMutator mutatorFor(
      String aspectName, long sourceVersion, long targetVersion) {
    AspectMigrationMutator m = mock(AspectMigrationMutator.class);
    when(m.getAspectName()).thenReturn(aspectName);
    when(m.getSourceVersion()).thenReturn(sourceVersion);
    when(m.getTargetVersion()).thenReturn(targetVersion);
    return m;
  }
}
