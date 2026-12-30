package com.linkedin.datahub.upgrade.system.migrations;

import static com.linkedin.metadata.Constants.SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.linkedin.datahub.upgrade.Upgrade;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeReport;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutator;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutatorChain;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.ebean.PartitionedStream;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;
import org.mockito.ArgumentCaptor;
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
  public void testEnabledChainWithMutatorsProducesTwoSteps() {
    AspectMigrationMutator mutator = mutatorFor(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME, 1L, 2L);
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
    AspectMigrationMutator mutatorV2 = mutatorFor(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME, 1L, 2L);
    AspectMigrationMutatorChain chain = new AspectMigrationMutatorChain(List.of(mutatorV2));

    MigrateAspects upgrade =
        new MigrateAspects(
            OP_CONTEXT, mockEntityService, mockAspectDao, chain, UPGRADE_VERSION, true, 100, 0, 0);

    // Migration step ID should encode the software version, not an aspect schema version
    assertEquals(upgrade.steps().get(0).id(), "migrate-aspects-" + UPGRADE_VERSION);
  }

  @Test
  public void testSweepTargetIsCurrentSchemaVersionWhenAboveLastMutator() {
    long schemaVersion =
        OP_CONTEXT
            .getEntityRegistry()
            .getAspectSpecs()
            .get(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME)
            .getSchemaVersion();

    assertEquals(
        sweepTargets(mutatorFor(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME, 1L, schemaVersion - 1)),
        Map.of(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME, schemaVersion));
  }

  @Test
  public void testAspectNotInRegistryIsSkipped() {
    assertEquals(
        sweepTargets(
                mutatorFor(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME, 1L, 2L),
                mutatorFor("unknownAspect", 1L, 2L))
            .keySet(),
        Set.of(SEARCH_TEMPLATE_PROPERTIES_ASPECT_NAME));
  }

  @Test
  public void testOnlyUnknownAspectsProducesNoSteps() {
    AspectMigrationMutatorChain chain =
        new AspectMigrationMutatorChain(List.of(mutatorFor("unknownAspect", 1L, 2L)));

    MigrateAspects upgrade =
        new MigrateAspects(
            OP_CONTEXT, mockEntityService, mockAspectDao, chain, UPGRADE_VERSION, true, 100, 0, 0);

    assertTrue(upgrade.steps().isEmpty());
  }

  // ── helpers ────────────────────────────────────────────────────────────────

  /** The target versions the sweep selects rows by. */
  @SuppressWarnings("unchecked")
  private Map<String, Long> sweepTargets(AspectMigrationMutator... mutators) {
    when(mockAspectDao.streamAspectBatchesForMigration(anyMap(), anyLong(), anyInt(), anyInt()))
        .thenReturn(
            PartitionedStream.<EbeanAspectV2>builder().delegateStream(Stream.empty()).build());
    UpgradeContext upgradeContext = mock(UpgradeContext.class);
    Upgrade upgrade = mock(Upgrade.class);
    when(upgradeContext.upgrade()).thenReturn(upgrade);
    when(upgradeContext.report()).thenReturn(mock(UpgradeReport.class));
    when(upgrade.getUpgradeResult(any(), any(), any())).thenReturn(Optional.empty());

    new MigrateAspects(
            OP_CONTEXT,
            mockEntityService,
            mockAspectDao,
            new AspectMigrationMutatorChain(List.of(mutators)),
            UPGRADE_VERSION,
            true,
            100,
            0,
            0)
        .steps()
        .get(0)
        .executable()
        .apply(upgradeContext);

    ArgumentCaptor<Map<String, Long>> targets = ArgumentCaptor.forClass(Map.class);
    verify(mockAspectDao)
        .streamAspectBatchesForMigration(targets.capture(), anyLong(), anyInt(), anyInt());
    return targets.getValue();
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
