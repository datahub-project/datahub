package com.linkedin.metadata.entity.versioning;

import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MCPSideEffect;
import com.linkedin.metadata.aspect.plugins.validation.ValidationSubType;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.entity.EntityServiceAspectRetriever;
import com.linkedin.metadata.entity.EntityServiceImpl;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.storage.PrimaryStorageTestUtils;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.entity.versioning.sideeffects.VersionPropertiesSideEffect;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotWriters;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.ArrayList;
import java.util.List;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Two caller-labelled snapshot creates of one HEAD race: both checked their sortId against latest
 * before copying HEAD, and the other one committed first. The slower create's write must then fail
 * as a precondition (the create service reports STALE_LATEST) rather than commit below latest. Runs
 * the real ingest path on H2 under both locking modes, with the versioning side effect registered.
 */
public class VersionSnapshotBelowLatestRaceTest {

  private static final Urn HEAD =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,my_db.events,PROD)");
  private static final Urn SET = UrnUtils.getUrn("urn:li:versionSet:(events,dataset)");
  private static final Urn WINNER =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,my_db.events~2,PROD)");
  private static final Urn LOSER =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,my_db.events~1,PROD)");
  private static final AuditStamp STAMP =
      new AuditStamp().setTime(0L).setActor(UrnUtils.getUrn("urn:li:corpuser:datahub"));

  private EbeanAspectDao aspectDao;
  private EntityServiceImpl entityService;
  private OperationContext opContext;

  @DataProvider(name = "lockingModes")
  public Object[][] lockingModes() {
    return new Object[][] {{false}, {true}};
  }

  @AfterMethod
  public void cleanup() {
    if (aspectDao != null) {
      EbeanTestUtils.shutdownDatabaseFromAspectDao(aspectDao);
    }
  }

  @Test(dataProvider = "lockingModes")
  public void testCreateOvertakenByAConcurrentCreateFailsAndWritesNothing(boolean optimistic) {
    setUp(optimistic);
    winnerIsLatestWithSortId("002");

    for (String sortId : List.of("001", "002")) {
      final ValidationException e =
          expectThrows(ValidationException.class, () -> createSnapshot(LOSER, sortId, null));
      assertTrue(
          e.getValidationExceptionCollection()
              .getSubTypes()
              .contains(ValidationSubType.PRECONDITION),
          sortId);
      assertNull(entityService.getLatestAspect(opContext, LOSER, VERSION_PROPERTIES_ASPECT_NAME));
      assertEquals(storedSet().getLatest(), WINNER);
    }
  }

  @Test(dataProvider = "lockingModes")
  public void testCreateWhoseExpectedLatestMovedFailsEvenAboveLatest(boolean optimistic) {
    setUp(optimistic);
    winnerIsLatestWithSortId("002");

    // The request expected HEAD (no snapshot yet); the winner committed since. Its sortId sorts
    // above the winner's, so only the expectation carried on the write can refuse it.
    final ValidationException e =
        expectThrows(ValidationException.class, () -> createSnapshot(LOSER, "003", HEAD));
    assertTrue(
        e.getValidationExceptionCollection()
            .getSubTypes()
            .contains(ValidationSubType.PRECONDITION));
    assertNull(entityService.getLatestAspect(opContext, LOSER, VERSION_PROPERTIES_ASPECT_NAME));
    assertEquals(storedSet().getLatest(), WINNER);

    createSnapshot(LOSER, "003", WINNER);
    assertEquals(storedSet().getLatest(), LOSER);
  }

  @Test(dataProvider = "lockingModes")
  public void testOrdinaryVersionBelowLatestStillCommitsAndIsNotLatest(boolean optimistic) {
    setUp(optimistic);
    winnerIsLatestWithSortId("002");

    ingest(opContext, List.of(versionProperties(LOSER, "001", false, null)));

    final VersionProperties stored =
        (VersionProperties)
            entityService.getLatestAspect(opContext, LOSER, VERSION_PROPERTIES_ASPECT_NAME);
    assertNotNull(stored);
    assertFalse(Boolean.TRUE.equals(stored.isIsLatest()));
    assertEquals(storedSet().getLatest(), WINNER);
  }

  private void setUp(boolean optimistic) {
    aspectDao =
        new EbeanAspectDao(
            PrimaryStorageTestUtils.ebeanResolver(
                EbeanTestUtils.createTestServer(
                    getClass().getSimpleName() + (optimistic ? "Optimistic" : "Pessimistic"))),
            EbeanConfiguration.testDefault,
            null,
            List.of(),
            null,
            optimistic);
    aspectDao.setWritable(true);
    entityService =
        new EntityServiceImpl(
            aspectDao,
            mock(EventProducer.class),
            new PreProcessHooks(),
            new EntityServiceConfiguration().setAlwaysEmitChangeLog(false),
            null);
    entityService.setUpdateIndicesService(mock(UpdateIndicesService.class));
    final EntityRegistry registry =
        withVersionPropertiesSideEffect(TestOperationContexts.defaultEntityRegistry());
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
            ctx ->
                ((EntityServiceAspectRetriever) ctx.getAspectRetriever())
                    .setSystemOperationContext(ctx),
            null);
    assertEquals(aspectDao.isOptimisticLockingEnabled(), optimistic);
  }

  private static EntityRegistry withVersionPropertiesSideEffect(EntityRegistry base) {
    final MCPSideEffect sideEffect =
        new VersionPropertiesSideEffect()
            .setConfig(
                AspectPluginConfig.builder()
                    .className(VersionPropertiesSideEffect.class.getName())
                    .enabled(true)
                    .supportedOperations(List.of("UPSERT", "CREATE"))
                    .supportedEntityAspectNames(
                        List.of(
                            AspectPluginConfig.EntityAspectName.builder()
                                .entityName("*")
                                .aspectName(VERSION_PROPERTIES_ASPECT_NAME)
                                .build()))
                    .build());
    final List<MCPSideEffect> sideEffects = new ArrayList<>(base.getAllMCPSideEffects());
    sideEffects.add(sideEffect);
    final EntityRegistry registry = spy(base);
    doReturn(sideEffects).when(registry).getAllMCPSideEffects();
    return registry;
  }

  /** The state the winning create left: its snapshot is the set's latest. */
  private void winnerIsLatestWithSortId(String sortId) {
    final VersionSetProperties set =
        new VersionSetProperties()
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setHead(HEAD)
            .setLatest(WINNER)
            .setUrnKeyField("name");
    ingest(opContext, List.of(proposal(SET, VERSION_SET_PROPERTIES_ASPECT_NAME, set, null)));
    ingest(opContext, List.of(versionProperties(WINNER, sortId, true, null)));
    assertEquals(storedSet().getLatest(), WINNER);
  }

  /**
   * The slower create's write, as the create service sends it: marked and exempt, carrying the
   * latest its request expected when it has one.
   */
  private void createSnapshot(Urn snapshot, String sortId, Urn checkedLatest) {
    final SystemMetadata marked = new SystemMetadata();
    VersionSnapshotMarker.mark(marked, snapshot);
    if (checkedLatest != null) {
      marked
          .getProperties()
          .put(VersionSnapshotMarker.EXPECTED_LATEST_KEY, checkedLatest.toString());
    }
    ingest(
        VersionSnapshotWriters.markExempt(opContext, VersionSnapshotWriters.CREATE_SNAPSHOT_WRITER),
        List.of(versionProperties(snapshot, sortId, true, marked)));
  }

  private void ingest(OperationContext context, List<MetadataChangeProposal> proposals) {
    entityService.ingestProposal(
        context,
        AspectsBatchImpl.builder()
            .mcps(proposals, STAMP, context.getRetrieverContext())
            .build(context),
        false);
  }

  private static MetadataChangeProposal versionProperties(
      Urn urn, String sortId, boolean snapshot, SystemMetadata systemMetadata) {
    final VersionProperties properties =
        new VersionProperties()
            .setVersionSet(SET)
            .setVersion(new VersionTag().setVersionTag(urn.getId()))
            .setSortId(sortId)
            .setVersioningScheme(VersioningScheme.LEXICOGRAPHIC_STRING)
            .setIsSnapshot(snapshot);
    return proposal(urn, VERSION_PROPERTIES_ASPECT_NAME, properties, systemMetadata);
  }

  private static MetadataChangeProposal proposal(
      Urn urn, String aspectName, RecordTemplate aspect, SystemMetadata systemMetadata) {
    final MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(urn);
    mcp.setEntityType(urn.getEntityType());
    mcp.setAspectName(aspectName);
    mcp.setAspect(GenericRecordUtils.serializeAspect(aspect));
    mcp.setChangeType(ChangeType.UPSERT);
    if (systemMetadata != null) {
      mcp.setSystemMetadata(systemMetadata);
    }
    return mcp;
  }

  private VersionSetProperties storedSet() {
    return (VersionSetProperties)
        entityService.getLatestAspect(opContext, SET, VERSION_SET_PROPERTIES_ASPECT_NAME);
  }
}
