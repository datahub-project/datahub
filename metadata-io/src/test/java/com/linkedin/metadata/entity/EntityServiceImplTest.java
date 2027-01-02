package com.linkedin.metadata.entity;

import static com.linkedin.metadata.Constants.*;
import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.entity.EntityServiceTest.TEST_AUDIT_STAMP;
import static com.linkedin.metadata.telemetry.OpenTelemetryKeyConstants.EVENT_TYPE_ATTR;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

import com.codahale.metrics.Counter;
import com.codahale.metrics.MetricRegistry;
import com.datahub.authorization.config.ViewAuthorizationConfiguration;
import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.Status;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.DataTemplateUtil;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.dataset.DatasetProfile;
import com.linkedin.dataset.UpstreamLineage;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.identity.CorpUserInfo;
import com.linkedin.metadata.AspectGenerationUtils;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.batch.PatchMCP;
import com.linkedin.metadata.aspect.patch.builder.OwnershipPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.StructuredPropertyDefinitionPatchBuilder;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.datahubusage.DataHubUsageEventType;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.ebean.EbeanSystemAspect;
import com.linkedin.metadata.entity.ebean.PartitionedStream;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.DeleteItemImpl;
import com.linkedin.metadata.entity.restoreindices.RestoreIndicesArgs;
import com.linkedin.metadata.entity.restoreindices.RestoreIndicesResult;
import com.linkedin.metadata.entity.retention.buffer.RetentionBuffer;
import com.linkedin.metadata.entity.validation.UnknownReferenceAddedException;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.key.CorpUserKey;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.ListUrnsResult;
import com.linkedin.metadata.run.AspectRowSummary;
import com.linkedin.metadata.schemafields.sideeffects.SchemaFieldSideEffect;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.PegasusUtils;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataGuard;
import com.linkedin.metadata.utils.UnknownDataHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingModes;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.schema.OtherSchema;
import com.linkedin.schema.SchemaField;
import com.linkedin.schema.SchemaFieldArray;
import com.linkedin.schema.SchemaFieldDataType;
import com.linkedin.schema.SchemaMetadata;
import com.linkedin.schema.StringType;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyKey;
import com.linkedin.structured.StructuredPropertySettings;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.OperationContextConfig;
import io.datahubproject.metadata.context.ReadPreference;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.trace.Tracer;
import jakarta.persistence.EntityNotFoundException;
import java.net.URISyntaxException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class EntityServiceImplTest {

  /**
   * The unknown-data handlings a deployment can select with its flags: strict (flags off), both
   * kinds tolerated, and each kind alone.
   */
  @DataProvider(name = "unknownDataHandlingModes")
  public static Object[][] unknownDataHandlingModes() {
    return new Object[][] {
      {StrictHandling.INSTANCE},
      {TolerantHandling.INSTANCE},
      {TolerantHandling.of(true, false, entityType -> true)},
      {TolerantHandling.of(false, true, entityType -> true)},
    };
  }

  private final AuditStamp TEST_AUDIT_STAMP = AspectGenerationUtils.createAuditStamp();
  private final OperationContext opContext =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private final EntityRegistry testEntityRegistry = opContext.getEntityRegistry();

  private static final Urn TEST_URN = UrnUtils.getUrn("urn:li:corpuser:EntityServiceImplTest");

  private EventProducer mockEventProducer;
  private Status oldAspect;
  private Status newAspect;
  private EntityServiceImpl entityService;
  private MetadataChangeProposal testMCP;
  private AspectDao mockAspectDao;
  private final MetricUtils metricUtils = mock(MetricUtils.class);

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @BeforeMethod
  public void setup() throws Exception {
    mockEventProducer = mock(EventProducer.class);
    mockAspectDao = mock(AspectDao.class);

    // Initialize common test objects
    entityService =
        new EntityServiceImpl(
            mock(AspectDao.class),
            mockEventProducer,
            mock(PreProcessHooks.class),
            testConfig(),
            metricUtils);

    // Create test aspects
    oldAspect = new Status().setRemoved(false);
    newAspect = new Status().setRemoved(true);

    testMCP =
        new MetadataChangeProposal()
            .setEntityUrn(TEST_URN)
            .setEntityType(TEST_URN.getEntityType())
            .setAspectName(STATUS_ASPECT_NAME)
            .setAspect(GenericRecordUtils.serializeAspect(newAspect));

    when(mockEventProducer.produceMetadataChangeLog(
            any(OperationContext.class), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(null));
  }

  @Test
  public void testApplyUpsertNoOp() throws Exception {
    // Set up initial system metadata
    SystemMetadata initialMetadata = new SystemMetadata();
    initialMetadata.setRunId("run-1");
    initialMetadata.setVersion("1");
    initialMetadata.setLastObserved(1000L);

    // Create initial aspect that will be stored in database
    CorpUserInfo originalInfo = AspectGenerationUtils.createCorpUserInfo("test@test.com");
    EbeanAspectV2 databaseAspectV2 =
        new EbeanAspectV2(
            "urn:li:corpuser:test", // urn
            "corpUserInfo", // aspect name
            0L, // version
            RecordUtils.toJsonString(originalInfo), // metadata
            new Timestamp(TEST_AUDIT_STAMP.getTime()), // createdOn
            TEST_AUDIT_STAMP.getActor().toString(), // createdBy
            null, // createdFor
            RecordUtils.toJsonString(initialMetadata) // systemMetadata
            );

    // Create the latest aspect that includes database reference
    SystemAspect latestAspect =
        EbeanSystemAspect.builder().forUpdate(databaseAspectV2, testEntityRegistry);

    // Create change with same content but updated metadata
    SystemMetadata newMetadata = new SystemMetadata();
    newMetadata.setRunId("run-2");
    newMetadata.setLastObserved(2000L);

    ChangeMCP changeMCP =
        ChangeItemImpl.builder()
            .urn(UrnUtils.getUrn("urn:li:corpuser:test"))
            .aspectName("corpUserInfo")
            .recordTemplate(originalInfo.copy()) // Same content, different instance
            .systemMetadata(newMetadata)
            .auditStamp(TEST_AUDIT_STAMP)
            .nextAspectVersion(2)
            .build(opContext.getAspectRetriever());

    // Apply upsert
    SystemAspect result =
        EntityServiceImpl.applyUpsert(
            changeMCP, latestAspect, Collections.emptyList(), null, opContext);

    // Verify metadata was updated but content remained same
    assertEquals(changeMCP.getNextAspectVersion(), 1, "1 which is then incremented back to 2");
    assertEquals(result.getSystemMetadata().getVersion(), "1");
    assertEquals(initialMetadata.getVersion(), "1");
    assertEquals(latestAspect.getSystemMetadataVersion().get(), 1L);
    assertNull(newMetadata.getVersion());

    assertEquals(result.getSystemMetadata().getRunId(), "run-2");
    assertEquals(result.getSystemMetadata().getLastRunId(), "run-1");
    assertEquals(result.getSystemMetadata().getLastObserved(), 2000L);
    assertTrue(DataTemplateUtil.areEqual(result.getRecordTemplate(), originalInfo));
  }

  private static final Urn OWNED_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,owned,PROD)");
  private static final Urn ALICE = UrnUtils.getUrn("urn:li:corpuser:alice");
  private static final Urn NEWER_BOT = UrnUtils.getUrn("urn:li:entityFromNewerBuild:bot1");

  private Ownership ownershipOf(final Urn... owners) {
    final OwnerArray ownerArray = new OwnerArray();
    for (Urn owner : owners) {
      ownerArray.add(new Owner().setOwner(owner).setType(OwnershipType.DATAOWNER));
    }
    return new Ownership().setOwners(ownerArray).setLastModified(TEST_AUDIT_STAMP);
  }

  private SystemAspect storedOwnership(final Ownership stored) {
    final SystemMetadata metadata = new SystemMetadata().setRunId("run-1").setVersion("1");
    return EbeanSystemAspect.builder()
        .forUpdate(
            new EbeanAspectV2(
                OWNED_DATASET.toString(),
                OWNERSHIP_ASPECT_NAME,
                0L,
                RecordUtils.toJsonString(stored),
                new Timestamp(TEST_AUDIT_STAMP.getTime()),
                TEST_AUDIT_STAMP.getActor().toString(),
                null,
                RecordUtils.toJsonString(metadata)),
            testEntityRegistry);
  }

  private ChangeMCP ownershipWrite(final Ownership request) {
    return ChangeItemImpl.builder()
        .urn(OWNED_DATASET)
        .aspectName(OWNERSHIP_ASPECT_NAME)
        .recordTemplate(request)
        .systemMetadata(new SystemMetadata().setRunId("run-2"))
        .auditStamp(TEST_AUDIT_STAMP)
        .nextAspectVersion(2)
        .build(opContext.getAspectRetriever());
  }

  @Test
  public void testApplyUpsertOfWhatWasReadKeepsStoredUnknownReferences() {
    // After a rollback a read drops the owner of an entity type only the newer version knows;
    // writing back what was read must keep it, and write no new version.
    final SystemAspect latestAspect = storedOwnership(ownershipOf(ALICE, NEWER_BOT));
    final ChangeMCP changeMCP = ownershipWrite(ownershipOf(ALICE));

    final SystemAspect result =
        EntityServiceImpl.applyUpsert(
            changeMCP, latestAspect, Collections.emptyList(), null, opContext);

    assertEquals(changeMCP.getNextAspectVersion(), 1);
    assertTrue(
        DataTemplateUtil.areEqual(result.getRecordTemplate(), ownershipOf(ALICE, NEWER_BOT)));
  }

  @Test
  public void testApplyUpsertRejectsAnAddedUnknownReference() {
    final SystemAspect latestAspect = storedOwnership(ownershipOf(ALICE));
    final ChangeMCP changeMCP = ownershipWrite(ownershipOf(ALICE, NEWER_BOT));

    assertThrows(
        ValidationException.class,
        () ->
            EntityServiceImpl.applyUpsert(
                changeMCP, latestAspect, Collections.emptyList(), null, opContext));
  }

  private static final Urn PROPERTY_URN = UrnUtils.getUrn("urn:li:structuredProperty:fieldsFromN");

  /**
   * A stored row holding {@code stored} as written, fields this version doesn't define included,
   * written at this version's schema version of the aspect (a newer version that only added fields
   * keeps the same schema version).
   */
  private SystemAspect storedRow(final String aspectName, final RecordTemplate stored) {
    return storedRow(aspectName, stored, currentSchemaVersion(aspectName));
  }

  private long currentSchemaVersion(final String aspectName) {
    return testEntityRegistry
        .getEntitySpec(STRUCTURED_PROPERTY_ENTITY_NAME)
        .getAspectSpec(aspectName)
        .getSchemaVersion();
  }

  /** As above, written at {@code schemaVersion}; null for a row with none recorded. */
  private SystemAspect storedRow(
      final String aspectName, final RecordTemplate stored, @Nullable final Long schemaVersion) {
    final SystemMetadata systemMetadata = new SystemMetadata().setRunId("run-1").setVersion("1");
    if (schemaVersion != null) {
      systemMetadata.setSchemaVersion(schemaVersion);
    }
    return EbeanSystemAspect.builder()
        .forUpdate(
            new EbeanAspectV2(
                PROPERTY_URN.toString(),
                aspectName,
                0L,
                RecordUtils.toJsonString(stored),
                new Timestamp(TEST_AUDIT_STAMP.getTime()),
                TEST_AUDIT_STAMP.getActor().toString(),
                null,
                RecordUtils.toJsonString(systemMetadata)),
            testEntityRegistry);
  }

  private ChangeMCP propertyWrite(final String aspectName, final RecordTemplate request) {
    return ChangeItemImpl.builder()
        .urn(PROPERTY_URN)
        .aspectName(aspectName)
        .recordTemplate(request)
        .systemMetadata(new SystemMetadata().setRunId("run-2"))
        .auditStamp(TEST_AUDIT_STAMP)
        .nextAspectVersion(2)
        .build(opContext.getAspectRetriever());
  }

  private static StructuredPropertySettings settingsWithFieldFromN() {
    final StructuredPropertySettings settings =
        new StructuredPropertySettings().setShowInSearchFilters(true).setIsHidden(false);
    settings.data().put("badgeColorFromN", "#E5484D");
    return settings;
  }

  @Test(dataProvider = "unknownDataHandlingModes")
  public void testApplyUpsertKeepsStoredUnknownFields(UnknownDataHandling mode) {
    UnknownDataHandlingsForTests.use(mode);
    final SystemAspect latestAspect =
        storedRow(STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME, settingsWithFieldFromN());
    final ChangeMCP changeMCP =
        propertyWrite(
            STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME,
            new StructuredPropertySettings().setShowInSearchFilters(false).setIsHidden(false));

    final SystemAspect result =
        EntityServiceImpl.applyUpsert(
            changeMCP, latestAspect, Collections.emptyList(), null, opContext);

    final StructuredPropertySettings written =
        (StructuredPropertySettings) result.getRecordTemplate();
    assertFalse(written.isShowInSearchFilters());
    if (!mode.toleratesUnknownEnum()) {
      // As before: the write drops the field only a newer version defines.
      assertNull(written.data().get("badgeColorFromN"));
      return;
    }
    assertEquals(written.data().get("badgeColorFromN"), "#E5484D");
  }

  @Test
  public void testKeptUnknownFieldsCountedOncePerWrite() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    final MetricUtils metrics = mock(MetricUtils.class);
    final OperationContext context = spy(opContext);
    when(context.getMetricUtils()).thenReturn(Optional.of(metrics));
    final ChangeMCP changeMCP =
        propertyWrite(
            STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME,
            new StructuredPropertySettings().setShowInSearchFilters(false).setIsHidden(false));

    // A write is applied when its batch is built and again when it is persisted.
    for (int pass = 0; pass < 2; pass++) {
      final SystemAspect result =
          EntityServiceImpl.applyUpsert(
              changeMCP,
              storedRow(STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME, settingsWithFieldFromN()),
              Collections.emptyList(),
              null,
              context);
      assertEquals(result.getRecordTemplate().data().get("badgeColorFromN"), "#E5484D");
    }

    verify(metrics, times(1))
        .increment(any(Class.class), eq(UnknownDataGuard.KEPT_METRIC), eq(1.0));
  }

  @Test(dataProvider = "unknownDataHandlingModes")
  public void testApplyUpsertDropsUnknownFieldsOfARowAnotherSchemaVersionWrote(
      UnknownDataHandling mode) {
    UnknownDataHandlingsForTests.use(mode);
    final long current = currentSchemaVersion(STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME);
    // An older version: a field it had and this one removed, which bumped the version. No version
    // recorded: the row predates any newer version. A newer version: its change bumped the version,
    // so its fields may be derived from fields this write changes, and a migration from this
    // version would not rebuild them.
    for (Long otherVersion : Arrays.asList(current - 1, null, current + 1)) {
      final ChangeMCP changeMCP =
          propertyWrite(
              STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME,
              new StructuredPropertySettings().setShowInSearchFilters(false).setIsHidden(false));

      final SystemAspect result =
          EntityServiceImpl.applyUpsert(
              changeMCP,
              storedRow(
                  STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME, settingsWithFieldFromN(), otherVersion),
              Collections.emptyList(),
              null,
              opContext);

      assertNull(result.getRecordTemplate().data().get("badgeColorFromN"), "" + otherVersion);
    }
  }

  @Test(dataProvider = "unknownDataHandlingModes")
  public void testApplyUpsertOfWhatWasReadIsNoOpWithStoredUnknownFields(UnknownDataHandling mode) {
    UnknownDataHandlingsForTests.use(mode);
    final SystemAspect latestAspect =
        storedRow(STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME, settingsWithFieldFromN());
    // What a client on this version reads: the stored value without the newer field.
    final ChangeMCP changeMCP =
        propertyWrite(
            STRUCTURED_PROPERTY_SETTINGS_ASPECT_NAME,
            new StructuredPropertySettings().setShowInSearchFilters(true).setIsHidden(false));

    EntityServiceImpl.applyUpsert(
        changeMCP, latestAspect, Collections.emptyList(), null, opContext);

    // A no-op keeps the stored version; otherwise a new version is written.
    assertEquals(changeMCP.getNextAspectVersion(), mode.toleratesUnknownEnum() ? 1 : 2);
  }

  @Test(dataProvider = "unknownDataHandlingModes")
  public void testPatchKeepsStoredUnknownFields(UnknownDataHandling mode) {
    UnknownDataHandlingsForTests.use(mode);
    final StructuredPropertyDefinition stored =
        new StructuredPropertyDefinition()
            .setQualifiedName("fieldsFromN")
            .setDisplayName("before")
            .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.string"))
            .setEntityTypes(new UrnArray(UrnUtils.getUrn("urn:li:entityType:datahub.dataset")));
    stored.data().put("searchBoostFromN", 2.5);
    final MetadataChangeProposal patch =
        new StructuredPropertyDefinitionPatchBuilder()
            .urn(PROPERTY_URN)
            .setDisplayName("after")
            .build();
    final AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .mcpsRecordingRejected(
                List.of(patch), TEST_AUDIT_STAMP, opContext.getRetrieverContext(), false, true)
            .buildSkippingRejected(opContext);
    final ChangeMCP changeMCP =
        ((PatchMCP) List.copyOf(batch.getItems()).get(0))
            .applyPatch(stored, opContext.getAspectRetriever());

    final SystemAspect result =
        EntityServiceImpl.applyUpsert(
            changeMCP,
            storedRow(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME, stored),
            Collections.emptyList(),
            null,
            opContext);

    final StructuredPropertyDefinition written =
        (StructuredPropertyDefinition) result.getRecordTemplate();
    assertEquals(written.getDisplayName(), "after");
    if (!mode.toleratesUnknownEnum()) {
      assertNull(written.data().get("searchBoostFromN"));
      return;
    }
    assertEquals(written.data().get("searchBoostFromN"), 2.5);
  }

  @Test
  public void testAddedUnknownReferenceRejectionNamesTheProposalOfABatch() {
    // Built as the batch MCP consumer's client builds a group: two proposals for the same urn and
    // aspect, the later one adding the reference. The rejection names that proposal object.
    final MetadataChangeProposal valid = ownershipProposal(ownershipOf(ALICE));
    final MetadataChangeProposal adding = ownershipProposal(ownershipOf(ALICE, NEWER_BOT));

    final UnknownReferenceAddedException rejection =
        expectThrows(
            UnknownReferenceAddedException.class,
            () -> applyBuiltItem(List.of(valid, adding), 1, ownershipOf(ALICE)));

    assertSame(rejection.getProposal(), adding);
  }

  @Test
  public void testAddedUnknownReferenceRejectionNamesThePatchProposal() {
    final MetadataChangeProposal valid = ownershipProposal(ownershipOf(ALICE));
    final MetadataChangeProposal adding =
        new OwnershipPatchBuilder()
            .urn(OWNED_DATASET)
            .addOwner(NEWER_BOT, OwnershipType.TECHNICAL_OWNER)
            .build();

    final UnknownReferenceAddedException rejection =
        expectThrows(
            UnknownReferenceAddedException.class,
            () -> applyBuiltItem(List.of(valid, adding), 1, ownershipOf(ALICE)));

    assertSame(rejection.getProposal(), adding);
  }

  private MetadataChangeProposal ownershipProposal(final Ownership ownership) {
    return new MetadataChangeProposal()
        .setEntityUrn(OWNED_DATASET)
        .setEntityType(OWNED_DATASET.getEntityType())
        .setAspectName(OWNERSHIP_ASPECT_NAME)
        .setChangeType(ChangeType.UPSERT)
        .setAspect(GenericRecordUtils.serializeAspect(ownership));
  }

  /** Builds the proposals into a batch as the client does and applies the item at {@code index}. */
  private void applyBuiltItem(
      final List<MetadataChangeProposal> proposals, final int index, final Ownership stored) {
    final AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .mcpsRecordingRejected(
                proposals, TEST_AUDIT_STAMP, opContext.getRetrieverContext(), false, true)
            .buildSkippingRejected(opContext);
    assertTrue(batch.getRejectedProposals().isEmpty());
    final BatchItem item = List.copyOf(batch.getItems()).get(index);
    final ChangeMCP changeMCP =
        item instanceof PatchMCP patch
            ? patch.applyPatch(stored, opContext.getAspectRetriever())
            : (ChangeMCP) item;
    EntityServiceImpl.applyUpsert(
        changeMCP, storedOwnership(stored), Collections.emptyList(), null, opContext);
  }

  @Test
  public void testStrictHandlingRejectsUnknownReferenceWhenTheWriteIsBuilt() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    try {
      assertThrows(ValidationException.class, () -> ownershipWrite(ownershipOf(ALICE, NEWER_BOT)));
    } finally {
      UnknownDataHandlingsForTests.reset();
    }
  }

  @Test
  public void testApplyUpsertUpdate() throws Exception {
    // Set up initial system metadata and aspect
    SystemMetadata initialMetadata = new SystemMetadata();
    initialMetadata.setRunId("run-1");
    initialMetadata.setVersion("1");

    // Create initial aspect that will be stored in database
    CorpUserInfo originalInfo = AspectGenerationUtils.createCorpUserInfo("test@test.com");
    EbeanAspectV2 databaseAspectV2 =
        new EbeanAspectV2(
            "urn:li:corpuser:test", // urn
            "corpUserInfo", // aspect name
            0L, // version
            RecordUtils.toJsonString(originalInfo), // metadata
            new Timestamp(TEST_AUDIT_STAMP.getTime()), // createdOn
            TEST_AUDIT_STAMP.getActor().toString(), // createdBy
            null, // createdFor
            RecordUtils.toJsonString(initialMetadata) // systemMetadata
            );

    // Create the latest aspect that includes database reference
    SystemAspect latestAspect =
        EbeanSystemAspect.builder().forUpdate(databaseAspectV2, testEntityRegistry);

    // Create change with different content
    CorpUserInfo newInfo = AspectGenerationUtils.createCorpUserInfo("new@test.com");
    SystemMetadata newMetadata = new SystemMetadata();
    newMetadata.setRunId("run-2");

    ChangeMCP changeMCP =
        ChangeItemImpl.builder()
            .urn(UrnUtils.getUrn("urn:li:corpuser:test"))
            .aspectName("corpUserInfo")
            .recordTemplate(newInfo)
            .systemMetadata(newMetadata)
            .auditStamp(TEST_AUDIT_STAMP)
            .nextAspectVersion(Long.valueOf(initialMetadata.getVersion()) + 1)
            .build(opContext.getAspectRetriever());

    // Apply upsert
    SystemAspect result =
        EntityServiceImpl.applyUpsert(
            changeMCP, latestAspect, Collections.emptyList(), null, opContext);

    // Verify both metadata and content were updated
    assertEquals(changeMCP.getNextAspectVersion(), 2, "Expected acceptance of proposed version");
    assertEquals(result.getSystemMetadata().getVersion(), "2");
    assertEquals(initialMetadata.getVersion(), "1");
    assertEquals(latestAspect.getSystemMetadataVersion().get(), 2L);
    assertNull(newMetadata.getVersion());

    assertEquals(result.getSystemMetadata().getRunId(), "run-2");
    assertEquals(result.getSystemMetadata().getLastRunId(), "run-1");
    assertTrue(DataTemplateUtil.areEqual(result.getRecordTemplate(), newInfo));
    assertEquals(result.getSystemMetadataVersion(), Optional.of(2L));

    // Verify previous aspect was set in changeMCP
    assertNotNull(changeMCP.getPreviousSystemAspect());
    assertTrue(
        DataTemplateUtil.areEqual(
            changeMCP.getPreviousSystemAspect().getRecordTemplate(), originalInfo));
  }

  @Test
  public void testApplyUpsertInsert() throws Exception {
    // Create new aspect via ChangeMCP
    SystemMetadata newMetadata = new SystemMetadata();
    newMetadata.setRunId("run-1");

    CorpUserInfo newInfo = AspectGenerationUtils.createCorpUserInfo("test@test.com");

    // For insert case, there is no existing aspect in the database
    // so latestAspect should be null

    ChangeMCP changeMCP =
        ChangeItemImpl.builder()
            .urn(UrnUtils.getUrn("urn:li:corpuser:test"))
            .aspectName("corpUserInfo")
            .recordTemplate(newInfo)
            .systemMetadata(newMetadata)
            .auditStamp(TEST_AUDIT_STAMP)
            .nextAspectVersion(1)
            .build(opContext.getAspectRetriever());

    // No existing aspect
    SystemAspect result =
        EntityServiceImpl.applyUpsert(changeMCP, null, Collections.emptyList(), null, opContext);

    // Verify new aspect was created correctly
    assertNotNull(result);

    assertEquals(changeMCP.getNextAspectVersion(), 1, "Expected 1 since its initial");
    assertEquals(result.getSystemMetadata().getVersion(), "1");
    assertNull(newMetadata.getVersion());

    assertEquals(result.getSystemMetadata().getRunId(), "run-1");
    assertEquals(result.getSystemMetadata().getLastRunId(), "no-run-id-provided");
    assertTrue(DataTemplateUtil.areEqual(result.getRecordTemplate(), newInfo));

    // Additional verifications
    assertNotNull(result.getCreatedOn());
    assertEquals(result.getCreatedBy(), TEST_AUDIT_STAMP.getActor().toString());
  }

  @Test
  public void testTheFirstWriteStampsAspectCreatedAndIgnoresTheWritersValue() {
    AuditStamp claimed =
        new AuditStamp().setTime(1L).setActor(UrnUtils.getUrn("urn:li:corpuser:claimed"));
    ChangeMCP changeMCP =
        ChangeItemImpl.builder()
            .urn(UrnUtils.getUrn("urn:li:corpuser:test"))
            .aspectName("corpUserInfo")
            .recordTemplate(AspectGenerationUtils.createCorpUserInfo("test@test.com"))
            .systemMetadata(new SystemMetadata().setAspectCreated(claimed))
            .auditStamp(TEST_AUDIT_STAMP)
            .nextAspectVersion(1)
            .build(opContext.getAspectRetriever());
    // A copied aspectModified must not become the creation time, including on a system write.
    changeMCP
        .getSystemMetadata()
        .setAspectModified(
            new AuditStamp().setTime(1L).setActor(UrnUtils.getUrn("urn:li:corpuser:copied")));

    SystemAspect result =
        EntityServiceImpl.applyUpsert(changeMCP, null, Collections.emptyList(), null, opContext);

    assertEquals(result.getSystemMetadata().getAspectCreated(), TEST_AUDIT_STAMP);
    assertEquals(changeMCP.getSystemMetadata().getAspectCreated(), TEST_AUDIT_STAMP);
  }

  @Test
  public void testASecondInsertInTheBatchKeepsTheFirstCreationTime() {
    AuditStamp first =
        new AuditStamp().setTime(20L).setActor(UrnUtils.getUrn("urn:li:corpuser:first"));
    AuditStamp later =
        new AuditStamp().setTime(5L).setActor(UrnUtils.getUrn("urn:li:corpuser:later"));
    ChangeMCP firstWrite =
        ChangeItemImpl.builder()
            .urn(UrnUtils.getUrn("urn:li:corpuser:test"))
            .aspectName("corpUserInfo")
            .recordTemplate(AspectGenerationUtils.createCorpUserInfo("test@test.com"))
            .systemMetadata(new SystemMetadata())
            .auditStamp(first)
            .nextAspectVersion(1)
            .build(opContext.getAspectRetriever());
    firstWrite
        .getSystemMetadata()
        .setAspectModified(
            new AuditStamp().setTime(1L).setActor(UrnUtils.getUrn("urn:li:corpuser:copied")));

    SystemAspect inserted =
        EntityServiceImpl.applyUpsert(firstWrite, null, Collections.emptyList(), null, opContext);

    ChangeMCP secondWrite =
        ChangeItemImpl.builder()
            .urn(UrnUtils.getUrn("urn:li:corpuser:test"))
            .aspectName("corpUserInfo")
            .recordTemplate(AspectGenerationUtils.createCorpUserInfo("other@test.com"))
            .systemMetadata(new SystemMetadata())
            .auditStamp(later)
            .nextAspectVersion(2)
            .build(opContext.getAspectRetriever());
    secondWrite
        .getSystemMetadata()
        .setAspectModified(
            new AuditStamp().setTime(9L).setActor(UrnUtils.getUrn("urn:li:corpuser:copied")));

    SystemAspect result =
        EntityServiceImpl.applyUpsert(
            secondWrite, inserted, Collections.emptyList(), null, opContext);

    assertEquals(result.getSystemMetadata().getAspectCreated(), first);
    assertEquals(secondWrite.getSystemMetadata().getAspectCreated(), first);
  }

  @Test
  public void testALaterWriteKeepsTheStoredAspectCreated() {
    AuditStamp original =
        new AuditStamp().setTime(5L).setActor(UrnUtils.getUrn("urn:li:corpuser:original"));
    SystemMetadata storedMetadata =
        new SystemMetadata().setRunId("run-1").setVersion("1").setAspectCreated(original);
    SystemAspect latestAspect =
        EbeanSystemAspect.builder()
            .forUpdate(
                new EbeanAspectV2(
                    OWNED_DATASET.toString(),
                    OWNERSHIP_ASPECT_NAME,
                    0L,
                    RecordUtils.toJsonString(ownershipOf(ALICE)),
                    new Timestamp(TEST_AUDIT_STAMP.getTime()),
                    TEST_AUDIT_STAMP.getActor().toString(),
                    null,
                    RecordUtils.toJsonString(storedMetadata)),
                testEntityRegistry);
    ChangeMCP changeMCP =
        ownershipWrite(ownershipOf(ALICE, UrnUtils.getUrn("urn:li:corpuser:bob")));
    changeMCP
        .getSystemMetadata()
        .setAspectCreated(
            new AuditStamp().setTime(1L).setActor(UrnUtils.getUrn("urn:li:corpuser:claimed")));

    SystemAspect result =
        EntityServiceImpl.applyUpsert(
            changeMCP, latestAspect, Collections.emptyList(), null, opContext);

    for (SystemMetadata metadata :
        List.of(result.getSystemMetadata(), changeMCP.getSystemMetadata())) {
      assertEquals(metadata.getAspectCreated().getTime(), original.getTime());
      assertEquals(metadata.getAspectCreated().getActor(), original.getActor());
    }
  }

  @Test
  public void testApplyUpsertMultiInsert() throws Exception {
    // Create new aspect via ChangeMCP
    SystemMetadata newMetadata = new SystemMetadata();
    newMetadata.setRunId("run-1");

    CorpUserInfo newInfo1 = AspectGenerationUtils.createCorpUserInfo("test1@test.com");
    CorpUserInfo newInfo2 = AspectGenerationUtils.createCorpUserInfo("test2@test.com");

    // For insert case, there is no existing aspect in the database
    // so latestAspect should be null
    ChangeMCP changeMCP1 =
        ChangeItemImpl.builder()
            .urn(UrnUtils.getUrn("urn:li:corpuser:test"))
            .aspectName("corpUserInfo")
            .recordTemplate(newInfo1)
            .systemMetadata(newMetadata)
            .auditStamp(TEST_AUDIT_STAMP)
            .nextAspectVersion(1)
            .build(opContext.getAspectRetriever());

    // No existing aspect
    SystemAspect result1 =
        EntityServiceImpl.applyUpsert(changeMCP1, null, Collections.emptyList(), null, opContext);

    // Change 1
    assertNotNull(result1);
    assertEquals(changeMCP1.getNextAspectVersion(), 1, "Expected 0 since its initial");
    assertEquals(result1.getSystemMetadata().getVersion(), "1");
    assertNull(newMetadata.getVersion());
    assertEquals(result1.getSystemMetadata().getRunId(), "run-1");
    assertEquals(result1.getSystemMetadata().getLastRunId(), "no-run-id-provided");
    assertTrue(DataTemplateUtil.areEqual(result1.getRecordTemplate(), newInfo1));
    assertNotNull(result1.getCreatedOn());
    assertEquals(result1.getCreatedBy(), TEST_AUDIT_STAMP.getActor().toString());
    assertTrue(result1.getDatabaseAspect().isEmpty());

    ChangeMCP changeMCP2 =
        ChangeItemImpl.builder()
            .urn(UrnUtils.getUrn("urn:li:corpuser:test"))
            .aspectName("corpUserInfo")
            .recordTemplate(newInfo2)
            .systemMetadata(newMetadata)
            .auditStamp(TEST_AUDIT_STAMP)
            .nextAspectVersion(changeMCP1.getNextAspectVersion() + 1)
            .build(opContext.getAspectRetriever());

    SystemAspect result2 =
        EntityServiceImpl.applyUpsert(
            changeMCP2,
            result1,
            Collections.emptyList(),
            null,
            opContext); // pass previous as latest

    // Change 2
    assertNotNull(result2);
    assertEquals(changeMCP2.getNextAspectVersion(), 2, "Expected 2");
    assertEquals(result2.getSystemMetadata().getVersion(), "2");
    assertNull(newMetadata.getVersion());
    assertEquals(result2.getSystemMetadata().getRunId(), "run-1");
    assertEquals(result2.getSystemMetadata().getLastRunId(), "no-run-id-provided");
    assertTrue(DataTemplateUtil.areEqual(result2.getRecordTemplate(), newInfo2));
    assertNotNull(result2.getCreatedOn());
    assertEquals(result2.getCreatedBy(), TEST_AUDIT_STAMP.getActor().toString());
  }

  @Test
  public void testApplyUpsertNullVersionException() {
    // Set up initial system metadata with null version
    SystemMetadata initialMetadata = new SystemMetadata();
    initialMetadata.setRunId("run-1");

    // Create initial aspect that will be stored in database
    CorpUserInfo originalInfo = AspectGenerationUtils.createCorpUserInfo("test@test.com");
    EbeanAspectV2 databaseAspectV2 =
        new EbeanAspectV2(
            "urn:li:corpuser:test",
            "corpUserInfo",
            0L,
            RecordUtils.toJsonString(originalInfo),
            new Timestamp(TEST_AUDIT_STAMP.getTime()),
            TEST_AUDIT_STAMP.getActor().toString(),
            null,
            RecordUtils.toJsonString(initialMetadata));

    // Create the latest aspect that includes database reference
    SystemAspect latestAspect =
        EbeanSystemAspect.builder().forUpdate(databaseAspectV2, testEntityRegistry);

    // Create change with different content to trigger update path
    SystemMetadata newMetadata = new SystemMetadata();
    newMetadata.setRunId("run-2");

    ChangeMCP changeMCP =
        ChangeItemImpl.builder()
            .urn(UrnUtils.getUrn("urn:li:corpuser:test"))
            .aspectName("corpUserInfo")
            .recordTemplate(originalInfo)
            .systemMetadata(newMetadata)
            .auditStamp(TEST_AUDIT_STAMP)
            .nextAspectVersion(1L)
            .build(opContext.getAspectRetriever());

    SystemAspect upsert =
        EntityServiceImpl.applyUpsert(
            changeMCP, latestAspect, Collections.emptyList(), null, opContext);
    assertEquals(upsert.getSystemMetadataVersion(), Optional.of(1L));
    assertEquals(upsert.getVersion(), 0);
    assertEquals(changeMCP.getNextAspectVersion(), 1);
    assertEquals(changeMCP.getSystemMetadata().getVersion(), "1");
  }

  @Test
  public void testNoMCLWhenSystemMetadataIsNoOp() {
    // Arrange
    SystemMetadata systemMetadata = SystemMetadataUtils.createDefaultSystemMetadata();
    SystemMetadataUtils.setNoOp(systemMetadata, true); // Makes it a no-op

    // Act
    MetadataChangeLog mcl =
        PegasusUtils.constructMCL(
            testMCP,
            PegasusUtils.urnToEntityName(TEST_URN),
            TEST_URN,
            STATUS_ASPECT_NAME,
            TEST_AUDIT_STAMP,
            newAspect,
            systemMetadata,
            oldAspect,
            null);

    MCLEmitResult result =
        entityService.conditionallyProduceMCLAsync(
            opContext,
            opContext
                .getEntityRegistry()
                .getEntitySpec(TEST_URN.getEntityType())
                .getAspectSpec(STATUS_ASPECT_NAME),
            mcl);

    // Assert
    assertFalse(result.isEmitted(), "Should not produce MCL when system metadata is no-op");
    verify(mockEventProducer, never())
        .produceMetadataChangeLog(any(OperationContext.class), any(), any(), any());
  }

  @Test
  public void testNoMCLWhenAspectsAreEqual() {
    // Arrange
    RecordTemplate sameAspect = newAspect;

    // Act
    MetadataChangeLog mcl =
        PegasusUtils.constructMCL(
            testMCP,
            PegasusUtils.urnToEntityName(TEST_URN),
            TEST_URN,
            STATUS_ASPECT_NAME,
            TEST_AUDIT_STAMP,
            sameAspect,
            SystemMetadataUtils.createDefaultSystemMetadata(),
            sameAspect,
            null);

    MCLEmitResult result =
        entityService.conditionallyProduceMCLAsync(
            opContext,
            opContext
                .getEntityRegistry()
                .getEntitySpec(TEST_URN.getEntityType())
                .getAspectSpec(STATUS_ASPECT_NAME),
            mcl);

    // Assert
    assertFalse(result.isEmitted(), "Should not produce MCL when aspects are equal");
    verify(mockEventProducer, never())
        .produceMetadataChangeLog(any(OperationContext.class), any(), any(), any());
  }

  @Test
  public void testProducesMCLWhenChangesExist() {
    // Arrange
    SystemMetadata systemMetadata = SystemMetadataUtils.createDefaultSystemMetadata();
    SystemMetadataUtils.setNoOp(systemMetadata, false); // Makes it not a no-op

    // Act
    MetadataChangeLog mcl =
        PegasusUtils.constructMCL(
            testMCP,
            PegasusUtils.urnToEntityName(TEST_URN),
            TEST_URN,
            STATUS_ASPECT_NAME,
            TEST_AUDIT_STAMP,
            newAspect,
            systemMetadata,
            oldAspect,
            null);

    MCLEmitResult result =
        entityService.conditionallyProduceMCLAsync(
            opContext,
            opContext
                .getEntityRegistry()
                .getEntitySpec(TEST_URN.getEntityType())
                .getAspectSpec(STATUS_ASPECT_NAME),
            mcl);

    // Assert
    assertTrue(result.isEmitted(), "Should produce MCL when changes exist");
    verify(mockEventProducer, times(1))
        .produceMetadataChangeLog(any(OperationContext.class), any(), any(), any());
  }

  @Test
  public void testProduceMCLAsyncRunsSideEffectsWhenThePreviousValueIsFromANewerVersion()
      throws Exception {
    // The write is committed and its MCL produced; a previous value only a newer version can
    // validate (an owner type it added) must not turn the save into an error.
    List<MCLEmitResult> results =
        entityService.produceMCLAsync(
            opContext, List.of(ownershipChangeAwayFromNewerOwnerType("postcommit.newer")));

    assertEquals(results.size(), 1);
    assertTrue(results.get(0).isEmitted());
  }

  @Test
  public void testSideEffectsGetThePreviousValueFromANewerVersionSoTheySeeRemovals() {
    // Side effects diff old against new: without the previous value they would see only
    // additions. They get it unvalidated, so the owner the save removed is still there, without
    // the owner of an entity type this version doesn't know, and with its system metadata.
    MetadataChangeLog mcl = ownershipChangeAwayFromNewerOwnerType("postcommit.previous");
    MCLItem item = EntityServiceImpl.sideEffectItem(opContext, mcl);
    Ownership previous = item.getPreviousAspect(Ownership.class);

    assertNotNull(previous);
    assertEquals(previous.getOwners().size(), 1);
    assertEquals(previous.getOwners().get(0).getOwner().toString(), "urn:li:corpuser:alice");
    assertEquals(previous.getOwners().get(0).data().get("type"), "OWNER_TYPE_FROM_NEWER_BUILD");
    assertEquals(item.getPreviousSystemMetadata(), mcl.getPreviousSystemMetadata());
  }

  @Test
  public void testSideEffectsMarkAFieldRemovedFromASchemaWhosePreviousValueIsFromANewerVersion() {
    // The post-commit path end to end: the stored schema holds a field type only a newer version
    // defines, and the save removes that field. The schema field side effect, run on the item
    // sideEffectItem builds, still marks the field removed.
    Urn dataset =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,postcommit.schema,PROD)");
    SchemaField keptField = stringField("user_id");
    SchemaField removedField = stringField("user_name");
    removedField
        .getType()
        .data()
        .put("type", new DataMap(Map.of("com.linkedin.schema.TypeFromNewerBuild", new DataMap())));
    MetadataChangeLog mcl =
        schemaChange(
            dataset,
            schemaWith(keptField, removedField),
            SystemMetadataUtils.createDefaultSystemMetadata(),
            schemaWith(stringField("user_id")));

    List<MCPItem> produced =
        schemaFieldSideEffect()
            .postApply(
                OperationFingerprint.EMPTY,
                List.of(EntityServiceImpl.sideEffectItem(opContext, mcl)),
                opContext.getRetrieverContext())
            .toList();

    Urn removedFieldUrn = UrnUtils.getUrn("urn:li:schemaField:(" + dataset + ",user_name)");
    assertTrue(
        produced.stream()
            .anyMatch(
                item ->
                    item.getUrn().equals(removedFieldUrn)
                        && STATUS_ASPECT_NAME.equals(item.getAspectName())
                        && new Status().setRemoved(true).equals(item.getRecordTemplate())),
        "The field the save removed is not marked removed");
  }

  @Test
  public void
      testSideEffectsRunWithoutAPreviousValueFromANewerVersionThatIsInvalidForAnotherReason() {
    // The stored schema has a newer schema version, so its validation failure is blamed on the
    // newer version, but it fails on a missing required field, not on a value this version doesn't
    // know. The side effects read fields through typed getters and would throw on it, so they run
    // without it, as before, and the omission is counted.
    MetricUtils metrics = mock(MetricUtils.class);
    OperationContext context = spy(opContext);
    when(context.getMetricUtils()).thenReturn(Optional.of(metrics));
    Urn dataset =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,postcommit.invalid,PROD)");
    SchemaField keptField = stringField("user_id");
    keptField.data().remove("nativeDataType");
    MetadataChangeLog mcl =
        schemaChange(
            dataset,
            schemaWith(keptField, stringField("user_name")),
            SystemMetadataUtils.createDefaultSystemMetadata()
                .setSchemaVersion(schemaMetadataSchemaVersion() + 1),
            schemaWith(stringField("user_id")));

    MCLItem item = EntityServiceImpl.sideEffectItem(context, mcl);
    List<MCPItem> produced =
        schemaFieldSideEffect()
            .postApply(OperationFingerprint.EMPTY, List.of(item), context.getRetrieverContext())
            .toList();

    assertNull(item.getPreviousRecordTemplate());
    assertEquals(item.getPreviousSystemMetadata(), mcl.getPreviousSystemMetadata());
    assertFalse(produced.isEmpty());
    verify(metrics)
        .increment(
            EntityServiceImpl.class,
            EntityServiceImpl.PREVIOUS_FROM_NEWER_VERSION_OMITTED_METRIC,
            1);
  }

  @Test
  public void
      testDeleteSideEffectsKeepAPreviousValueFromANewerVersionThatIsInvalidForAnotherReason() {
    // A delete's side effects remove what the previous value holds (here every field's schemaField
    // entity), so the value is kept even when it fails on a missing required field, and nothing is
    // counted as left out.
    MetricUtils metrics = mock(MetricUtils.class);
    OperationContext context = spy(opContext);
    when(context.getMetricUtils()).thenReturn(Optional.of(metrics));
    Urn dataset =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,postcommit.delete.invalid,PROD)");
    SchemaField invalidField = stringField("user_id");
    invalidField.data().remove("nativeDataType");
    MetadataChangeLog mcl =
        PegasusUtils.constructMCL(
            new MetadataChangeProposal()
                .setEntityUrn(dataset)
                .setEntityType(DATASET_ENTITY_NAME)
                .setAspectName(SCHEMA_METADATA_ASPECT_NAME)
                .setChangeType(ChangeType.DELETE),
            DATASET_ENTITY_NAME,
            dataset,
            ChangeType.DELETE,
            SCHEMA_METADATA_ASPECT_NAME,
            TEST_AUDIT_STAMP,
            null,
            null,
            schemaWith(invalidField, stringField("user_name")),
            SystemMetadataUtils.createDefaultSystemMetadata()
                .setSchemaVersion(schemaMetadataSchemaVersion() + 1));

    MCLItem item = EntityServiceImpl.sideEffectItem(context, mcl);
    Set<String> deletedFields =
        schemaFieldSideEffect()
            .postApply(OperationFingerprint.EMPTY, List.of(item), context.getRetrieverContext())
            .filter(produced -> produced.getChangeType() == ChangeType.DELETE)
            .map(produced -> produced.getUrn().getEntityKey().get(1))
            .collect(Collectors.toSet());

    assertEquals(deletedFields, Set.of("user_id", "user_name"));
    verify(metrics, never())
        .increment(
            EntityServiceImpl.class,
            EntityServiceImpl.PREVIOUS_FROM_NEWER_VERSION_OMITTED_METRIC,
            1);
  }

  @Test
  public void testSideEffectsGetThePreviousValueFromANewerVersionTrimmed() {
    // As when the item is built, a field only the newer version defines is trimmed, so side
    // effects that compare whole values don't see it as removed. Nothing is left out.
    MetricUtils metrics = mock(MetricUtils.class);
    OperationContext context = spy(opContext);
    when(context.getMetricUtils()).thenReturn(Optional.of(metrics));
    Ownership previous = new Ownership().setOwners(new OwnerArray(ownerWithNewerType()));
    previous.data().put("fieldFromNewerBuild", "value");

    MCLItem item =
        EntityServiceImpl.sideEffectItem(
            context,
            ownershipChangeFrom(
                "postcommit.trim", previous, SystemMetadataUtils.createDefaultSystemMetadata()));

    assertEquals(item.getPreviousRecordTemplate().data().keySet(), Set.of("owners"));
    verify(metrics, never())
        .increment(
            EntityServiceImpl.class,
            EntityServiceImpl.PREVIOUS_FROM_NEWER_VERSION_OMITTED_METRIC,
            1);
  }

  @Test
  public void testSideEffectsGetThePreviousValueFromANewerVersionValidOnceStripped() {
    // The only value this version doesn't know (an owner type) is on an owner of an entity type
    // only the newer version registered. Removing that reference removes the owner with it, so
    // the rest of the value is valid and the side effects get it.
    MetricUtils metrics = mock(MetricUtils.class);
    OperationContext context = spy(opContext);
    when(context.getMetricUtils()).thenReturn(Optional.of(metrics));
    Owner newerEntityOwner =
        new Owner()
            .setOwner(UrnUtils.getUrn("urn:li:entityTypeFromNewerBuild:carol"))
            .setType(OwnershipType.NONE);
    newerEntityOwner.data().put("type", "OWNER_TYPE_FROM_NEWER_BUILD");
    Owner alice =
        new Owner().setOwner(UrnUtils.getUrn("urn:li:corpuser:alice")).setType(OwnershipType.NONE);
    MetadataChangeLog mcl =
        ownershipChangeFrom(
            "postcommit.stripped",
            new Ownership().setOwners(new OwnerArray(alice, newerEntityOwner)),
            SystemMetadataUtils.createDefaultSystemMetadata());

    MCLItem item = EntityServiceImpl.sideEffectItem(context, mcl);

    assertEquals(
        item.getPreviousAspect(Ownership.class).getOwners().stream()
            .map(owner -> owner.getOwner().toString())
            .toList(),
        List.of("urn:li:corpuser:alice"));
    verify(metrics, never())
        .increment(
            EntityServiceImpl.class,
            EntityServiceImpl.PREVIOUS_FROM_NEWER_VERSION_OMITTED_METRIC,
            1);
  }

  @DataProvider
  Object[][] flagsAndStoredSchemaVersions() {
    // entity/aspect tolerance, enum tolerance, stored schema version newer, previous value attached
    return new Object[][] {
      {false, true, false, true},
      {true, false, true, true},
      {true, false, false, false},
    };
  }

  @Test(dataProvider = "flagsAndStoredSchemaVersions")
  public void testSideEffectsGetAPreviousValueWithANewerOwnerTypePerFlags(
      boolean entityAspectTolerance,
      boolean enumTolerance,
      boolean newerSchemaVersion,
      boolean attached) {
    // With only entity/aspect tolerance, a value holding a newer enum symbol counts as the newer
    // version's only when its schema version is newer; otherwise the save fails, as before.
    UnknownDataHandlingsForTests.use(
        TolerantHandling.of(entityAspectTolerance, enumTolerance, entityType -> true));
    SystemMetadata previousSystemMetadata = SystemMetadataUtils.createDefaultSystemMetadata();
    if (newerSchemaVersion) {
      previousSystemMetadata.setSchemaVersion(ownershipSchemaVersion() + 1);
    }
    MetadataChangeLog mcl =
        ownershipChangeFrom(
            "postcommit.flags",
            new Ownership().setOwners(new OwnerArray(ownerWithNewerType())),
            previousSystemMetadata);

    if (!attached) {
      assertThrows(
          ValidationException.class, () -> EntityServiceImpl.sideEffectItem(opContext, mcl));
      return;
    }
    Ownership previous =
        EntityServiceImpl.sideEffectItem(opContext, mcl).getPreviousAspect(Ownership.class);
    assertEquals(previous.getOwners().get(0).data().get("type"), "OWNER_TYPE_FROM_NEWER_BUILD");
  }

  private long schemaMetadataSchemaVersion() {
    return testEntityRegistry
        .getEntitySpec(DATASET_ENTITY_NAME)
        .getAspectSpec(SCHEMA_METADATA_ASPECT_NAME)
        .getSchemaVersion();
  }

  private long ownershipSchemaVersion() {
    return testEntityRegistry
        .getEntitySpec(DATASET_ENTITY_NAME)
        .getAspectSpec(OWNERSHIP_ASPECT_NAME)
        .getSchemaVersion();
  }

  private MetadataChangeLog schemaChange(
      Urn dataset,
      SchemaMetadata previous,
      SystemMetadata previousSystemMetadata,
      SchemaMetadata current) {
    return PegasusUtils.constructMCL(
        new MetadataChangeProposal()
            .setEntityUrn(dataset)
            .setEntityType(DATASET_ENTITY_NAME)
            .setAspectName(SCHEMA_METADATA_ASPECT_NAME)
            .setChangeType(ChangeType.UPSERT)
            .setAspect(GenericRecordUtils.serializeAspect(current)),
        DATASET_ENTITY_NAME,
        dataset,
        SCHEMA_METADATA_ASPECT_NAME,
        TEST_AUDIT_STAMP,
        current,
        SystemMetadataUtils.createDefaultSystemMetadata(),
        previous,
        previousSystemMetadata);
  }

  private static SchemaFieldSideEffect schemaFieldSideEffect() {
    SchemaFieldSideEffect sideEffect = new SchemaFieldSideEffect();
    sideEffect.setConfig(
        AspectPluginConfig.builder()
            .className(SchemaFieldSideEffect.class.getName())
            .enabled(true)
            .supportedOperations(
                List.of(ChangeType.UPSERT.toString(), ChangeType.DELETE.toString()))
            .supportedEntityAspectNames(
                List.of(
                    AspectPluginConfig.EntityAspectName.builder()
                        .entityName(DATASET_ENTITY_NAME)
                        .aspectName(SCHEMA_METADATA_ASPECT_NAME)
                        .build()))
            .build());
    return sideEffect;
  }

  private static SchemaField stringField(String fieldPath) {
    return new SchemaField()
        .setFieldPath(fieldPath)
        .setNativeDataType("varchar(100)")
        .setType(
            new SchemaFieldDataType().setType(SchemaFieldDataType.Type.create(new StringType())));
  }

  private static SchemaMetadata schemaWith(SchemaField... fields) {
    return new SchemaMetadata()
        .setSchemaName("postcommit_schema")
        .setPlatform(new DataPlatformUrn("hive"))
        .setVersion(0)
        .setHash("")
        .setPlatformSchema(SchemaMetadata.PlatformSchema.create(new OtherSchema().setRawSchema("")))
        .setFields(new SchemaFieldArray(List.of(fields)));
  }

  @Test
  public void testProduceMCLAsyncStrictHandlingFailsWhenThePreviousValueIsFromANewerVersion() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    MetadataChangeLog mcl = ownershipChangeAwayFromNewerOwnerType("postcommit.strict");

    assertThrows(
        ValidationException.class, () -> entityService.produceMCLAsync(opContext, List.of(mcl)));
  }

  @DataProvider
  Object[][] storedOwnershipFromEitherVersion() {
    return new Object[][] {{false}, {true}};
  }

  @Test(dataProvider = "storedOwnershipFromEitherVersion")
  public void testDeleteSideEffectsGetThePreviousValueInFull(boolean ownerTypeFromNewerVersion) {
    // A DELETE removes the stored value in full, so its side effects see every reference it held,
    // including those to entity types this version doesn't know, whether the value is valid here
    // or holds an owner type only a newer version defines.
    MetadataChangeLog mcl = ownershipDelete("postcommit.delete", ownerTypeFromNewerVersion);
    MCLItem item = EntityServiceImpl.sideEffectItem(opContext, mcl);
    Ownership previous = item.getPreviousAspect(Ownership.class);

    assertEquals(item.getChangeType(), ChangeType.DELETE);
    assertNotNull(previous);
    assertEquals(
        previous.getOwners().stream().map(owner -> owner.getOwner().toString()).toList(),
        List.of("urn:li:corpuser:alice", "urn:li:entityTypeFromNewerBuild:carol"));
    assertEquals(item.getPreviousSystemMetadata(), mcl.getPreviousSystemMetadata());
  }

  @Test
  public void testDeleteStrictHandlingFailsWhenThePreviousValueIsFromANewerVersion() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    MetadataChangeLog mcl = ownershipDelete("postcommit.delete.strict", true);

    assertThrows(ValidationException.class, () -> EntityServiceImpl.sideEffectItem(opContext, mcl));
  }

  private MetadataChangeLog ownershipDelete(String name, boolean ownerTypeFromNewerVersion) {
    Urn urn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + name + ",PROD)");
    Owner alice =
        new Owner().setOwner(UrnUtils.getUrn("urn:li:corpuser:alice")).setType(OwnershipType.NONE);
    if (ownerTypeFromNewerVersion) {
      alice.data().put("type", "OWNER_TYPE_FROM_NEWER_BUILD");
    }
    Owner newerEntityOwner =
        new Owner()
            .setOwner(UrnUtils.getUrn("urn:li:entityTypeFromNewerBuild:carol"))
            .setType(OwnershipType.TECHNICAL_OWNER);
    return PegasusUtils.constructMCL(
        new MetadataChangeProposal()
            .setEntityUrn(urn)
            .setEntityType(urn.getEntityType())
            .setAspectName(OWNERSHIP_ASPECT_NAME)
            .setChangeType(ChangeType.DELETE),
        PegasusUtils.urnToEntityName(urn),
        urn,
        ChangeType.DELETE,
        OWNERSHIP_ASPECT_NAME,
        TEST_AUDIT_STAMP,
        null,
        null,
        new Ownership().setOwners(new OwnerArray(alice, newerEntityOwner)),
        SystemMetadataUtils.createDefaultSystemMetadata().setVersion("7"));
  }

  private MetadataChangeLog ownershipChangeAwayFromNewerOwnerType(String name) {
    // An owner of an entity type only the newer version registered.
    Owner newerEntityOwner =
        new Owner()
            .setOwner(UrnUtils.getUrn("urn:li:entityTypeFromNewerBuild:carol"))
            .setType(OwnershipType.TECHNICAL_OWNER);
    return ownershipChangeFrom(
        name,
        new Ownership().setOwners(new OwnerArray(ownerWithNewerType(), newerEntityOwner)),
        SystemMetadataUtils.createDefaultSystemMetadata().setVersion("7"));
  }

  /** Alice, with an owner type this build doesn't define, as a newer version wrote it. */
  private static Owner ownerWithNewerType() {
    Owner owner =
        new Owner().setOwner(UrnUtils.getUrn("urn:li:corpuser:alice")).setType(OwnershipType.NONE);
    owner.data().put("type", "OWNER_TYPE_FROM_NEWER_BUILD");
    return owner;
  }

  /** A save that replaces the stored {@code previous} ownership with Bob as the only owner. */
  private MetadataChangeLog ownershipChangeFrom(
      String name, Ownership previous, SystemMetadata previousSystemMetadata) {
    Urn urn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + name + ",PROD)");
    Ownership current =
        new Ownership()
            .setOwners(
                new OwnerArray(
                    new Owner()
                        .setOwner(UrnUtils.getUrn("urn:li:corpuser:bob"))
                        .setType(OwnershipType.TECHNICAL_OWNER)));
    return PegasusUtils.constructMCL(
        new MetadataChangeProposal()
            .setEntityUrn(urn)
            .setEntityType(urn.getEntityType())
            .setAspectName(OWNERSHIP_ASPECT_NAME)
            .setChangeType(ChangeType.UPSERT)
            .setAspect(GenericRecordUtils.serializeAspect(current)),
        PegasusUtils.urnToEntityName(urn),
        urn,
        OWNERSHIP_ASPECT_NAME,
        TEST_AUDIT_STAMP,
        current,
        SystemMetadataUtils.createDefaultSystemMetadata(),
        previous,
        previousSystemMetadata);
  }

  @Test
  public void testProduceMCLAsyncSkipsAspectUnknownToRegistry() throws Exception {
    SystemMetadata systemMetadata = SystemMetadataUtils.createDefaultSystemMetadata();
    MetadataChangeLog knownMcl =
        PegasusUtils.constructMCL(
            testMCP,
            PegasusUtils.urnToEntityName(TEST_URN),
            TEST_URN,
            STATUS_ASPECT_NAME,
            TEST_AUDIT_STAMP,
            newAspect,
            systemMetadata,
            oldAspect,
            null);
    MetadataChangeLog unknownMcl = knownMcl.copy().setAspectName("aspectFromNewerBuild");

    List<MCLEmitResult> results =
        entityService.produceMCLAsync(opContext, List.of(knownMcl, unknownMcl));

    assertEquals(results.size(), 2);
    assertTrue(results.get(0).isEmitted());
    assertFalse(results.get(1).isEmitted());
    assertNull(results.get(1).getMclFuture());
    verify(mockEventProducer, times(1))
        .produceMetadataChangeLog(any(OperationContext.class), any(), any(), eq(knownMcl));
  }

  @Test
  public void testExistsTreatsUnknownEntityTypeAsMissing() {
    EntityServiceImpl service =
        new EntityServiceImpl(
            mockAspectDao,
            mockEventProducer,
            mock(PreProcessHooks.class),
            testConfig(),
            metricUtils);
    Urn unknownEntityUrn = UrnUtils.getUrn("urn:li:entityFromNewerBuild:abc");
    String keyAspectName =
        testEntityRegistry.getEntitySpec(TEST_URN.getEntityType()).getKeyAspectName();
    EntityAspect keyRow = new EntityAspect();
    keyRow.setUrn(TEST_URN.toString());
    keyRow.setAspect(keyAspectName);
    keyRow.setMetadata("{}");
    when(mockAspectDao.batchGet(any(), anySet(), anyBoolean()))
        .thenReturn(
            Map.of(new EntityAspectIdentifier(TEST_URN.toString(), keyAspectName, 0), keyRow));

    Set<Urn> result =
        service.exists(opContext, List.of(TEST_URN, unknownEntityUrn), null, true, false);

    assertEquals(result, Set.of(TEST_URN));
  }

  @Test
  public void testV1GetEntitiesLeavesOutUnknownEntityType() {
    // The v1 batch get builds a snapshot per urn; a urn of an entity type only a newer version
    // registered is left out instead of failing the whole batch.
    EntityServiceImpl service =
        new EntityServiceImpl(
            mockAspectDao,
            mockEventProducer,
            mock(PreProcessHooks.class),
            testConfig(),
            metricUtils);
    when(mockAspectDao.batchGet(any(), anySet(), anyBoolean())).thenReturn(Map.of());

    Map<Urn, com.linkedin.entity.Entity> result =
        service.getEntities(
            opContext,
            Set.of(TEST_URN, UrnUtils.getUrn("urn:li:entityFromNewerBuild:abc")),
            Set.of(),
            true);

    assertEquals(result.keySet(), Set.of(TEST_URN));
  }

  @Test
  public void testListUrnsAndDeleteUrnForUnknownEntityType() {
    // An entity type only a newer version registered (e.g. after a rollback): listing returns
    // nothing without querying, and a delete is rejected with a clear message.
    EntityServiceImpl service =
        new EntityServiceImpl(
            mockAspectDao,
            mockEventProducer,
            mock(PreProcessHooks.class),
            testConfig(),
            metricUtils);

    ListUrnsResult listed = service.listUrns(opContext, "entityFromNewerBuild", 0, 10);

    assertEquals(listed.getTotal().intValue(), 0);
    assertTrue(listed.getEntities().isEmpty());
    verify(mockAspectDao, never()).listUrns(any(), any(), any(), anyInt(), anyInt());
    IllegalArgumentException deleteError =
        expectThrows(
            IllegalArgumentException.class,
            () -> service.deleteUrn(opContext, UrnUtils.getUrn("urn:li:entityFromNewerBuild:abc")));
    assertTrue(deleteError.getMessage().contains("not in the entity registry"));
  }

  @Test
  public void testExistsWithOnlyUnknownEntityTypesSkipsDatabase() {
    EntityServiceImpl service =
        new EntityServiceImpl(
            mockAspectDao,
            mockEventProducer,
            mock(PreProcessHooks.class),
            testConfig(),
            metricUtils);

    Set<Urn> result =
        service.exists(
            opContext,
            List.of(UrnUtils.getUrn("urn:li:entityFromNewerBuild:abc")),
            null,
            true,
            false);

    assertTrue(result.isEmpty());
    verifyNoInteractions(mockAspectDao);
  }

  @Test
  public void testLatestEnvelopedAspectsSkipUnknownEntityType() {
    EntityServiceImpl service =
        new EntityServiceImpl(
            mockAspectDao,
            mockEventProducer,
            mock(PreProcessHooks.class),
            testConfig(),
            metricUtils);
    Urn unknownEntityUrn = UrnUtils.getUrn("urn:li:entityFromNewerBuild:abc");
    EntityAspect statusRow = new EntityAspect();
    statusRow.setUrn(TEST_URN.toString());
    statusRow.setAspect(STATUS_ASPECT_NAME);
    statusRow.setVersion(0L);
    statusRow.setMetadata("{\"removed\":false}");
    statusRow.setCreatedOn(new java.sql.Timestamp(1_700_000_000_000L));
    statusRow.setCreatedBy("urn:li:corpuser:datahub");
    when(mockAspectDao.batchGet(any(), anySet(), anyBoolean()))
        .thenReturn(
            Map.of(
                new EntityAspectIdentifier(TEST_URN.toString(), STATUS_ASPECT_NAME, 0), statusRow));
    String keyAspectName =
        testEntityRegistry.getEntitySpec(TEST_URN.getEntityType()).getKeyAspectName();

    for (boolean alwaysIncludeKeyAspect : List.of(false, true)) {
      Map<Urn, List<EnvelopedAspect>> result =
          service.getLatestEnvelopedAspects(
              opContext,
              Set.of(TEST_URN, unknownEntityUrn),
              Set.of(STATUS_ASPECT_NAME),
              alwaysIncludeKeyAspect);

      assertEquals(result.keySet(), Set.of(TEST_URN));
      Set<String> names =
          result.get(TEST_URN).stream().map(EnvelopedAspect::getName).collect(Collectors.toSet());
      assertEquals(
          names,
          alwaysIncludeKeyAspect
              ? Set.of(STATUS_ASPECT_NAME, keyAspectName)
              : Set.of(STATUS_ASPECT_NAME));
    }
  }

  @Test
  public void testLatestAspectsKeepEmptyResultForUnknownEntityType() {
    Urn unknownEntityUrn = UrnUtils.getUrn("urn:li:entityFromNewerBuild:abc");

    Map<Urn, List<RecordTemplate>> result =
        entityService.getLatestAspects(
            opContext, Set.of(TEST_URN, unknownEntityUrn), Set.of(STATUS_ASPECT_NAME), true);

    assertTrue(result.get(unknownEntityUrn).isEmpty());
    // The known urn still gets its key aspect
    assertEquals(result.get(TEST_URN).size(), 1);
  }

  @Test
  public void testRollbackRunSkipsRowsUnknownToRegistry() {
    EntityServiceImpl service =
        new EntityServiceImpl(
            mockAspectDao,
            mockEventProducer,
            mock(PreProcessHooks.class),
            testConfig(),
            metricUtils);
    List<AspectRowSummary> rows =
        List.of(
            new AspectRowSummary()
                .setUrn(TEST_URN.toString())
                .setAspectName("aspectFromNewerBuild"),
            new AspectRowSummary()
                .setUrn("urn:li:entityFromNewerBuild:abc")
                .setAspectName(STATUS_ASPECT_NAME));

    RollbackRunResult result = service.rollbackRun(opContext, rows, "run-1", true);

    assertTrue(result.getRowsRolledBack().isEmpty());
    assertTrue(result.getRollbackResults().isEmpty());
    verifyNoInteractions(mockAspectDao);
    verify(mockEventProducer, never())
        .produceMetadataChangeLog(any(OperationContext.class), any(), any(), any());
  }

  @Test
  public void testOrdinaryDeleteOfUnknownAspectStillRejected() {
    // Only ingestion rollback skips unknown rows; a direct delete of an unknown aspect is a client
    // error and must still be rejected.
    expectThrows(
        ValidationException.class,
        () ->
            entityService.deleteAspect(
                opContext, TEST_URN.toString(), "aspectFromNewerBuild", Map.of(), true, false));
  }

  @Test
  public void testAlwaysEmitChangeLogFlag() {
    // Arrange
    entityService =
        new EntityServiceImpl(
            mock(AspectDao.class),
            mockEventProducer,
            mock(PreProcessHooks.class),
            testConfig(true, false),
            metricUtils);

    RecordTemplate sameAspect = newAspect;

    // Act
    MetadataChangeLog mcl =
        PegasusUtils.constructMCL(
            testMCP,
            PegasusUtils.urnToEntityName(TEST_URN),
            TEST_URN,
            STATUS_ASPECT_NAME,
            TEST_AUDIT_STAMP,
            sameAspect,
            SystemMetadataUtils.createDefaultSystemMetadata(),
            sameAspect,
            null);

    MCLEmitResult result =
        entityService.conditionallyProduceMCLAsync(
            opContext,
            opContext
                .getEntityRegistry()
                .getEntitySpec(TEST_URN.getEntityType())
                .getAspectSpec(STATUS_ASPECT_NAME),
            mcl);

    // Assert
    assertTrue(
        result.isEmitted(),
        "Should produce MCL when alwaysEmitChangeLog is true, regardless of no-op status");
    verify(mockEventProducer, times(1))
        .produceMetadataChangeLog(any(OperationContext.class), any(), any(), any());
  }

  @Test
  public void testAspectWithLineageRelationship() {
    // Arrange
    Urn datasetUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:test,testAspectWithLineageRelationship,PROD)");
    UpstreamLineage sameLineageAspect = new UpstreamLineage();
    MetadataChangeProposal datasetMCP =
        new MetadataChangeProposal()
            .setEntityUrn(datasetUrn)
            .setEntityType(datasetUrn.getEntityType())
            .setAspectName(UPSTREAM_LINEAGE_ASPECT_NAME)
            .setAspect(GenericRecordUtils.serializeAspect(sameLineageAspect));

    // Act
    MetadataChangeLog mcl =
        PegasusUtils.constructMCL(
            datasetMCP,
            PegasusUtils.urnToEntityName(datasetUrn),
            datasetUrn,
            UPSTREAM_LINEAGE_ASPECT_NAME,
            TEST_AUDIT_STAMP,
            sameLineageAspect,
            SystemMetadataUtils.createDefaultSystemMetadata(),
            sameLineageAspect,
            null);

    MCLEmitResult result =
        entityService.conditionallyProduceMCLAsync(
            opContext,
            opContext
                .getEntityRegistry()
                .getEntitySpec(datasetUrn.getEntityType())
                .getAspectSpec(UPSTREAM_LINEAGE_ASPECT_NAME),
            mcl);

    // Assert
    assertTrue(
        result.isEmitted(),
        "Should produce MCL when aspect has lineage relationship, regardless of no-op status");
    verify(mockEventProducer, times(1))
        .produceMetadataChangeLog(any(OperationContext.class), any(), any(), any());
  }

  @Test
  public void testIngestTimeseriesProposal() {
    // Create a spy of the EntityServiceImpl to track method calls
    EntityServiceImpl entityServiceSpy = spy(entityService);

    Urn timeseriesUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:test,timeseriesTest,PROD)");
    DatasetProfile datasetProfile = new DatasetProfile();
    datasetProfile.setRowCount(1000);
    datasetProfile.setColumnCount(15);
    datasetProfile.setTimestampMillis(0L);

    // Create a mock AspectsBatch with timeseries aspects
    AspectsBatch mockBatch =
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(
                List.of(
                    ChangeItemImpl.builder()
                        .urn(timeseriesUrn)
                        .aspectName(DATASET_PROFILE_ASPECT_NAME)
                        .recordTemplate(datasetProfile)
                        .changeType(ChangeType.UPSERT)
                        .auditStamp(TEST_AUDIT_STAMP)
                        .build(opContext.getAspectRetriever()),
                    ChangeItemImpl.builder()
                        .urn(timeseriesUrn)
                        .aspectName(DATASET_PROFILE_ASPECT_NAME)
                        .recordTemplate(datasetProfile)
                        .changeType(ChangeType.UPSERT)
                        .auditStamp(TEST_AUDIT_STAMP)
                        .build(opContext.getAspectRetriever())))
            .build(opContext);

    // Test case 1: async = true path
    // Arrange
    doReturn(Stream.empty())
        .when(entityServiceSpy)
        .ingestProposalAsync(any(OperationContext.class), any(AspectsBatch.class));

    // Act
    entityServiceSpy.ingestTimeseriesProposal(opContext, mockBatch, true);

    // Verify
    verify(entityServiceSpy, times(1))
        .ingestProposalAsync(any(OperationContext.class), any(AspectsBatch.class));
    verify(entityServiceSpy, never())
        .ingestProposalSync(any(OperationContext.class), any(AspectsBatch.class));

    // Test case 2: async = false path
    // Arrange
    org.mockito.Mockito.reset(entityServiceSpy);
    doReturn(Stream.empty())
        .when(entityServiceSpy)
        .ingestProposalSync(any(OperationContext.class), any(AspectsBatch.class));

    // Act
    entityServiceSpy.ingestTimeseriesProposal(opContext, mockBatch, false);

    // Verify
    verify(entityServiceSpy, never())
        .ingestProposalAsync(any(OperationContext.class), any(AspectsBatch.class));
    verify(entityServiceSpy, times(1))
        .ingestProposalSync(any(OperationContext.class), any(AspectsBatch.class));
  }

  @Test
  public void testApplyPostCommitMcpSideEffectsDeletesSyncUpsertsAsync() {
    EntityServiceImpl entityServiceSpy = spy(entityService);
    doReturn(Stream.empty())
        .when(entityServiceSpy)
        .ingestProposalAsync(any(OperationContext.class), any(AspectsBatch.class));
    doReturn(Optional.empty())
        .when(entityServiceSpy)
        .deleteAspect(any(), anyString(), anyString(), any(), anyBoolean());

    Urn fieldUrn =
        UrnUtils.getUrn(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD),col_a)");
    MCPItem deleteItem = mock(MCPItem.class);
    when(deleteItem.getChangeType()).thenReturn(ChangeType.DELETE);
    when(deleteItem.getUrn()).thenReturn(fieldUrn);
    when(deleteItem.getAspectName()).thenReturn(DOMAINS_ASPECT_NAME);

    MCPItem keyDeleteItem = mock(MCPItem.class);
    when(keyDeleteItem.getChangeType()).thenReturn(ChangeType.DELETE);
    when(keyDeleteItem.getUrn()).thenReturn(fieldUrn);
    when(keyDeleteItem.getAspectName()).thenReturn(SCHEMA_FIELD_KEY_ASPECT);

    MCPItem upsertItem = mock(MCPItem.class);
    when(upsertItem.getChangeType()).thenReturn(ChangeType.UPSERT);
    when(upsertItem.getUrn()).thenReturn(fieldUrn);
    when(upsertItem.getAspectName()).thenReturn(STATUS_ASPECT_NAME);

    entityServiceSpy.applyPostCommitMcpSideEffects(
        opContext, List.of(deleteItem, keyDeleteItem, upsertItem), false);

    verify(entityServiceSpy, times(1))
        .deleteAspect(
            eq(opContext), eq(fieldUrn.toString()), eq(DOMAINS_ASPECT_NAME), any(), eq(false));
    verify(entityServiceSpy, times(1))
        .deleteAspect(
            eq(opContext), eq(fieldUrn.toString()), eq(SCHEMA_FIELD_KEY_ASPECT), any(), eq(true));
    verify(entityServiceSpy, times(1)).ingestProposalAsync(eq(opContext), any(AspectsBatch.class));
  }

  @Test
  public void postCommitSideEffectProduceFailureIsCounted() {
    // Regression: a failed produce of one side-effect chunk, after the source write committed,
    // failed the write and skipped the later chunks; swallowed, it left only a log line, or was
    // counted once per chunk rather than once per item it may have lost.
    final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    final OperationContext countingContext = contextCountingInto(meterRegistry);
    final int sideEffectCount = EntityServiceImpl.MCP_SIDE_EFFECT_KAFKA_BATCH_SIZE + 1;
    final List<MCPItem> sideEffects = statusSideEffects(sideEffectCount);
    final Set<Urn> firstChunk =
        sideEffects.stream()
            .limit(EntityServiceImpl.MCP_SIDE_EFFECT_KAFKA_BATCH_SIZE)
            .map(MCPItem::getUrn)
            .collect(Collectors.toSet());
    final Urn secondChunkUrn = sideEffects.get(sideEffectCount - 1).getUrn();
    when(mockEventProducer.produceMetadataChangeProposal(
            any(OperationContext.class), any(Urn.class), any(MCPItem.class)))
        .thenAnswer(
            invocation ->
                firstChunk.contains(invocation.<Urn>getArgument(1))
                    ? CompletableFuture.failedFuture(new RuntimeException("produce failed"))
                    : CompletableFuture.completedFuture(null));

    entityService.applyPostCommitMcpSideEffects(countingContext, sideEffects, false);

    verify(mockEventProducer, times(1))
        .produceMetadataChangeProposal(
            any(OperationContext.class), eq(secondChunkUrn), any(MCPItem.class));
    assertEquals(
        sideEffectProduceFailures(meterRegistry),
        (double) EntityServiceImpl.MCP_SIDE_EFFECT_KAFKA_BATCH_SIZE);
  }

  @Test
  public void postCommitSideEffectDeleteFailureIsCounted() {
    // Regression: a failed side-effect delete, after the source write committed, left only a log
    // line.
    final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    final EntityServiceImpl entityServiceSpy = spy(entityService);
    doThrow(new RuntimeException("delete failed"))
        .when(entityServiceSpy)
        .deleteAspect(any(), anyString(), anyString(), any(), anyBoolean());
    final Urn fieldUrn =
        UrnUtils.getUrn(
            "urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD),col_a)");
    final List<MCPItem> deletes = new ArrayList<>();
    for (String aspectName : List.of(DOMAINS_ASPECT_NAME, STATUS_ASPECT_NAME)) {
      final MCPItem delete = mock(MCPItem.class);
      when(delete.getChangeType()).thenReturn(ChangeType.DELETE);
      when(delete.getUrn()).thenReturn(fieldUrn);
      when(delete.getAspectName()).thenReturn(aspectName);
      deletes.add(delete);
    }

    entityServiceSpy.applyPostCommitMcpSideEffects(
        contextCountingInto(meterRegistry), deletes, false);

    assertEquals(counted(meterRegistry, "post_commit_side_effect_delete_failed"), 2.0);
  }

  @Test
  public void postCommitSideEffectValidationFailureFailsWrite() {
    // Regression: the catch around the produce also swallowed a validator refusing a side effect,
    // so the write reported success and the side effect was never produced.
    final EntityRegistry registry = spy(TestOperationContexts.defaultEntityRegistry());
    doReturn(List.of(new RejectingStatusValidator()))
        .when(registry)
        .getAllAspectPayloadValidators();
    final OperationContext rejectingContext =
        TestOperationContexts.systemContextNoSearchAuthorization(registry);

    assertThrows(
        ValidationException.class,
        () ->
            entityService.applyPostCommitMcpSideEffects(
                rejectingContext, statusSideEffects(1), false));
  }

  @Test
  public void postCommitSideEffectInterruptIsNotSwallowed() throws Exception {
    // Regression: an interrupt while waiting on the produce was swallowed with the flag cleared,
    // and the next chunk was produced.
    final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    // What Future.get() does when the waiting thread is interrupted.
    final Future<?> interrupted = mock(Future.class);
    doThrow(new InterruptedException("interrupted")).when(interrupted).get();
    doReturn(interrupted)
        .when(mockEventProducer)
        .produceMetadataChangeProposal(
            any(OperationContext.class), any(Urn.class), any(MCPItem.class));
    try {
      final RuntimeException thrown =
          expectThrows(
              RuntimeException.class,
              () ->
                  entityService.applyPostCommitMcpSideEffects(
                      contextCountingInto(meterRegistry),
                      statusSideEffects(EntityServiceImpl.MCP_SIDE_EFFECT_KAFKA_BATCH_SIZE * 2),
                      false));

      assertTrue(thrown.getCause() instanceof InterruptedException);
      assertTrue(Thread.currentThread().isInterrupted());
      assertEquals(sideEffectProduceFailures(meterRegistry), 0.0);
    } finally {
      Thread.interrupted();
    }
  }

  private List<MCPItem> statusSideEffects(final int count) {
    final List<MCPItem> sideEffects = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      sideEffects.add(
          ChangeItemImpl.builder()
              .urn(UrnUtils.getUrn("urn:li:corpuser:sideEffect" + i))
              .aspectName(STATUS_ASPECT_NAME)
              .recordTemplate(new Status().setRemoved(false))
              .systemMetadata(new SystemMetadata())
              .auditStamp(TEST_AUDIT_STAMP)
              .build(opContext.getAspectRetriever()));
    }
    return sideEffects;
  }

  /** {@link #opContext} with its metrics recorded in {@code meterRegistry}. */
  private OperationContext contextCountingInto(final SimpleMeterRegistry meterRegistry) {
    return opContext.toBuilder()
        .systemTelemetryContext(
            SystemTelemetryContext.builder()
                .tracer(SystemTelemetryContext.TEST.getTracer())
                .metricUtils(MetricUtils.builder().registry(meterRegistry).build())
                .build())
        .build(opContext.getSystemActorContext().getAuthentication(), false);
  }

  private static double sideEffectProduceFailures(final SimpleMeterRegistry meterRegistry) {
    return counted(meterRegistry, "post_commit_side_effect_produce_failed");
  }

  private static double counted(final SimpleMeterRegistry meterRegistry, final String metricName) {
    return Optional.ofNullable(
            meterRegistry.find(MetricRegistry.name(EntityServiceImpl.class, metricName)).counter())
        .map(counter -> counter.count())
        .orElse(0.0);
  }

  /** Refuses every proposed status write. */
  private static final class RejectingStatusValidator extends AspectPayloadValidator {
    private AspectPluginConfig config =
        AspectPluginConfig.builder()
            .className(RejectingStatusValidator.class.getName())
            .enabled(true)
            .supportedOperations(List.of(ChangeType.UPSERT.toString()))
            .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
            .build();

    @Override
    public AspectPluginConfig getConfig() {
      return config;
    }

    @Override
    public AspectPayloadValidator setConfig(AspectPluginConfig config) {
      this.config = config;
      return this;
    }

    @Override
    protected Stream<AspectValidationException> validateProposedAspects(
        OperationFingerprint operationContext,
        Collection<? extends BatchItem> mcpItems,
        RetrieverContext retrieverContext) {
      return mcpItems.stream()
          .filter(item -> item.getAspectName().equals(STATUS_ASPECT_NAME))
          .map(item -> AspectValidationException.forItem(item, "status write refused"));
    }

    @Override
    protected Stream<AspectValidationException> validatePreCommitAspects(
        OperationFingerprint operationContext,
        Collection<ChangeMCP> changeMCPs,
        RetrieverContext retrieverContext) {
      return Stream.empty();
    }
  }

  @Test
  public void testIngestTimeseriesProposalUnsupported() {
    // Create a spy of the EntityServiceImpl to track method calls
    EntityServiceImpl entityServiceSpy = spy(entityService);

    Urn timeseriesUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:test,timeseriesUnsupportedTest,PROD)");

    // Create a mock AspectsBatch with timeseries aspects
    AspectsBatch mockBatch =
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(
                List.of(
                    DeleteItemImpl.builder()
                        .urn(timeseriesUrn)
                        .aspectName(DATASET_PROFILE_ASPECT_NAME)
                        .auditStamp(TEST_AUDIT_STAMP)
                        .build(opContext.getAspectRetriever()),
                    DeleteItemImpl.builder()
                        .urn(timeseriesUrn)
                        .aspectName(DATASET_PROFILE_ASPECT_NAME)
                        .auditStamp(TEST_AUDIT_STAMP)
                        .build(opContext.getAspectRetriever())))
            .build(opContext);

    try {
      entityServiceSpy.ingestTimeseriesProposal(opContext, mockBatch, true);
      fail("Should throw IllegalArgumentException for non-UPSERT change types");
    } catch (IllegalArgumentException e) {
      // Expected
    }
  }

  /**
   * Tests an end-to-end scenario with createDefaultAspects=true, ensuring that both the aspects are
   * restored to the index and default aspects are created.
   */
  @Test
  public void testRestoreIndicesEndToEndWithDefaultAspects() throws Exception {
    // Setup mock AspectDao
    AspectDao mockAspectDao = mock(AspectDao.class);
    PartitionedStream<EbeanAspectV2> mockStream = mock(PartitionedStream.class);

    // Create test aspects
    List<EbeanAspectV2> batch = new ArrayList<>();

    // Dataset aspect
    EbeanAspectV2 datasetAspect =
        new EbeanAspectV2(
            "urn:li:dataset:(urn:li:dataPlatform:test,defaultAspectsTest,PROD)",
            STATUS_ASPECT_NAME,
            0L,
            RecordUtils.toJsonString(new Status().setRemoved(false)),
            new Timestamp(System.currentTimeMillis()),
            TEST_AUDIT_STAMP.getActor().toString(),
            null,
            RecordUtils.toJsonString(SystemMetadataUtils.createDefaultSystemMetadata()));
    batch.add(datasetAspect);

    // Setup mock stream
    when(mockStream.partition(anyInt())).thenReturn(Stream.of(batch.stream()));
    when(mockAspectDao.streamAspectBatches(any(), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(mockStream));

    // Setup mock EventProducer
    EventProducer mockEventProducer = mock(EventProducer.class);
    when(mockEventProducer.produceMetadataChangeLog(
            any(OperationContext.class), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(null));

    // Create EntityServiceImpl with mocks
    EntityServiceImpl entityServiceSpy =
        spy(
            new EntityServiceImpl(
                mockAspectDao,
                mockEventProducer,
                mock(PreProcessHooks.class),
                testConfig(false, false),
                metricUtils));

    // Mock ingestProposalSync to capture default aspects
    ArgumentCaptor<AspectsBatch> batchCaptor = ArgumentCaptor.forClass(AspectsBatch.class);
    doReturn(Stream.empty())
        .when(entityServiceSpy)
        .ingestProposalSync(any(OperationContext.class), batchCaptor.capture());

    // Create RestoreIndicesArgs with createDefaultAspects set to true
    RestoreIndicesArgs args =
        new RestoreIndicesArgs()
            .start(0)
            .limit(100)
            .batchSize(50)
            .batchDelayMs(0L)
            .createDefaultAspects(true); // Explicitly set to true

    // Execute the method under test
    List<RestoreIndicesResult> results =
        entityServiceSpy.restoreIndices(opContext, args, message -> {});

    // Verify results
    assertNotNull(results);
    assertEquals(1, results.size());

    // Verify MCL production
    verify(mockEventProducer)
        .produceMetadataChangeLog(any(OperationContext.class), any(), any(), any());

    // Verify default aspect creation was attempted
    verify(entityServiceSpy).ingestProposalSync(any(OperationContext.class), any());

    // Verify the captured batch contains aspects
    AspectsBatch capturedBatch = batchCaptor.getValue();
    assertNotNull(capturedBatch);
    assertFalse(capturedBatch.getItems().isEmpty());

    // Verify the defaultAspectsCreated count in results
    assertTrue(results.get(0).defaultAspectsCreated >= 0);
  }

  /**
   * Tests an end-to-end scenario with createDefaultAspects=false, ensuring that only aspects are
   * restored to the index without creating default aspects.
   */
  @Test
  public void testRestoreIndicesEndToEndWithoutDefaultAspects() throws Exception {
    // Setup mock AspectDao
    AspectDao mockAspectDao = mock(AspectDao.class);
    PartitionedStream<EbeanAspectV2> mockStream = mock(PartitionedStream.class);

    // Create test aspects
    List<EbeanAspectV2> batch = new ArrayList<>();

    // Dataset aspect
    EbeanAspectV2 datasetAspect =
        new EbeanAspectV2(
            "urn:li:dataset:(urn:li:dataPlatform:test,defaultAspectsTest,PROD)",
            STATUS_ASPECT_NAME,
            0L,
            RecordUtils.toJsonString(new Status().setRemoved(false)),
            new Timestamp(System.currentTimeMillis()),
            TEST_AUDIT_STAMP.getActor().toString(),
            null,
            RecordUtils.toJsonString(SystemMetadataUtils.createDefaultSystemMetadata()));
    batch.add(datasetAspect);

    // Setup mock stream
    when(mockStream.partition(anyInt())).thenReturn(Stream.of(batch.stream()));
    when(mockAspectDao.streamAspectBatches(any(), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(mockStream));

    // Setup mock EventProducer
    EventProducer mockEventProducer = mock(EventProducer.class);
    when(mockEventProducer.produceMetadataChangeLog(
            any(OperationContext.class), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(null));

    // Create EntityServiceImpl with mocks
    EntityServiceImpl entityServiceSpy =
        spy(
            new EntityServiceImpl(
                mockAspectDao,
                mockEventProducer,
                mock(PreProcessHooks.class),
                testConfig(false, false),
                metricUtils));

    // Simply stub the method without capturing
    doReturn(Stream.empty())
        .when(entityServiceSpy)
        .ingestProposalSync(any(OperationContext.class), any(AspectsBatch.class));

    // Create RestoreIndicesArgs with createDefaultAspects set to false
    RestoreIndicesArgs args =
        new RestoreIndicesArgs()
            .start(0)
            .limit(100)
            .batchSize(50)
            .batchDelayMs(0L)
            .createDefaultAspects(false); // Explicitly set to false

    // Execute the method under test
    List<RestoreIndicesResult> results =
        entityServiceSpy.restoreIndices(opContext, args, message -> {});

    // Verify results
    assertNotNull(results);
    assertEquals(1, results.size());

    // Verify MCL production
    verify(mockEventProducer)
        .produceMetadataChangeLog(any(OperationContext.class), any(), any(), any());

    // Verify default aspect creation was never attempted
    verify(entityServiceSpy, never()).ingestProposalSync(any(OperationContext.class), any());

    // Don't try to use the capturedBatch since the method should never be called
    // Instead, verify the defaultAspectsCreated count in results is 0
    assertEquals(0, results.get(0).defaultAspectsCreated);
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testRestoreIndicesSkipsRowsOfRetiredNamesAndRestoresTheRest(
      UnknownDataHandlingModes.Mode mode) throws Exception {
    mode.use();
    EntityRegistry registry = spy(TestOperationContexts.defaultEntityRegistry());
    doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();
    OperationContext context =
        spy(TestOperationContexts.systemContextNoSearchAuthorization(registry));
    MetricUtils metrics = mock(MetricUtils.class);
    when(context.getMetricUtils()).thenReturn(Optional.of(metrics));
    String status = RecordUtils.toJsonString(new Status().setRemoved(false));
    PartitionedStream<EbeanAspectV2> rows = mock(PartitionedStream.class);
    when(rows.partition(anyInt()))
        .thenReturn(
            Stream.of(
                Stream.of(
                    aspectRow(RetiredNamesForTests.DATASET_URN, STATUS_ASPECT_NAME, status),
                    aspectRow(
                        RetiredNamesForTests.DATASET_URN,
                        RetiredNamesForTests.RETIRED_ASPECT,
                        "{}"),
                    aspectRow(
                        RetiredNamesForTests.RETIRED_ENTITY_URN, STATUS_ASPECT_NAME, status))));
    AspectDao aspectDao = mock(AspectDao.class);
    when(aspectDao.streamAspectBatches(any(), any(), any()))
        .thenAnswer(
            inv ->
                ((Function<PartitionedStream<EbeanAspectV2>, Object>) inv.getArgument(2))
                    .apply(rows));
    EntityServiceImpl service =
        new EntityServiceImpl(
            aspectDao, mockEventProducer, mock(PreProcessHooks.class), testConfig(), metricUtils);

    List<RestoreIndicesResult> results =
        service.restoreIndices(
            context,
            new RestoreIndicesArgs()
                .start(0)
                .limit(100)
                .batchSize(3)
                .batchDelayMs(0L)
                .createDefaultAspects(false),
            message -> {});

    // The retired rows are left for the cleanup step; the rest of their batch is restored.
    assertEquals(results.size(), 1);
    assertEquals(results.get(0).rowsMigrated, 1);
    verify(mockEventProducer)
        .produceMetadataChangeLog(
            any(OperationContext.class),
            eq(UrnUtils.getUrn(RetiredNamesForTests.DATASET_URN)),
            any(),
            any());
    verify(mockEventProducer, times(1))
        .produceMetadataChangeLog(any(OperationContext.class), any(), any(), any());
    verify(metrics, times(2)).increment(EntityUtils.class, UnknownDataGuard.SKIPPED_METRIC, 1);
  }

  private EbeanAspectV2 aspectRow(String urn, String aspectName, String metadata) {
    return new EbeanAspectV2(
        urn,
        aspectName,
        0L,
        metadata,
        new Timestamp(System.currentTimeMillis()),
        TEST_AUDIT_STAMP.getActor().toString(),
        null,
        RecordUtils.toJsonString(SystemMetadataUtils.createDefaultSystemMetadata()));
  }

  /**
   * Tests the continuation behavior of restoreIndices when an exception occurs. It should continue
   * processing other aspects even if one fails.
   */
  @Test
  public void testRestoreIndicesContinuationOnException() throws Exception {
    // Setup mock AspectDao
    AspectDao mockAspectDao = mock(AspectDao.class);
    PartitionedStream<EbeanAspectV2> mockStream = mock(PartitionedStream.class);

    // Create test aspects
    List<EbeanAspectV2> batch = new ArrayList<>();

    // First aspect (will succeed)
    EbeanAspectV2 successAspect =
        new EbeanAspectV2(
            "urn:li:dataset:(urn:li:dataPlatform:test,success,PROD)",
            STATUS_ASPECT_NAME,
            0L,
            RecordUtils.toJsonString(new Status().setRemoved(false)),
            new Timestamp(System.currentTimeMillis()),
            TEST_AUDIT_STAMP.getActor().toString(),
            null,
            RecordUtils.toJsonString(SystemMetadataUtils.createDefaultSystemMetadata()));
    batch.add(successAspect);

    // Second aspect (will fail)
    EbeanAspectV2 failAspect =
        new EbeanAspectV2(
            "urn:li:dataset:(urn:li:dataPlatform:test,fail,PROD)",
            STATUS_ASPECT_NAME,
            0L,
            "INVALID_JSON", // This will cause deserialization to fail
            new Timestamp(System.currentTimeMillis()),
            TEST_AUDIT_STAMP.getActor().toString(),
            null,
            RecordUtils.toJsonString(SystemMetadataUtils.createDefaultSystemMetadata()));
    batch.add(failAspect);

    // Third aspect (will succeed)
    EbeanAspectV2 anotherSuccessAspect =
        new EbeanAspectV2(
            "urn:li:dataset:(urn:li:dataPlatform:test,anotherSuccess,PROD)",
            STATUS_ASPECT_NAME,
            0L,
            RecordUtils.toJsonString(new Status().setRemoved(false)),
            new Timestamp(System.currentTimeMillis()),
            TEST_AUDIT_STAMP.getActor().toString(),
            null,
            RecordUtils.toJsonString(SystemMetadataUtils.createDefaultSystemMetadata()));
    batch.add(anotherSuccessAspect);

    // Setup mock stream to create two separate batches
    // This is the key change - we need to separate the failing aspect into its own batch
    when(mockStream.partition(anyInt()))
        .thenReturn(
            Stream.of(
                // First batch with success aspect
                Stream.of(successAspect),
                // Second batch with failing aspect
                Stream.of(failAspect),
                // Third batch with another success aspect
                Stream.of(anotherSuccessAspect)));

    when(mockAspectDao.streamAspectBatches(any(), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(mockStream));

    // Setup mock EventProducer
    EventProducer mockEventProducer = mock(EventProducer.class);
    when(mockEventProducer.produceMetadataChangeLog(
            any(OperationContext.class),
            argThat(
                urn ->
                    urn.toString()
                        .contains("success")), // Only succeed for URNs containing "success"
            any(),
            any()))
        .thenReturn(CompletableFuture.completedFuture(null));

    EntityServiceImpl entityService =
        new EntityServiceImpl(
            mockAspectDao,
            mockEventProducer,
            mock(PreProcessHooks.class),
            testConfig(),
            metricUtils);

    // Create RestoreIndicesArgs
    RestoreIndicesArgs args =
        new RestoreIndicesArgs()
            .start(0)
            .limit(100)
            .batchSize(1) // Process one aspect at a time
            .batchDelayMs(0L)
            .createDefaultAspects(false); // Avoid additional complexity

    // Execute the method under test
    List<RestoreIndicesResult> results =
        entityService.restoreIndices(opContext, args, message -> {});

    // Verify results
    assertNotNull(results);
    // One result per batch: processing continues past the failing batch, which is reported as
    // failed instead of being dropped so callers can tell it from end-of-data
    assertEquals(3, results.size());

    assertFalse(results.get(0).failed);
    assertEquals(1, results.get(0).rowsMigrated);
    assertTrue(results.get(1).failed);
    assertEquals(0, results.get(1).rowsMigrated);
    assertFalse(results.get(2).failed);
    assertEquals(1, results.get(2).rowsMigrated);

    // Verify total calls to produceMetadataChangeLog (one for each successful aspect)
    verify(mockEventProducer, times(2))
        .produceMetadataChangeLog(any(OperationContext.class), any(), any(), any());
  }

  @Test
  public void testDeleteAspectWithoutMCL_EntityNotFoundException() {
    // Mock AspectDao
    AspectDao mockAspectDao = mock(AspectDao.class);
    EventProducer mockEventProducer = mock(EventProducer.class);

    // Create entity service with mocked components
    EntityServiceImpl entityService =
        new EntityServiceImpl(
            mockAspectDao,
            mockEventProducer,
            mock(PreProcessHooks.class),
            testConfig(),
            metricUtils);

    // Create test inputs
    Urn testUrn = UrnUtils.getUrn("urn:li:corpuser:test");
    String aspectName = "status";
    Map<String, String> conditions = Collections.singletonMap("runId", "test-run-id");

    // This is the key part - we need to make runInTransactionWithRetry actually execute
    // the function that's passed to it, so the getLatestAspect call inside it will throw
    doAnswer(
            invocation -> {
              // New signature: runInTransactionWithRetry(OperationContext, Function, int).
              // Function is at index 1, not 0.
              Function<TransactionContext, TransactionResult<RollbackResult>> function =
                  invocation.getArgument(1);
              TransactionContext txContext = TransactionContext.empty(3);

              // Before calling the function, set up the mock that will throw inside it
              when(mockAspectDao.getLatestAspect(
                      any(OperationContext.class),
                      eq(testUrn.toString()),
                      eq(aspectName),
                      eq(false)))
                  .thenThrow(
                      new EntityNotFoundException("Lazy loading failed - Bean has been deleted"));

              try {
                // This will execute the transaction function, which should call getLatestAspect
                // and catch the exception
                return function.apply(txContext).getResults();
              } catch (Exception e) {
                // If any exception escapes, it means our test is wrong
                fail("Exception should be caught inside transaction function: " + e.getMessage());
                return Optional.empty();
              }
            })
        .when(mockAspectDao)
        .runInTransactionWithRetry(any(), any(), anyInt());

    // Create a counter mock
    Counter mockCounter = mock(Counter.class);

    // Mock the metricUtils
    MetricUtils metricUtils = mock(MetricUtils.class);
    OperationContext testContext =
        opContext.toBuilder()
            .systemTelemetryContext(
                SystemTelemetryContext.builder()
                    .metricUtils(metricUtils)
                    .tracer(mock(Tracer.class))
                    .build())
            .build(opContext.getSystemActorContext().getAuthentication(), false);

    // Execute the method
    RollbackResult result =
        entityService.deleteAspectWithoutMCL(
            testContext, testUrn.toString(), aspectName, conditions, true);

    // Verify result is null
    assertNull(result, "Result should be null when EntityNotFoundException is caught");

    // Verify metric was incremented
    verify(metricUtils, times(1))
        .increment(eq(EntityServiceImpl.class), eq("delete_nonexisting"), eq(1d));
  }

  @Test
  public void testDeleteAspectWithoutMCL_EmptyVersionRangeRollsBack() throws URISyntaxException {
    AspectDao mockAspectDao = mock(AspectDao.class);
    EntityServiceImpl entityService =
        new EntityServiceImpl(
            mockAspectDao,
            mock(EventProducer.class),
            mock(PreProcessHooks.class),
            testConfig(),
            metricUtils);

    Urn testUrn = UrnUtils.getUrn("urn:li:corpuser:emptyVersionRange");
    String aspectName = STATUS_ASPECT_NAME;
    SystemMetadata systemMetadata = SystemMetadataUtils.createDefaultSystemMetadata();

    EbeanAspectV2 statusRow =
        new EbeanAspectV2(
            testUrn.toString(),
            aspectName,
            0L,
            RecordUtils.toJsonString(new Status().setRemoved(false)),
            new Timestamp(System.currentTimeMillis()),
            TEST_AUDIT_STAMP.getActor().toString(),
            null,
            RecordUtils.toJsonString(systemMetadata));
    SystemAspect latestStatus =
        EbeanSystemAspect.builder().forUpdate(statusRow, testEntityRegistry);

    when(mockAspectDao.getLatestAspect(
            any(OperationContext.class), eq(testUrn.toString()), eq(aspectName), eq(false)))
        .thenReturn(latestStatus);
    when(mockAspectDao.getVersionRange(
            any(OperationContext.class), eq(testUrn.toString()), eq(aspectName)))
        .thenReturn(Pair.of(-1L, -1L));

    doAnswer(
            invocation -> {
              Function<TransactionContext, TransactionResult<RollbackResult>> function =
                  invocation.getArgument(1);
              return function.apply(TransactionContext.empty(3)).getResults();
            })
        .when(mockAspectDao)
        .runInTransactionWithRetry(any(), any(), anyInt());

    RollbackResult result =
        entityService.deleteAspectWithoutMCL(
            opContext, testUrn.toString(), aspectName, Collections.emptyMap(), false);

    assertNull(result);
    verify(mockAspectDao)
        .getVersionRange(any(OperationContext.class), eq(testUrn.toString()), eq(aspectName));
    verify(mockAspectDao, never())
        .deleteUrn(any(OperationContext.class), any(), eq(testUrn.toString()));
    verify(mockAspectDao, never())
        .getAspect(any(OperationContext.class), eq(testUrn.toString()), eq(aspectName), anyLong());
  }

  @Test
  public void testRestoreIndicesWithNullSystemMetadata() {
    // Setup mock AspectDao
    AspectDao mockAspectDao = mock(AspectDao.class);
    PartitionedStream<EbeanAspectV2> mockStream = mock(PartitionedStream.class);

    // Create test aspects
    List<EbeanAspectV2> batch = new ArrayList<>();

    // Create an aspect with null system metadata
    Urn testUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:test,nullMetadataTest,PROD)");
    Status testStatus = new Status().setRemoved(false);

    EbeanAspectV2 aspectWithNullMetadata =
        new EbeanAspectV2(
            testUrn.toString(),
            STATUS_ASPECT_NAME,
            0L,
            RecordUtils.toJsonString(testStatus),
            new Timestamp(System.currentTimeMillis()),
            TEST_AUDIT_STAMP.getActor().toString(),
            null,
            null // Explicitly set systemMetadata to null
            );
    batch.add(aspectWithNullMetadata);

    // Setup mock stream
    when(mockStream.partition(anyInt())).thenReturn(Stream.of(batch.stream()));
    when(mockAspectDao.streamAspectBatches(any(), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(mockStream));

    // Setup mock EventProducer
    EventProducer mockEventProducer = mock(EventProducer.class);
    when(mockEventProducer.produceMetadataChangeLog(
            any(OperationContext.class), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(null));

    // Create EntityServiceImpl with mocks
    EntityServiceImpl entityServiceSpy =
        spy(
            new EntityServiceImpl(
                mockAspectDao,
                mockEventProducer,
                mock(PreProcessHooks.class),
                testConfig(false, false),
                metricUtils));

    // Create RestoreIndicesArgs
    RestoreIndicesArgs args =
        new RestoreIndicesArgs()
            .start(0)
            .limit(100)
            .batchSize(50)
            .batchDelayMs(0L)
            .createDefaultAspects(false);

    // Execute the method under test
    List<RestoreIndicesResult> results =
        entityServiceSpy.restoreIndices(opContext, args, message -> {});

    // Verify results
    assertNotNull(results);
    assertEquals(1, results.size());
    assertEquals(1, results.get(0).rowsMigrated);
  }

  @Test
  public void testRestoreIndicesPopulatesLastCreatedOnWhenTrailingRowSkipped() {
    AspectDao mockAspectDao = mock(AspectDao.class);
    PartitionedStream<EbeanAspectV2> mockStream = mock(PartitionedStream.class);

    Timestamp t1 = Timestamp.from(Instant.parse("2026-12-17T00:00:01Z"));
    Timestamp t2 = Timestamp.from(Instant.parse("2026-12-17T00:00:02.500Z"));

    List<EbeanAspectV2> batch = new ArrayList<>();
    batch.add(
        new EbeanAspectV2(
            "urn:li:dataset:(urn:li:dataPlatform:hdfs,test,PROD)",
            DATASET_KEY_ASPECT_NAME,
            0L,
            "{\"platform\":\"urn:li:dataPlatform:hdfs\",\"name\":\"test\",\"origin\":\"PROD\"}",
            t1,
            "urn:li:corpuser:tester",
            null,
            null));
    // Trailing row with an entity type absent from the registry, which
    // EntityUtils.toSystemAspectFromEbeanAspects filters out.
    batch.add(
        new EbeanAspectV2(
            "urn:li:unknownFutureEntity:1",
            "unknownFutureAspect",
            0L,
            "{}",
            t2,
            "urn:li:corpuser:tester",
            null,
            null));

    when(mockStream.partition(anyInt())).thenReturn(Stream.of(batch.stream()));
    when(mockAspectDao.streamAspectBatches(any(), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(mockStream));

    EventProducer mockEventProducer = mock(EventProducer.class);
    when(mockEventProducer.produceMetadataChangeLog(
            any(OperationContext.class), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(null));

    EntityServiceImpl entityServiceSpy =
        spy(
            new EntityServiceImpl(
                mockAspectDao,
                mockEventProducer,
                mock(PreProcessHooks.class),
                testConfig(false, false),
                metricUtils));

    RestoreIndicesArgs args =
        new RestoreIndicesArgs()
            .start(0)
            .limit(100)
            .batchSize(50)
            .batchDelayMs(0L)
            .orderByCreatedOn(true);

    List<RestoreIndicesResult> results =
        entityServiceSpy.restoreIndices(opContext, args, message -> {});

    assertEquals(results.size(), 1);
    RestoreIndicesResult res = results.get(0);
    assertEquals(res.rowsMigrated, 1);
    assertEquals(res.ignored, 1);
    assertEquals(res.lastCreatedOn, t2);
    assertEquals(res.lastUrn, "urn:li:unknownFutureEntity:1");
    assertEquals(res.lastAspect, "unknownFutureAspect");
  }

  private List<RestoreIndicesResult> restoreIndicesFromBatches(
      RestoreIndicesArgs args, Stream<EbeanAspectV2> batch) {
    AspectDao mockAspectDao = mock(AspectDao.class);
    PartitionedStream<EbeanAspectV2> mockStream = mock(PartitionedStream.class);
    when(mockStream.partition(anyInt())).thenReturn(Stream.of(batch));
    when(mockAspectDao.streamAspectBatches(any(), any(), any()))
        .thenAnswer(
            inv ->
                ((java.util.function.Function<PartitionedStream<EbeanAspectV2>, Object>)
                        inv.getArgument(2))
                    .apply(mockStream));

    EventProducer mockEventProducer = mock(EventProducer.class);
    when(mockEventProducer.produceMetadataChangeLog(
            any(OperationContext.class), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(null));

    EntityServiceImpl service =
        new EntityServiceImpl(
            mockAspectDao,
            mockEventProducer,
            mock(PreProcessHooks.class),
            testConfig(false, false),
            metricUtils);
    return service.restoreIndices(opContext, args, message -> {});
  }

  @Test
  public void testRestoreIndicesFullySkippedBatchStillAdvancesUrnCursor() {
    Timestamp t1 = Timestamp.from(Instant.parse("2026-12-17T00:00:01Z"));
    Timestamp t2 = Timestamp.from(Instant.parse("2026-12-17T00:00:02Z"));
    Stream<EbeanAspectV2> batch =
        Stream.of(
            new EbeanAspectV2(
                "urn:li:unknownFutureEntity:1",
                "unknownFutureAspect",
                0L,
                "{}",
                t1,
                "urn:li:corpuser:tester",
                null,
                null),
            new EbeanAspectV2(
                "urn:li:unknownFutureEntity:2",
                "unknownFutureAspect",
                0L,
                "{}",
                t2,
                "urn:li:corpuser:tester",
                null,
                null));

    RestoreIndicesArgs args =
        new RestoreIndicesArgs().limit(100).batchSize(50).batchDelayMs(0L).urnBasedPagination(true);

    List<RestoreIndicesResult> results = restoreIndicesFromBatches(args, batch);

    assertEquals(results.size(), 1);
    RestoreIndicesResult res = results.get(0);
    assertFalse(res.failed);
    assertEquals(res.rowsMigrated, 0);
    assertEquals(res.ignored, 2, "skipped rows must count as processed so paging continues");
    assertEquals(res.lastUrn, "urn:li:unknownFutureEntity:2");
    assertEquals(res.lastAspect, "unknownFutureAspect");
  }

  @Test
  public void testRestoreIndicesBatchFailureIsMarkedFailedNotDropped() {
    Stream<EbeanAspectV2> failingBatch =
        Stream.generate(
            () -> {
              throw new RuntimeException("simulated batch failure");
            });

    RestoreIndicesArgs args =
        new RestoreIndicesArgs().limit(100).batchSize(50).batchDelayMs(0L).orderByCreatedOn(true);

    List<RestoreIndicesResult> results = restoreIndicesFromBatches(args, failingBatch);

    assertEquals(results.size(), 1, "a failed batch must stay visible instead of being dropped");
    assertTrue(results.get(0).failed);
  }

  @Test
  public void testMapAspectToUsageEvent() {
    // Test cases for create/update operations

    // Test ACCESS_TOKEN_KEY_ASPECT_NAME
    AttributeKey<String> eventTypeAttrKey = AttributeKey.stringKey(EVENT_TYPE_ATTR);
    AttributesBuilder attributesBuilder = Attributes.builder();
    MetadataChangeLog mcl = new MetadataChangeLog();
    mcl.setAspectName(ACCESS_TOKEN_KEY_ASPECT_NAME);
    mcl.setChangeType(ChangeType.UPSERT);

    entityService.mapAspectToUsageEvent(attributesBuilder, mcl);
    assertEquals(
        attributesBuilder.build().get(eventTypeAttrKey),
        DataHubUsageEventType.CREATE_ACCESS_TOKEN_EVENT.getType());

    // Test INGESTION_SOURCE_KEY_ASPECT_NAME
    attributesBuilder = Attributes.builder();
    mcl.setAspectName(INGESTION_SOURCE_KEY_ASPECT_NAME);
    mcl.setChangeType(ChangeType.CREATE);

    entityService.mapAspectToUsageEvent(attributesBuilder, mcl);
    assertEquals(
        attributesBuilder.build().get(eventTypeAttrKey),
        DataHubUsageEventType.CREATE_INGESTION_SOURCE_EVENT.getType());

    // Test INGESTION_INFO_ASPECT_NAME
    attributesBuilder = Attributes.builder();
    mcl.setAspectName(INGESTION_INFO_ASPECT_NAME);
    mcl.setChangeType(ChangeType.UPDATE);

    entityService.mapAspectToUsageEvent(attributesBuilder, mcl);
    assertEquals(
        attributesBuilder.build().get(eventTypeAttrKey),
        DataHubUsageEventType.UPDATE_INGESTION_SOURCE_EVENT.getType());

    // Test DATAHUB_POLICY_KEY_ASPECT_NAME
    attributesBuilder = Attributes.builder();
    mcl.setAspectName(DATAHUB_POLICY_KEY_ASPECT_NAME);
    mcl.setChangeType(ChangeType.CREATE_ENTITY);

    entityService.mapAspectToUsageEvent(attributesBuilder, mcl);
    assertEquals(
        attributesBuilder.build().get(eventTypeAttrKey),
        DataHubUsageEventType.CREATE_POLICY_EVENT.getType());

    // Test DATAHUB_POLICY_INFO_ASPECT_NAME
    attributesBuilder = Attributes.builder();
    mcl.setAspectName(DATAHUB_POLICY_INFO_ASPECT_NAME);
    mcl.setChangeType(ChangeType.PATCH);

    entityService.mapAspectToUsageEvent(attributesBuilder, mcl);
    assertEquals(
        attributesBuilder.build().get(eventTypeAttrKey),
        DataHubUsageEventType.UPDATE_POLICY_EVENT.getType());

    // Test CORP_USER_KEY_ASPECT_NAME
    attributesBuilder = Attributes.builder();
    mcl.setAspectName(CORP_USER_KEY_ASPECT_NAME);
    mcl.setChangeType(ChangeType.UPSERT);

    entityService.mapAspectToUsageEvent(attributesBuilder, mcl);
    assertEquals(
        attributesBuilder.build().get(eventTypeAttrKey),
        DataHubUsageEventType.CREATE_USER_EVENT.getType());

    // Test CORP_USER_INFO_ASPECT_NAME (should map to UPDATE_USER_EVENT)
    attributesBuilder = Attributes.builder();
    mcl.setAspectName(CORP_USER_INFO_ASPECT_NAME);
    mcl.setChangeType(ChangeType.UPSERT);

    entityService.mapAspectToUsageEvent(attributesBuilder, mcl);
    assertEquals(
        attributesBuilder.build().get(eventTypeAttrKey),
        DataHubUsageEventType.UPDATE_USER_EVENT.getType());

    // Test GROUP_MEMBERSHIP_ASPECT_NAME (should map to UPDATE_USER_EVENT)
    attributesBuilder = Attributes.builder();
    mcl.setAspectName(GROUP_MEMBERSHIP_ASPECT_NAME);
    mcl.setChangeType(ChangeType.UPSERT);

    entityService.mapAspectToUsageEvent(attributesBuilder, mcl);
    assertEquals(
        attributesBuilder.build().get(eventTypeAttrKey),
        DataHubUsageEventType.UPDATE_USER_EVENT.getType());

    // Test default case for create/update
    attributesBuilder = Attributes.builder();
    mcl.setAspectName("unknownAspect");
    mcl.setChangeType(ChangeType.UPSERT);

    entityService.mapAspectToUsageEvent(attributesBuilder, mcl);
    assertEquals(
        attributesBuilder.build().get(eventTypeAttrKey),
        DataHubUsageEventType.UPDATE_ASPECT_EVENT.getType());

    // Test DELETE operations

    // Test ACCESS_TOKEN_KEY_ASPECT_NAME delete
    attributesBuilder = Attributes.builder();
    mcl.setAspectName(ACCESS_TOKEN_KEY_ASPECT_NAME);
    mcl.setChangeType(ChangeType.DELETE);

    entityService.mapAspectToUsageEvent(attributesBuilder, mcl);
    assertEquals(
        attributesBuilder.build().get(eventTypeAttrKey),
        DataHubUsageEventType.REVOKE_ACCESS_TOKEN_EVENT.getType());

    // Test DATAHUB_POLICY_KEY_ASPECT_NAME delete
    attributesBuilder = Attributes.builder();
    mcl.setAspectName(DATAHUB_POLICY_KEY_ASPECT_NAME);
    mcl.setChangeType(ChangeType.DELETE);

    entityService.mapAspectToUsageEvent(attributesBuilder, mcl);
    assertEquals(
        attributesBuilder.build().get(eventTypeAttrKey),
        DataHubUsageEventType.DELETE_POLICY_EVENT.getType());

    // Test default delete case
    attributesBuilder = Attributes.builder();
    mcl.setAspectName("unknownAspect");
    mcl.setChangeType(ChangeType.DELETE);

    entityService.mapAspectToUsageEvent(attributesBuilder, mcl);
    assertEquals(
        attributesBuilder.build().get(eventTypeAttrKey),
        DataHubUsageEventType.DELETE_ENTITY_EVENT.getType());

    // Test other change types (should default to ENTITY_EVENT)
    attributesBuilder = Attributes.builder();
    mcl.setAspectName("someAspect");
    mcl.setChangeType(ChangeType.RESTATE);

    entityService.mapAspectToUsageEvent(attributesBuilder, mcl);
    assertEquals(
        attributesBuilder.build().get(eventTypeAttrKey),
        DataHubUsageEventType.ENTITY_EVENT.getType());
  }

  @Test
  public void testIngestAspectsWithDuplicates() throws Exception {
    // Create duplicate aspects
    // Create a batch with duplicate aspects (same urn and aspect name)
    SystemMetadata metadata = SystemMetadataUtils.createDefaultSystemMetadata();
    List<ChangeItemImpl> items =
        List.of(
            ChangeItemImpl.builder()
                .urn(TEST_URN)
                .aspectName(STATUS_ASPECT_NAME)
                .recordTemplate(new Status().setRemoved(false))
                .systemMetadata(metadata)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(TEST_URN)
                .aspectName(STATUS_ASPECT_NAME)
                .recordTemplate(new Status().setRemoved(true))
                .systemMetadata(metadata)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(TEST_URN)
                .aspectName(STATUS_ASPECT_NAME)
                .recordTemplate(new Status().setRemoved(false))
                .systemMetadata(metadata)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()));

    AspectsBatchImpl aspectsBatch =
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(items)
            .build(opContext);
    assertTrue(aspectsBatch.containsDuplicateAspects(), "Expected duplicates.");

    // Mock metric utils to verify the increment call
    MetricUtils mockMetricUtils = mock(MetricUtils.class);
    OperationContext testContext =
        opContext.toBuilder()
            .systemTelemetryContext(
                SystemTelemetryContext.builder()
                    .tracer(SystemTelemetryContext.TEST.getTracer())
                    .metricUtils(mockMetricUtils)
                    .build())
            .build(opContext.getSystemActorContext().getAuthentication(), false);

    // Mock the transaction to return an empty result
    when(mockAspectDao.runInTransactionWithRetry(any(), any(), anyInt()))
        .thenReturn(
            Optional.of(
                IngestAspectsResult.builder()
                    .updateAspectResults(List.of(UpdateAspectResult.builder().build()))
                    .build()));

    // Execute
    entityService.ingestAspects(testContext, aspectsBatch, true, true);

    // Verify the metric was incremented
    verify(mockMetricUtils, times(1))
        .increment(eq(EntityServiceImpl.class), eq("batch_with_duplicate"), eq(1.0d));
  }

  @Test
  public void testProcessPendingDeletions() throws Exception {
    // Test the private processPendingDeletions method via reflection
    // This verifies DELETE remediation flow: pending deletions are executed through EntityService

    AspectDao mockAspectDao = mock(AspectDao.class);
    EventProducer mockEventProducer = mock(EventProducer.class);

    // Create spy to verify deleteAspect calls
    EntityServiceImpl entityService =
        spy(
            new EntityServiceImpl(
                mockAspectDao,
                mockEventProducer,
                mock(PreProcessHooks.class),
                testConfig(),
                metricUtils));

    // Create test data
    Urn testUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:test,testDataset,PROD)");
    com.linkedin.metadata.entity.validation.AspectDeletionRequest deletion1 =
        com.linkedin.metadata.entity.validation.AspectDeletionRequest.builder()
            .urn(testUrn)
            .aspectName("datasetProperties")
            .validationPoint("POST_DB_PATCH")
            .aspectSize(2000000L)
            .threshold(1500000L)
            .build();

    com.linkedin.metadata.entity.validation.AspectDeletionRequest deletion2 =
        com.linkedin.metadata.entity.validation.AspectDeletionRequest.builder()
            .urn(testUrn)
            .aspectName("status")
            .validationPoint("PRE_DB_PATCH")
            .aspectSize(3000000L)
            .threshold(1500000L)
            .build();

    java.util.List<com.linkedin.metadata.entity.validation.AspectDeletionRequest> deletions =
        java.util.Arrays.asList(deletion1, deletion2);

    // Mock deleteAspect to do nothing (just track the call)
    doReturn(null)
        .when(entityService)
        .deleteAspect(
            any(OperationContext.class),
            eq(testUrn.toString()),
            any(String.class),
            any(java.util.Map.class),
            eq(false));

    // Use reflection to access private processPendingDeletions method
    java.lang.reflect.Method method =
        EntityServiceImpl.class.getDeclaredMethod(
            "processPendingDeletions", OperationContext.class, java.util.List.class);
    method.setAccessible(true);

    // Invoke the method - use real opContext from test setup
    method.invoke(entityService, opContext, deletions);

    // Verify deleteAspect was called for both deletions
    verify(entityService, times(1))
        .deleteAspect(
            any(OperationContext.class),
            eq(testUrn.toString()),
            eq("datasetProperties"),
            any(java.util.Map.class),
            eq(false));

    verify(entityService, times(1))
        .deleteAspect(
            any(OperationContext.class),
            eq(testUrn.toString()),
            eq("status"),
            any(java.util.Map.class),
            eq(false));
  }

  @Test
  public void testHardDeleteStructuredPropertyKeyCapturesDefinitionBeforeDeleteUrn()
      throws URISyntaxException {
    AspectDao mockAspectDao = mock(AspectDao.class);
    EntityServiceImpl service =
        spy(
            new EntityServiceImpl(
                mockAspectDao,
                mock(EventProducer.class),
                mock(PreProcessHooks.class),
                testConfig(),
                metricUtils));
    doReturn(Stream.empty())
        .when(service)
        .ingestProposalAsync(any(OperationContext.class), any(AspectsBatch.class));

    Urn propertyUrn = Urn.createFromString("urn:li:structuredProperty:io.acryl.test.prop");
    StructuredPropertyKey key = new StructuredPropertyKey().setId("io.acryl.test.prop");
    StructuredPropertyDefinition definition =
        new StructuredPropertyDefinition()
            .setQualifiedName("io.acryl.test.prop")
            .setValueType(UrnUtils.getUrn("urn:li:type:datahub.string"))
            .setEntityTypes(
                new UrnArray(List.of(UrnUtils.getUrn("urn:li:entityType:datahub.dataset"))));
    SystemMetadata systemMetadata = SystemMetadataUtils.createDefaultSystemMetadata();

    EbeanAspectV2 keyRow =
        new EbeanAspectV2(
            propertyUrn.toString(),
            STRUCTURED_PROPERTY_KEY_ASPECT_NAME,
            0L,
            RecordUtils.toJsonString(key),
            new Timestamp(System.currentTimeMillis()),
            TEST_AUDIT_STAMP.getActor().toString(),
            null,
            RecordUtils.toJsonString(systemMetadata));
    SystemAspect latestKey = EbeanSystemAspect.builder().forUpdate(keyRow, testEntityRegistry);

    EbeanAspectV2 definitionRow =
        new EbeanAspectV2(
            propertyUrn.toString(),
            STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
            0L,
            RecordUtils.toJsonString(definition),
            new Timestamp(System.currentTimeMillis()),
            TEST_AUDIT_STAMP.getActor().toString(),
            null,
            RecordUtils.toJsonString(systemMetadata));
    SystemAspect latestDefinition =
        EbeanSystemAspect.builder().forUpdate(definitionRow, testEntityRegistry);

    EntityAspect keyAspectAtVersionOne =
        EntityAspect.builder()
            .urn(propertyUrn.toString())
            .aspect(STRUCTURED_PROPERTY_KEY_ASPECT_NAME)
            .metadata(RecordUtils.toJsonString(key))
            .version(1L)
            .createdOn(new Timestamp(System.currentTimeMillis()))
            .createdBy(TEST_AUDIT_STAMP.getActor().toString())
            .systemMetadata(RecordUtils.toJsonString(systemMetadata))
            .build();

    when(mockAspectDao.getLatestAspect(
            any(OperationContext.class),
            eq(propertyUrn.toString()),
            eq(STRUCTURED_PROPERTY_KEY_ASPECT_NAME),
            eq(false)))
        .thenReturn(latestKey);
    when(mockAspectDao.getLatestAspect(
            any(OperationContext.class),
            eq(propertyUrn.toString()),
            eq(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME),
            eq(false)))
        .thenReturn(latestDefinition);
    // Hard deletion of a structured property requires a prior soft delete (status.removed=true);
    // see the structured property delete guard tests below.
    EbeanAspectV2 statusRow =
        new EbeanAspectV2(
            propertyUrn.toString(),
            STATUS_ASPECT_NAME,
            0L,
            RecordUtils.toJsonString(new Status().setRemoved(true)),
            new Timestamp(System.currentTimeMillis()),
            TEST_AUDIT_STAMP.getActor().toString(),
            null,
            RecordUtils.toJsonString(systemMetadata));
    when(mockAspectDao.getLatestAspect(
            any(OperationContext.class),
            eq(propertyUrn.toString()),
            eq(STATUS_ASPECT_NAME),
            eq(false)))
        .thenReturn(EbeanSystemAspect.builder().forUpdate(statusRow, testEntityRegistry));
    when(mockAspectDao.getVersionRange(
            any(OperationContext.class),
            eq(propertyUrn.toString()),
            eq(STRUCTURED_PROPERTY_KEY_ASPECT_NAME)))
        .thenReturn(Pair.of(0L, 1L));
    when(mockAspectDao.getAspect(
            any(OperationContext.class),
            eq(propertyUrn.toString()),
            eq(STRUCTURED_PROPERTY_KEY_ASPECT_NAME),
            eq(1L)))
        .thenReturn(keyAspectAtVersionOne);
    when(mockAspectDao.deleteUrn(any(OperationContext.class), any(), eq(propertyUrn.toString())))
        .thenReturn(2);

    doAnswer(
            invocation -> {
              // runInTransactionWithRetry(OperationContext, Function, int) — Function at index 1.
              Function<TransactionContext, TransactionResult<RollbackResult>> function =
                  invocation.getArgument(1);
              return function.apply(TransactionContext.empty(3)).getResults();
            })
        .when(mockAspectDao)
        .runInTransactionWithRetry(any(), any(), anyInt());

    RollbackResult result =
        service.deleteAspectWithoutMCL(
            opContext,
            propertyUrn.toString(),
            STRUCTURED_PROPERTY_KEY_ASPECT_NAME,
            Collections.emptyMap(),
            true);

    assertNotNull(result);
    assertEquals(result.getAspectName(), STRUCTURED_PROPERTY_KEY_ASPECT_NAME);

    var inOrder = inOrder(mockAspectDao);
    inOrder
        .verify(mockAspectDao)
        .getLatestAspect(
            any(OperationContext.class),
            eq(propertyUrn.toString()),
            eq(STRUCTURED_PROPERTY_KEY_ASPECT_NAME),
            eq(false));
    inOrder
        .verify(mockAspectDao)
        .getLatestAspect(
            any(OperationContext.class),
            eq(propertyUrn.toString()),
            eq(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME),
            eq(false));
    inOrder
        .verify(mockAspectDao)
        .deleteUrn(any(OperationContext.class), any(), eq(propertyUrn.toString()));
  }

  // ── Structured property delete guard (soft-delete-first precondition) ─────────────────────────

  private static final Urn GUARDED_PROPERTY_URN =
      UrnUtils.getUrn("urn:li:structuredProperty:io.acryl.guarded.prop");

  private EntityServiceImpl newSpyServiceForDeleteGuard(AspectDao dao) {
    EventProducer producer = mock(EventProducer.class);
    when(producer.produceMetadataChangeLog(any(OperationContext.class), any(), any(), any()))
        .thenReturn(CompletableFuture.completedFuture(null));
    EntityServiceImpl service =
        spy(
            new EntityServiceImpl(
                dao, producer, mock(PreProcessHooks.class), testConfig(), metricUtils));
    doReturn(Stream.empty())
        .when(service)
        .ingestProposalAsync(any(OperationContext.class), any(AspectsBatch.class));
    return service;
  }

  private SystemAspect guardTestAspectRow(
      Urn urn, String aspectName, String metadataJson, SystemMetadata systemMetadata) {
    EbeanAspectV2 row =
        new EbeanAspectV2(
            urn.toString(),
            aspectName,
            0L,
            metadataJson,
            new Timestamp(System.currentTimeMillis()),
            TEST_AUDIT_STAMP.getActor().toString(),
            null,
            RecordUtils.toJsonString(systemMetadata));
    return EbeanSystemAspect.builder().forUpdate(row, testEntityRegistry);
  }

  /**
   * Stubs {@code dao} with a structured property whose key and propertyDefinition aspects exist at
   * version 0 (empty version range, so the delete transaction takes the simple path). {@code
   * statusRemoved} null means no status aspect exists (active property).
   */
  private void stubStructuredPropertyRows(
      AspectDao dao, Urn propertyUrn, Boolean statusRemoved, String runId) {
    StructuredPropertyKey key = new StructuredPropertyKey().setId(propertyUrn.getId());
    StructuredPropertyDefinition definition =
        new StructuredPropertyDefinition()
            .setQualifiedName(propertyUrn.getId())
            .setValueType(UrnUtils.getUrn("urn:li:type:datahub.string"))
            .setEntityTypes(
                new UrnArray(List.of(UrnUtils.getUrn("urn:li:entityType:datahub.dataset"))));
    SystemMetadata systemMetadata = SystemMetadataUtils.createDefaultSystemMetadata();
    systemMetadata.setRunId(runId);

    when(dao.getLatestAspect(
            any(OperationContext.class),
            eq(propertyUrn.toString()),
            eq(STRUCTURED_PROPERTY_KEY_ASPECT_NAME),
            eq(false)))
        .thenReturn(
            guardTestAspectRow(
                propertyUrn,
                STRUCTURED_PROPERTY_KEY_ASPECT_NAME,
                RecordUtils.toJsonString(key),
                systemMetadata));
    when(dao.getLatestAspect(
            any(OperationContext.class),
            eq(propertyUrn.toString()),
            eq(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME),
            eq(false)))
        .thenReturn(
            guardTestAspectRow(
                propertyUrn,
                STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                RecordUtils.toJsonString(definition),
                systemMetadata));
    if (statusRemoved != null) {
      when(dao.getLatestAspect(
              any(OperationContext.class),
              eq(propertyUrn.toString()),
              eq(STATUS_ASPECT_NAME),
              eq(false)))
          .thenReturn(
              guardTestAspectRow(
                  propertyUrn,
                  STATUS_ASPECT_NAME,
                  RecordUtils.toJsonString(new Status().setRemoved(statusRemoved)),
                  systemMetadata));
    }
    when(dao.getVersionRange(
            any(OperationContext.class), eq(propertyUrn.toString()), any(String.class)))
        .thenReturn(Pair.of(0L, 0L));
    when(dao.deleteUrn(any(OperationContext.class), any(), eq(propertyUrn.toString())))
        .thenReturn(2);
    stubGuardTestTransaction(dao);
  }

  private void stubGuardTestTransaction(AspectDao dao) {
    doAnswer(
            invocation -> {
              Function<TransactionContext, TransactionResult<RollbackResult>> function =
                  invocation.getArgument(1);
              return function.apply(TransactionContext.empty(3)).getResults();
            })
        .when(dao)
        .runInTransactionWithRetry(any(), any(), anyInt());
  }

  private OperationContext newUserContext() {
    return TestOperationContexts.userContextNoSearchAuthorization(testEntityRegistry);
  }

  @Test
  public void testHardDeleteActiveStructuredPropertyRejected() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    stubStructuredPropertyRows(dao, GUARDED_PROPERTY_URN, null, "no-run-id-provided");

    try {
      service.deleteAspectWithoutMCL(
          newUserContext(),
          GUARDED_PROPERTY_URN.toString(),
          STRUCTURED_PROPERTY_KEY_ASPECT_NAME,
          Collections.emptyMap(),
          true);
      fail("Expected hard delete of an active structured property to be rejected");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains("Soft-delete"));
      assertTrue(e.getMessage().contains("reindexed"));
    }

    // Rejected before any DAO mutation
    verify(dao, never()).runInTransactionWithRetry(any(), any(), anyInt());
    verify(dao, never()).deleteUrn(any(OperationContext.class), any(), any(String.class));
  }

  @Test
  public void testValidateKeyDeleteRejectsActiveStructuredPropertyWithoutWriting() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    stubStructuredPropertyRows(dao, GUARDED_PROPERTY_URN, null, "no-run-id-provided");

    assertThrows(
        IllegalArgumentException.class,
        () -> service.validateKeyDelete(newUserContext(), GUARDED_PROPERTY_URN));

    verify(dao, never()).runInTransactionWithRetry(any(), any(), anyInt());
    verify(dao, never()).deleteUrn(any(OperationContext.class), any(), any(String.class));
  }

  @Test
  public void testValidateKeyDeleteAcceptsSoftDeletedStructuredProperty() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    stubStructuredPropertyRows(dao, GUARDED_PROPERTY_URN, true, "no-run-id-provided");

    service.validateKeyDelete(newUserContext(), GUARDED_PROPERTY_URN);

    verify(dao, never()).runInTransactionWithRetry(any(), any(), anyInt());
    verify(dao, never()).deleteUrn(any(OperationContext.class), any(), any(String.class));
  }

  @Test
  public void testHardDeleteStructuredPropertyWithRemovedFalseRejected() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    stubStructuredPropertyRows(dao, GUARDED_PROPERTY_URN, false, "no-run-id-provided");

    try {
      service.deleteAspectWithoutMCL(
          newUserContext(),
          GUARDED_PROPERTY_URN.toString(),
          STRUCTURED_PROPERTY_KEY_ASPECT_NAME,
          Collections.emptyMap(),
          true);
      fail("Expected hard delete of a structured property with removed=false to be rejected");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains("Soft-delete"));
    }

    verify(dao, never()).deleteUrn(any(OperationContext.class), any(), any(String.class));
  }

  @Test
  public void testHardDeleteSoftDeletedStructuredPropertySucceeds() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    stubStructuredPropertyRows(dao, GUARDED_PROPERTY_URN, true, "no-run-id-provided");

    RollbackResult result =
        service.deleteAspectWithoutMCL(
            newUserContext(),
            GUARDED_PROPERTY_URN.toString(),
            STRUCTURED_PROPERTY_KEY_ASPECT_NAME,
            Collections.emptyMap(),
            true);

    assertNotNull(result);
    // The companion propertyDefinition delete side effect still fires: the definition is captured
    // before the entity rows are wiped.
    var inOrder = inOrder(dao);
    inOrder
        .verify(dao)
        .getLatestAspect(
            any(OperationContext.class),
            eq(GUARDED_PROPERTY_URN.toString()),
            eq(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME),
            eq(false));
    inOrder
        .verify(dao)
        .deleteUrn(any(OperationContext.class), any(), eq(GUARDED_PROPERTY_URN.toString()));
  }

  @Test
  public void testDirectDeleteActivePropertyDefinitionRejected() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    stubStructuredPropertyRows(dao, GUARDED_PROPERTY_URN, null, "no-run-id-provided");

    try {
      service.deleteAspectWithoutMCL(
          newUserContext(),
          GUARDED_PROPERTY_URN.toString(),
          STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
          Collections.emptyMap(),
          false);
      fail("Expected direct deletion of an active property definition to be rejected");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains("Soft-delete"));
    }

    verify(dao, never())
        .deleteAspect(any(OperationContext.class), any(Urn.class), any(String.class), anyLong());
  }

  @Test
  public void testDirectDeleteSoftDeletedPropertyDefinitionPermitted() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    stubStructuredPropertyRows(dao, GUARDED_PROPERTY_URN, true, "no-run-id-provided");

    RollbackResult result =
        service.deleteAspectWithoutMCL(
            newUserContext(),
            GUARDED_PROPERTY_URN.toString(),
            STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
            Collections.emptyMap(),
            false);

    assertNotNull(result);
    verify(dao)
        .deleteAspect(
            any(OperationContext.class),
            eq(GUARDED_PROPERTY_URN),
            eq(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME),
            anyLong());
  }

  @Test
  public void testHardDeleteStructuredPropertyWithoutDefinitionSucceeds() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    stubStructuredPropertyRows(dao, GUARDED_PROPERTY_URN, true, "no-run-id-provided");
    // Degenerate but reachable state: a status-only structured property (e.g. created by
    // POSTing status via the aspect API) has no propertyDefinition aspect, and
    // getLatestAspect returns null for it rather than throwing. The pre-hard-delete
    // definition capture must tolerate that instead of NPE-ing inside the transaction.
    when(dao.getLatestAspect(
            any(OperationContext.class),
            eq(GUARDED_PROPERTY_URN.toString()),
            eq(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME),
            eq(false)))
        .thenReturn(null);

    RollbackResult result =
        service.deleteAspectWithoutMCL(
            newUserContext(),
            GUARDED_PROPERTY_URN.toString(),
            STRUCTURED_PROPERTY_KEY_ASPECT_NAME,
            Collections.emptyMap(),
            true);

    assertNotNull(result);
    verify(dao).deleteUrn(any(OperationContext.class), any(), eq(GUARDED_PROPERTY_URN.toString()));
  }

  @Test
  public void testRemediationDeletionBypassesStructuredPropertyGuard() throws Exception {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    stubStructuredPropertyRows(dao, GUARDED_PROPERTY_URN, null, "no-run-id-provided");

    // Same construction as processPendingDeletions: oversized-aspect remediation must be able
    // to delete a poisoned propertyDefinition even while the property is active.
    OperationContext userContext = newUserContext();
    OperationContext remediationContext =
        userContext.toBuilder()
            .validationContext(
                userContext.getValidationContext().toBuilder().isRemediationDeletion(true).build())
            .build(userContext.getSessionActorContext(), false);

    RollbackResult result =
        service.deleteAspectWithoutMCL(
            remediationContext,
            GUARDED_PROPERTY_URN.toString(),
            STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
            Collections.emptyMap(),
            false);

    assertNotNull(result);
    verify(dao)
        .deleteAspect(
            any(OperationContext.class),
            eq(GUARDED_PROPERTY_URN),
            eq(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME),
            anyLong());
  }

  @Test
  public void testHardDeleteNonexistentStructuredPropertyRemainsNoOp() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    // No rows stubbed: the property does not exist, so cleanup-style deletes stay no-ops
    stubGuardTestTransaction(dao);

    RollbackResult result =
        service.deleteAspectWithoutMCL(
            newUserContext(),
            GUARDED_PROPERTY_URN.toString(),
            STRUCTURED_PROPERTY_KEY_ASPECT_NAME,
            Collections.emptyMap(),
            true);

    assertNull(result);
    verify(dao, never()).deleteUrn(any(OperationContext.class), any(), any(String.class));
  }

  @Test
  public void testNonStructuredPropertyHardDeleteUnaffectedByGuard() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    Urn userUrn = UrnUtils.getUrn("urn:li:corpuser:guardBystander");
    OperationContext userContext = newUserContext();
    String keyAspectName = userContext.getKeyAspectName(userUrn);
    SystemMetadata systemMetadata = SystemMetadataUtils.createDefaultSystemMetadata();

    when(dao.getLatestAspect(
            any(OperationContext.class), eq(userUrn.toString()), eq(keyAspectName), eq(false)))
        .thenReturn(
            guardTestAspectRow(
                userUrn,
                keyAspectName,
                RecordUtils.toJsonString(new CorpUserKey().setUsername("guardBystander")),
                systemMetadata));
    when(dao.getVersionRange(
            any(OperationContext.class), eq(userUrn.toString()), eq(keyAspectName)))
        .thenReturn(Pair.of(0L, 0L));
    when(dao.deleteUrn(any(OperationContext.class), any(), eq(userUrn.toString()))).thenReturn(1);
    stubGuardTestTransaction(dao);

    RollbackResult result =
        service.deleteAspectWithoutMCL(
            userContext, userUrn.toString(), keyAspectName, Collections.emptyMap(), true);

    assertNotNull(result);
    verify(dao).deleteUrn(any(OperationContext.class), any(), eq(userUrn.toString()));
    // The guard never consults status for non-structured-property entities
    verify(dao, never())
        .getLatestAspect(
            any(OperationContext.class), eq(userUrn.toString()), eq(STATUS_ASPECT_NAME), eq(false));
  }

  @Test
  public void testHardDeleteActiveStructuredPropertySystemAuthBypasses() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    stubStructuredPropertyRows(dao, GUARDED_PROPERTY_URN, null, "no-run-id-provided");

    // True system session: system authentication allowed AND the session actor is the system
    OperationContext systemAuthContext =
        TestOperationContexts.Builder.builder()
            .configSupplier(
                () ->
                    OperationContextConfig.builder()
                        .allowSystemAuthentication(true)
                        .viewAuthorizationConfiguration(
                            ViewAuthorizationConfiguration.builder().enabled(false).build())
                        .build())
            .buildSystemContext();
    assertTrue(systemAuthContext.isSystemAuth());

    RollbackResult result =
        service.deleteAspectWithoutMCL(
            systemAuthContext,
            GUARDED_PROPERTY_URN.toString(),
            STRUCTURED_PROPERTY_KEY_ASPECT_NAME,
            Collections.emptyMap(),
            true);

    assertNotNull(result);
    verify(dao).deleteUrn(any(OperationContext.class), any(), eq(GUARDED_PROPERTY_URN.toString()));
  }

  @Test
  public void testNukeRollbackBypassesStructuredPropertyGuard() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    stubStructuredPropertyRows(dao, GUARDED_PROPERTY_URN, null, "rollback-run-1");
    // A hard rollback deletes the entity only when the locked read shows the run owns it.
    SystemMetadata runMetadata = SystemMetadataUtils.createDefaultSystemMetadata();
    runMetadata.setRunId("rollback-run-1");
    when(dao.getLatestAspectsLocked(any(OperationContext.class), any()))
        .thenReturn(
            Map.of(
                GUARDED_PROPERTY_URN.toString(),
                Map.of(
                    STRUCTURED_PROPERTY_KEY_ASPECT_NAME,
                    guardTestAspectRow(
                        GUARDED_PROPERTY_URN,
                        STRUCTURED_PROPERTY_KEY_ASPECT_NAME,
                        RecordUtils.toJsonString(
                            new StructuredPropertyKey().setId(GUARDED_PROPERTY_URN.getId())),
                        runMetadata))));

    AspectRowSummary row =
        new AspectRowSummary()
            .setUrn(GUARDED_PROPERTY_URN.toString())
            .setAspectName(STRUCTURED_PROPERTY_KEY_ASPECT_NAME)
            .setKeyAspect(true)
            .setVersion(0)
            .setTimestamp(0L);

    RollbackRunResult result =
        service.rollbackRun(newUserContext(), List.of(row), "rollback-run-1", true);

    assertEquals(result.getRowsRolledBack().size(), 1);
    verify(dao).deleteUrn(any(OperationContext.class), any(), eq(GUARDED_PROPERTY_URN.toString()));
  }

  @Test
  public void testSafeRollbackOfActivePropertyDefinitionUnchanged() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    stubStructuredPropertyRows(dao, GUARDED_PROPERTY_URN, null, "rollback-run-2");

    AspectRowSummary row =
        new AspectRowSummary()
            .setUrn(GUARDED_PROPERTY_URN.toString())
            .setAspectName(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)
            .setKeyAspect(false)
            .setVersion(0)
            .setTimestamp(0L);

    RollbackRunResult result =
        service.rollbackRun(newUserContext(), List.of(row), "rollback-run-2", false);

    assertEquals(result.getRowsRolledBack().size(), 1);
    verify(dao)
        .deleteAspect(
            any(OperationContext.class),
            eq(GUARDED_PROPERTY_URN),
            eq(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME),
            anyLong());
    verify(dao, never()).deleteUrn(any(OperationContext.class), any(), any(String.class));
  }

  private static final String OWNED_ROLLBACK_RUN_ID = "rollback-ownership-run";

  /**
   * A corpuser whose latest key row was written by {@code OWNED_ROLLBACK_RUN_ID}, so the rollback
   * reaches the entity-wide hard delete. Which rows the locked ownership read returns is left to
   * each test.
   */
  private AspectRowSummary stubKeyRowWrittenByRollbackRun(
      AspectDao dao, Urn urn, String keyAspectName) {
    when(dao.getLatestAspect(
            any(OperationContext.class), eq(urn.toString()), eq(keyAspectName), eq(false)))
        .thenReturn(ownedKeyRow(urn, keyAspectName));
    when(dao.getVersionRange(any(OperationContext.class), eq(urn.toString()), eq(keyAspectName)))
        .thenReturn(Pair.of(0L, 0L));
    when(dao.deleteUrn(any(OperationContext.class), any(), eq(urn.toString()))).thenReturn(1);
    stubGuardTestTransaction(dao);
    return new AspectRowSummary()
        .setUrn(urn.toString())
        .setAspectName(keyAspectName)
        .setKeyAspect(true)
        .setVersion(0)
        .setTimestamp(0L);
  }

  private SystemAspect ownedKeyRow(Urn urn, String keyAspectName) {
    SystemMetadata systemMetadata = SystemMetadataUtils.createDefaultSystemMetadata();
    systemMetadata.setRunId(OWNED_ROLLBACK_RUN_ID);
    return guardTestAspectRow(
        urn,
        keyAspectName,
        RecordUtils.toJsonString(new CorpUserKey().setUsername(urn.getId())),
        systemMetadata);
  }

  @Test
  public void testHardRollbackKeepsEntityWhenTheLockedReadReturnsNothing() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    Urn urn = UrnUtils.getUrn("urn:li:corpuser:rollbackLockedReadEmpty");
    OperationContext userContext = newUserContext();
    AspectRowSummary keyRow =
        stubKeyRowWrittenByRollbackRun(dao, urn, userContext.getKeyAspectName(urn));
    // Nothing comes back from the locked read: ownership cannot be shown, so the entity must stay.
    when(dao.getLatestAspectsLocked(any(OperationContext.class), any()))
        .thenReturn(Map.of(urn.toString(), Map.of()));

    RollbackRunResult result =
        service.rollbackRun(userContext, List.of(keyRow), OWNED_ROLLBACK_RUN_ID, true);

    assertTrue(result.getRowsRolledBack().isEmpty());
    assertTrue(result.getRollbackResults().isEmpty());
    verify(dao, never()).deleteUrn(any(OperationContext.class), any(), any(String.class));
  }

  @Test
  public void testHardRollbackDeletesEntityWhenTheLockedReadShowsOnlyTheRunsRows() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    Urn urn = UrnUtils.getUrn("urn:li:corpuser:rollbackLockedReadOwned");
    OperationContext userContext = newUserContext();
    String keyAspectName = userContext.getKeyAspectName(urn);
    AspectRowSummary keyRow = stubKeyRowWrittenByRollbackRun(dao, urn, keyAspectName);
    // Control for the test above: the same entity, but the locked read shows the run's key row.
    when(dao.getLatestAspectsLocked(any(OperationContext.class), any()))
        .thenReturn(Map.of(urn.toString(), Map.of(keyAspectName, ownedKeyRow(urn, keyAspectName))));

    RollbackRunResult result =
        service.rollbackRun(userContext, List.of(keyRow), OWNED_ROLLBACK_RUN_ID, true);

    assertEquals(result.getRowsRolledBack().size(), 1);
    verify(dao).deleteUrn(any(OperationContext.class), any(), eq(urn.toString()));
  }

  // Shared setup for the applyRetentionPostCommit tests below — postCommitRetentionEnabled is the
  // only ctor difference between them; the upsert result and metric-bearing context are identical.
  private EntityServiceImpl newPostCommitService(boolean postCommitEnabled) {
    return new EntityServiceImpl(
        mock(AspectDao.class),
        mock(EventProducer.class),
        mock(PreProcessHooks.class),
        testConfig(false, postCommitEnabled),
        metricUtils);
  }

  // Common EntityServiceConfiguration used across most tests: change-log and post-commit retention
  // off, browse v2 on, no retry. The overload surfaces the two flags that diverge from this
  // baseline
  // (alwaysEmitChangeLog / postCommitRetentionEnabled) at the call site.
  private static EntityServiceConfiguration testConfig() {
    return testConfig(false, false);
  }

  private static EntityServiceConfiguration testConfig(
      boolean alwaysEmitChangeLog, boolean postCommitRetentionEnabled) {
    return new EntityServiceConfiguration()
        .setAlwaysEmitChangeLog(alwaysEmitChangeLog)
        .setCdcModeChangeLog(false)
        .setRetry(0)
        .setEnableBrowseV2(true)
        .setPostCommitRetentionEnabled(postCommitRetentionEnabled);
  }

  private UpdateAspectResult postCommitUpsertResult() {
    ChangeItemImpl request =
        ChangeItemImpl.builder()
            .urn(TEST_URN)
            .aspectName(STATUS_ASPECT_NAME)
            .recordTemplate(newAspect)
            .systemMetadata(SystemMetadataUtils.createDefaultSystemMetadata())
            .auditStamp(TEST_AUDIT_STAMP)
            .build(opContext.getAspectRetriever());
    return UpdateAspectResult.builder()
        .urn(TEST_URN)
        .request(request)
        .oldValue(oldAspect)
        .newValue(newAspect)
        .maxVersion(2L)
        .newSystemMetadata(SystemMetadataUtils.createDefaultSystemMetadata())
        .auditStamp(TEST_AUDIT_STAMP)
        .build();
  }

  private OperationContext contextWithMetrics(MetricUtils metricUtils) {
    return opContext.toBuilder()
        .systemTelemetryContext(
            SystemTelemetryContext.builder()
                .tracer(SystemTelemetryContext.TEST.getTracer())
                .metricUtils(metricUtils)
                .build())
        .build(opContext.getSystemActorContext().getAuthentication(), false);
  }

  @Test
  public void testApplyRetentionPostCommitFailureDoesNotPropagate() {
    EntityServiceImpl entityService = newPostCommitService(true);

    RetentionService<ChangeItemImpl> retentionService = mock(RetentionService.class);
    doThrow(new RuntimeException("retention delete failed"))
        .when(retentionService)
        .applyRetentionWithPolicyDefaults(any(), any());
    entityService.setRetentionService(retentionService);

    MetricUtils mockMetricUtils = mock(MetricUtils.class);
    OperationContext testContext = contextWithMetrics(mockMetricUtils);

    entityService.applyRetentionPostCommit(testContext, List.of(postCommitUpsertResult()));

    verify(retentionService, times(1)).applyRetentionWithPolicyDefaults(any(), any());
    verify(mockMetricUtils, times(1))
        .increment(eq(EntityServiceImpl.class), eq("post_commit_retention_failed"), eq(1.0d));
  }

  @Test
  public void testApplyRetentionPostCommitSkippedWhenFlagDisabled() {
    EntityServiceImpl entityService = newPostCommitService(false);

    RetentionService<ChangeItemImpl> retentionService = mock(RetentionService.class);
    entityService.setRetentionService(retentionService);

    entityService.applyRetentionPostCommit(opContext, List.of(postCommitUpsertResult()));

    verify(retentionService, never()).applyRetentionWithPolicyDefaults(any(), any());
  }

  @Test
  public void testApplyRetentionPostCommitDefersToBufferWhenPresent() {
    EntityServiceImpl entityService = newPostCommitService(true);

    RetentionService<ChangeItemImpl> retentionService = mock(RetentionService.class);
    entityService.setRetentionService(retentionService);

    RetentionBuffer retentionBuffer = mock(RetentionBuffer.class);
    when(retentionBuffer.defersApply()).thenReturn(true);
    entityService.setRetentionBuffer(retentionBuffer);

    entityService.applyRetentionPostCommit(opContext, List.of(postCommitUpsertResult()));

    verify(retentionBuffer, times(1))
        .enqueue(eq(opContext), eq(TEST_URN), eq(STATUS_ASPECT_NAME), eq(2L));
    verify(retentionService, never()).applyRetentionWithPolicyDefaults(any(), any());
  }

  @Test
  public void testApplyRetentionPostCommitNullBufferFallsBackToSync() {
    // Mirrors EntityServiceFactory: setRetentionBuffer(getIfAvailable()) when no bean → null.
    EntityServiceImpl entityService = newPostCommitService(true);

    RetentionService<ChangeItemImpl> retentionService = mock(RetentionService.class);
    entityService.setRetentionService(retentionService);
    entityService.setRetentionBuffer(null);

    entityService.applyRetentionPostCommit(opContext, List.of(postCommitUpsertResult()));

    verify(retentionService, times(1)).applyRetentionWithPolicyDefaults(any(), any());
  }

  @Test
  public void testApplyRetentionPostCommitBufferThrowDoesNotPropagate() {
    // Outer safety net: a throw from the deferred-buffer path (now the primary prod path) must be
    // swallowed. The upsert + MCL emit already happened, so an escaping exception here would fail
    // the ingest call and trigger a full retry -> duplicate MCL emission.
    EntityServiceImpl entityService = newPostCommitService(true);

    RetentionService<ChangeItemImpl> retentionService = mock(RetentionService.class);
    entityService.setRetentionService(retentionService);

    RetentionBuffer retentionBuffer = mock(RetentionBuffer.class);
    when(retentionBuffer.defersApply()).thenReturn(true);
    MetricUtils mockMetricUtils = mock(MetricUtils.class);
    OperationContext testContext = contextWithMetrics(mockMetricUtils);
    doThrow(new RuntimeException("enqueue exploded"))
        .when(retentionBuffer)
        .enqueue(testContext, TEST_URN, STATUS_ASPECT_NAME, 2L);
    entityService.setRetentionBuffer(retentionBuffer);

    // Must not throw.
    entityService.applyRetentionPostCommit(testContext, List.of(postCommitUpsertResult()));

    verify(retentionBuffer, times(1)).enqueue(testContext, TEST_URN, STATUS_ASPECT_NAME, 2L);
    verify(mockMetricUtils, times(1))
        .increment(eq(EntityServiceImpl.class), eq("post_commit_retention_failed"), eq(1.0d));
  }

  /** A replica-reading caller still counts on primary, where the delete ceiling is read. */
  @Test
  public void countUrnRowsCountsOnPrimaryEvenWhenTheCallerReadsTheReplica() {
    AspectDao aspectDao = mock(AspectDao.class);
    when(aspectDao.countUrnRows(any(), eq(TEST_URN.toString()))).thenReturn(4);
    EntityServiceImpl service =
        new EntityServiceImpl(
            aspectDao, mockEventProducer, mock(PreProcessHooks.class), testConfig(), metricUtils);

    assertEquals(
        service.countUrnRows(opContext.withReadPreference(ReadPreference.READ), TEST_URN), 4);

    verify(aspectDao)
        .countUrnRows(
            argThat(
                ctx ->
                    ctx.getPrimaryStorageContext().getReadPreference() == ReadPreference.PRIMARY),
            eq(TEST_URN.toString()));
  }

  /**
   * A rollback run as a user records that user on the removed aspect's changelog. It used to be the
   * system whoever ran it.
   */
  @Test
  public void testRollbackChangelogNamesTheCaller() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service = newSpyServiceForDeleteGuard(dao);
    stubStructuredPropertyRows(dao, GUARDED_PROPERTY_URN, null, "rollback-run-2");
    OperationContext userContext = newUserContext();

    AspectRowSummary row =
        new AspectRowSummary()
            .setUrn(GUARDED_PROPERTY_URN.toString())
            .setAspectName(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)
            .setKeyAspect(false)
            .setVersion(0)
            .setTimestamp(0L);

    service.rollbackRun(userContext, List.of(row), "rollback-run-2", false);

    ArgumentCaptor<MetadataChangeLog> changelog = ArgumentCaptor.forClass(MetadataChangeLog.class);
    verify(service, atLeastOnce())
        .alwaysProduceMCLAsync(
            any(OperationContext.class), any(Urn.class), any(), changelog.capture());
    for (MetadataChangeLog written : changelog.getAllValues()) {
      assertEquals(
          written.getCreated().getActor(), userContext.getSessionActorContext().getActorUrn());
    }
  }

  /**
   * A soft delete run as a user writes the removed status with that user's stamp, matching the
   * delete changelog. It used to be the system whoever ran it.
   */
  @Test
  public void testSoftDeleteStatusIsStampedWithTheCaller() {
    AspectDao dao = mock(AspectDao.class);
    EntityServiceImpl service =
        spy(
            new EntityServiceImpl(
                dao,
                mock(EventProducer.class),
                mock(PreProcessHooks.class),
                testConfig(),
                metricUtils));
    OperationContext userContext = newUserContext();
    Urn urn = UrnUtils.getUrn("urn:li:corpuser:softDeleteStamp");
    String keyAspectName = userContext.getKeyAspectName(urn);
    SystemAspect latestKey =
        EbeanSystemAspect.builder()
            .forUpdate(
                new EbeanAspectV2(
                    urn.toString(),
                    keyAspectName,
                    0L,
                    RecordUtils.toJsonString(new CorpUserKey().setUsername("softDeleteStamp")),
                    new Timestamp(System.currentTimeMillis()),
                    TEST_AUDIT_STAMP.getActor().toString(),
                    null,
                    RecordUtils.toJsonString(SystemMetadataUtils.createDefaultSystemMetadata())),
                testEntityRegistry);
    when(dao.getLatestAspect(
            any(OperationContext.class), eq(urn.toString()), eq(keyAspectName), eq(false)))
        .thenReturn(latestKey);
    when(dao.getVersionRange(any(OperationContext.class), eq(urn.toString()), eq(keyAspectName)))
        .thenReturn(Pair.of(0L, 0L));
    doAnswer(
            invocation -> {
              Function<TransactionContext, TransactionResult<RollbackResult>> function =
                  invocation.getArgument(1);
              return function.apply(TransactionContext.empty(3)).getResults();
            })
        .when(dao)
        .runInTransactionWithRetry(any(), any(), anyInt());
    doReturn(null)
        .when(service)
        .ingestProposal(
            any(OperationContext.class),
            any(MetadataChangeProposal.class),
            any(AuditStamp.class),
            anyBoolean());

    service.deleteAspectWithoutMCL(
        userContext, urn.toString(), keyAspectName, Collections.emptyMap(), false);

    ArgumentCaptor<MetadataChangeProposal> proposal =
        ArgumentCaptor.forClass(MetadataChangeProposal.class);
    ArgumentCaptor<AuditStamp> stamp = ArgumentCaptor.forClass(AuditStamp.class);
    verify(service)
        .ingestProposal(
            any(OperationContext.class), proposal.capture(), stamp.capture(), eq(false));
    assertEquals(proposal.getValue().getAspectName(), STATUS_ASPECT_NAME);
    assertEquals(stamp.getValue().getActor(), userContext.getSessionActorContext().getActorUrn());
  }
}
