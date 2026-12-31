package com.linkedin.metadata.entity;

import static com.linkedin.metadata.Constants.*;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.datahub.util.RecordUtils;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.linkedin.assertion.AssertionInfo;
import com.linkedin.assertion.AssertionNote;
import com.linkedin.assertion.AssertionStdOperator;
import com.linkedin.assertion.AssertionType;
import com.linkedin.assertion.DatasetAssertionInfo;
import com.linkedin.assertion.DatasetAssertionScope;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.Status;
import com.linkedin.common.TagAssociation;
import com.linkedin.common.TagAssociationArray;
import com.linkedin.common.UrnArray;
import com.linkedin.common.VersionedUrn;
import com.linkedin.common.urn.CorpuserUrn;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.TagUrn;
import com.linkedin.common.urn.TupleKey;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.ByteString;
import com.linkedin.data.template.DataTemplateUtil;
import com.linkedin.data.template.JacksonDataTemplateCodec;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.SetMode;
import com.linkedin.data.template.StringMap;
import com.linkedin.dataset.DatasetProfile;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.dataset.EditableDatasetProperties;
import com.linkedin.dataset.UpstreamLineage;
import com.linkedin.entity.Entity;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.identity.CorpUserEditableInfo;
import com.linkedin.identity.CorpUserInfo;
import com.linkedin.metadata.AspectGenerationUtils;
import com.linkedin.metadata.aspect.Aspect;
import com.linkedin.metadata.aspect.CorpUserAspect;
import com.linkedin.metadata.aspect.CorpUserAspectArray;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.VersionedAspect;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.PatchOperationType;
import com.linkedin.metadata.aspect.patch.builder.GlobalTagsPatchBuilder;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.metadata.entity.restoreindices.RestoreIndicesArgs;
import com.linkedin.metadata.entity.validation.ValidationApiUtils;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotMarkers;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.graph.cache.EntityGraphCache;
import com.linkedin.metadata.key.CorpUserKey;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistryException;
import com.linkedin.metadata.query.ListUrnsResult;
import com.linkedin.metadata.run.AspectRowSummary;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.service.async.delete.ReliableHardDelete;
import com.linkedin.metadata.snapshot.CorpUserSnapshot;
import com.linkedin.metadata.snapshot.Snapshot;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.EntityApiUtils;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.SchemaFieldUtils;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.retention.DataHubRetentionConfig;
import com.linkedin.retention.Retention;
import com.linkedin.retention.VersionBasedRetention;
import com.linkedin.schema.OtherSchema;
import com.linkedin.schema.SchemaField;
import com.linkedin.schema.SchemaFieldArray;
import com.linkedin.schema.SchemaFieldDataType;
import com.linkedin.schema.SchemaMetadata;
import com.linkedin.schema.StringType;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.aspect.AspectTestUtils;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import jakarta.annotation.Nonnull;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.Assert;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A class to test {@link EntityServiceImpl}
 *
 * <p>This class is generic to allow same integration tests to be reused to test all supported
 * storage backends. If you're adding another storage backend - you should create a new test class
 * that extends this one providing hard implementations of {@link AspectDao} and {@link
 * RetentionService} and implements {@code @BeforeMethod} etc to set up and tear down state.
 *
 * <p>If you realise that a feature you want to test, sadly, has divergent behaviours between
 * different storage implementations, that you can't rectify - you should make the test method
 * abstract and implement it in all implementations of this class.
 *
 * @param <T_AD> {@link AspectDao} implementation.
 * @param <T_RS> {@link RetentionService} implementation.
 */
public abstract class EntityServiceTest<T_AD extends AspectDao, T_RS extends RetentionService> {

  protected EntityServiceImpl _entityServiceImpl;
  protected boolean cdcModeChangeLog = false;
  protected T_AD _aspectDao;
  protected T_RS _retentionService;

  static final AuditStamp TEST_AUDIT_STAMP = AspectGenerationUtils.createAuditStamp();

  // Enhanced OperationContext with test plugins integrated at the registry level
  protected OperationContext opContext =
      TestOperationContexts.systemContext(
          null,
          null,
          null,
          () ->
              AspectTestUtils.enhanceRegistryWithTestPlugins(
                  TestOperationContexts.defaultEntityRegistry()),
          null,
          null,
          null,
          null,
          null,
          null);

  protected final EntityRegistry _testEntityRegistry = opContext.getEntityRegistry();
  protected OperationContext userContext =
      TestOperationContexts.userContextNoSearchAuthorization(_testEntityRegistry);
  protected EventProducer _mockProducer;
  protected UpdateIndicesService _mockUpdateIndicesService;

  protected final AspectSpec structuredPropertiesDefinitionAspect =
      _testEntityRegistry.getAspectSpecs().get(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME);

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  protected EntityServiceTest() throws EntityRegistryException {}

  // This test had to be split out because Cassandra relational databases have different result
  // ordering restrictions
  @Test
  public abstract void testIngestListLatestAspects() throws Exception;

  // This test had to be split out because Cassandra relational databases have different result
  // ordering restrictions
  @Test
  public abstract void testIngestListUrns() throws Exception;

  // This test had to be split out because Cassandra doesn't support nested transactions
  @Test
  public abstract void testNestedTransactions() throws Exception;

  @Test
  public void testStructuredPropertiesAspectExists() {
    assertNotNull(structuredPropertiesDefinitionAspect);
  }

  @Test
  public void testIngestGetEntity() throws Exception {
    // Test Writing a CorpUser Entity
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:test");
    com.linkedin.entity.Entity writeEntity = createCorpUserEntity(entityUrn, "tester@test.com");

    SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata();

    // 1. Ingest Entity
    _entityServiceImpl.ingestEntity(opContext, writeEntity, TEST_AUDIT_STAMP, metadata1);

    // 2. Retrieve Entity
    com.linkedin.entity.Entity readEntity =
        _entityServiceImpl.getEntity(opContext, entityUrn, Collections.emptySet(), true);

    // 3. Compare Entity Objects
    assertEquals(
        readEntity.getValue().getCorpUserSnapshot().getAspects().size(), 2); // Key + Info aspect.
    assertTrue(
        DataTemplateUtil.areEqual(
            writeEntity.getValue().getCorpUserSnapshot().getAspects().get(0),
            readEntity.getValue().getCorpUserSnapshot().getAspects().get(1)));
    CorpUserKey expectedKey = new CorpUserKey();
    expectedKey.setUsername("test");
    assertTrue(
        DataTemplateUtil.areEqual(
            expectedKey,
            readEntity
                .getValue()
                .getCorpUserSnapshot()
                .getAspects()
                .get(0)
                .getCorpUserKey())); // Key + Info aspect.

    if (!cdcModeChangeLog) {
      ArgumentCaptor<MetadataChangeLog> mclCaptor =
          ArgumentCaptor.forClass(MetadataChangeLog.class);
      verify(_mockProducer, times(2))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.any(),
              mclCaptor.capture());
      MetadataChangeLog mcl = mclCaptor.getValue();
      assertEquals(mcl.getEntityType(), "corpuser");
      assertNull(mcl.getPreviousAspectValue());
      assertNull(mcl.getPreviousSystemMetadata());
      assertEquals(mcl.getChangeType(), ChangeType.UPSERT);
    }

    verifyNoMoreInteractions(_mockProducer);
  }

  @Test
  public void testAddKey() throws Exception {
    // Test Writing a CorpUser Key
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:test");
    com.linkedin.entity.Entity writeEntity = createCorpUserEntity(entityUrn, "tester@test.com");

    SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata();

    // 1. Ingest Entity
    _entityServiceImpl.ingestEntity(opContext, writeEntity, TEST_AUDIT_STAMP, metadata1);

    // 2. Retrieve Entity
    com.linkedin.entity.Entity readEntity =
        _entityServiceImpl.getEntity(opContext, entityUrn, Collections.emptySet(), true);

    // 3. Compare Entity Objects
    assertEquals(
        readEntity.getValue().getCorpUserSnapshot().getAspects().size(), 2); // Key + Info aspect.
    assertTrue(
        DataTemplateUtil.areEqual(
            writeEntity.getValue().getCorpUserSnapshot().getAspects().get(0),
            readEntity.getValue().getCorpUserSnapshot().getAspects().get(1)));
    CorpUserKey expectedKey = new CorpUserKey();
    expectedKey.setUsername("test");
    assertTrue(
        DataTemplateUtil.areEqual(
            expectedKey,
            readEntity
                .getValue()
                .getCorpUserSnapshot()
                .getAspects()
                .get(0)
                .getCorpUserKey())); // Key + Info aspect.

    if (!cdcModeChangeLog) {
      ArgumentCaptor<MetadataChangeLog> mclCaptor =
          ArgumentCaptor.forClass(MetadataChangeLog.class);

      verify(_mockProducer, times(2))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.any(),
              mclCaptor.capture());
      MetadataChangeLog mcl = mclCaptor.getValue();
      assertEquals(mcl.getEntityType(), "corpuser");
      assertNull(mcl.getPreviousAspectValue());
      assertNull(mcl.getPreviousSystemMetadata());
      assertEquals(mcl.getChangeType(), ChangeType.UPSERT);
    }
    verifyNoMoreInteractions(_mockProducer);
  }

  @Test
  public void testIngestGetEntities() throws Exception {
    // Test Writing a CorpUser Entity
    Urn entityUrn1 = UrnUtils.getUrn("urn:li:corpuser:tester1");
    com.linkedin.entity.Entity writeEntity1 = createCorpUserEntity(entityUrn1, "tester@test.com");

    Urn entityUrn2 = UrnUtils.getUrn("urn:li:corpuser:tester2");
    com.linkedin.entity.Entity writeEntity2 = createCorpUserEntity(entityUrn2, "tester2@test.com");

    SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata(1625792689, "run-123");
    SystemMetadata metadata2 = AspectGenerationUtils.createSystemMetadata(1625792690, "run-123");

    // 1. Ingest Entities
    _entityServiceImpl.ingestEntities(
        opContext,
        ImmutableList.of(writeEntity1, writeEntity2),
        TEST_AUDIT_STAMP,
        ImmutableList.of(metadata1, metadata2));

    // 2. Retrieve Entities
    Map<Urn, Entity> readEntities =
        _entityServiceImpl.getEntities(
            opContext, ImmutableSet.of(entityUrn1, entityUrn2), Collections.emptySet(), true);

    // 3. Compare Entity Objects

    // Entity 1
    com.linkedin.entity.Entity readEntity1 = readEntities.get(entityUrn1);
    assertEquals(
        readEntity1.getValue().getCorpUserSnapshot().getAspects().size(), 2); // Key + Info aspect.
    assertTrue(
        DataTemplateUtil.areEqual(
            writeEntity1.getValue().getCorpUserSnapshot().getAspects().get(0),
            readEntity1.getValue().getCorpUserSnapshot().getAspects().get(1)));
    CorpUserKey expectedKey1 = new CorpUserKey();
    expectedKey1.setUsername("tester1");
    assertTrue(
        DataTemplateUtil.areEqual(
            expectedKey1,
            readEntity1
                .getValue()
                .getCorpUserSnapshot()
                .getAspects()
                .get(0)
                .getCorpUserKey())); // Key + Info aspect.

    // Entity 2
    com.linkedin.entity.Entity readEntity2 = readEntities.get(entityUrn2);
    assertEquals(
        readEntity2.getValue().getCorpUserSnapshot().getAspects().size(), 2); // Key + Info aspect.
    Optional<CorpUserAspect> writer2UserInfo =
        writeEntity2.getValue().getCorpUserSnapshot().getAspects().stream()
            .filter(CorpUserAspect::isCorpUserInfo)
            .findAny();
    Optional<CorpUserAspect> reader2UserInfo =
        writeEntity2.getValue().getCorpUserSnapshot().getAspects().stream()
            .filter(CorpUserAspect::isCorpUserInfo)
            .findAny();

    assertTrue(writer2UserInfo.isPresent(), "Writer2 user info exists");
    assertTrue(reader2UserInfo.isPresent(), "Reader2 user info exists");
    assertTrue(
        DataTemplateUtil.areEqual(writer2UserInfo.get(), reader2UserInfo.get()),
        "UserInfo's are the same");
    CorpUserKey expectedKey2 = new CorpUserKey();
    expectedKey2.setUsername("tester2");
    assertTrue(
        DataTemplateUtil.areEqual(
            expectedKey2,
            readEntity2
                .getValue()
                .getCorpUserSnapshot()
                .getAspects()
                .get(0)
                .getCorpUserKey())); // Key + Info aspect.

    if (!cdcModeChangeLog) {

      ArgumentCaptor<MetadataChangeLog> mclCaptor =
          ArgumentCaptor.forClass(MetadataChangeLog.class);
      verify(_mockProducer, times(2))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn1),
              Mockito.any(),
              mclCaptor.capture());
      MetadataChangeLog mcl = mclCaptor.getValue();
      assertEquals(mcl.getEntityType(), "corpuser");
      assertNull(mcl.getPreviousAspectValue());
      assertNull(mcl.getPreviousSystemMetadata());
      assertEquals(mcl.getChangeType(), ChangeType.UPSERT);

      verify(_mockProducer, times(2))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn2),
              Mockito.any(),
              mclCaptor.capture());
      mcl = mclCaptor.getValue();
      assertEquals(mcl.getEntityType(), "corpuser");
      assertNull(mcl.getPreviousAspectValue());
      assertNull(mcl.getPreviousSystemMetadata());
      assertEquals(mcl.getChangeType(), ChangeType.UPSERT);
    }

    verifyNoMoreInteractions(_mockProducer);
  }

  @Test
  public void testIngestGetEntitiesV2() throws Exception {
    // Test Writing a CorpUser Entity
    Urn entityUrn1 = UrnUtils.getUrn("urn:li:corpuser:tester1");
    com.linkedin.entity.Entity writeEntity1 = createCorpUserEntity(entityUrn1, "tester@test.com");

    Urn entityUrn2 = UrnUtils.getUrn("urn:li:corpuser:tester2");
    com.linkedin.entity.Entity writeEntity2 = createCorpUserEntity(entityUrn2, "tester2@test.com");

    SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata(1625792689, "run-123");
    SystemMetadata metadata2 = AspectGenerationUtils.createSystemMetadata(1625792690, "run-123");

    String aspectName = "corpUserInfo";
    String keyName = "corpUserKey";

    // 1. Ingest Entities
    _entityServiceImpl.ingestEntities(
        opContext,
        ImmutableList.of(writeEntity1, writeEntity2),
        TEST_AUDIT_STAMP,
        ImmutableList.of(metadata1, metadata2));

    // 2. Retrieve Entities
    Map<Urn, EntityResponse> readEntities =
        _entityServiceImpl.getEntitiesV2(
            opContext,
            "corpuser",
            ImmutableSet.of(entityUrn1, entityUrn2),
            ImmutableSet.of(aspectName));

    // 3. Compare Entity Objects

    // Entity 1
    EntityResponse readEntityResponse1 = readEntities.get(entityUrn1);
    assertEquals(readEntityResponse1.getAspects().size(), 2); // Key + Info aspect.
    EnvelopedAspect envelopedAspect1 = readEntityResponse1.getAspects().get(aspectName);
    assertEquals(envelopedAspect1.getName(), aspectName);
    assertTrue(
        DataTemplateUtil.areEqual(
            writeEntity1.getValue().getCorpUserSnapshot().getAspects().get(0).getCorpUserInfo(),
            new CorpUserInfo(envelopedAspect1.getValue().data())));
    CorpUserKey expectedKey1 = new CorpUserKey();
    expectedKey1.setUsername("tester1");
    EnvelopedAspect envelopedKey1 = readEntityResponse1.getAspects().get(keyName);
    assertTrue(
        DataTemplateUtil.areEqual(expectedKey1, new CorpUserKey(envelopedKey1.getValue().data())));

    // Entity 2
    EntityResponse readEntityResponse2 = readEntities.get(entityUrn2);
    assertEquals(readEntityResponse2.getAspects().size(), 2); // Key + Info aspect.
    EnvelopedAspect envelopedAspect2 = readEntityResponse2.getAspects().get(aspectName);
    assertEquals(envelopedAspect2.getName(), aspectName);
    assertTrue(
        DataTemplateUtil.areEqual(
            writeEntity2.getValue().getCorpUserSnapshot().getAspects().get(0).getCorpUserInfo(),
            new CorpUserInfo(envelopedAspect2.getValue().data())));
    CorpUserKey expectedKey2 = new CorpUserKey();
    expectedKey2.setUsername("tester2");
    EnvelopedAspect envelopedKey2 = readEntityResponse2.getAspects().get(keyName);
    assertTrue(
        DataTemplateUtil.areEqual(expectedKey2, new CorpUserKey(envelopedKey2.getValue().data())));

    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(2))
          .produceMetadataChangeLog(
              any(OperationContext.class), Mockito.eq(entityUrn1), Mockito.any(), Mockito.any());

      verify(_mockProducer, times(2))
          .produceMetadataChangeLog(
              any(OperationContext.class), Mockito.eq(entityUrn2), Mockito.any(), Mockito.any());
    }
    verifyNoMoreInteractions(_mockProducer);
  }

  @Test
  public void testIngestGetEntitiesVersionedV2() throws Exception {
    // Test Writing a CorpUser Entity
    Urn entityUrn1 = UrnUtils.getUrn("urn:li:corpuser:tester1");
    VersionedUrn versionedUrn1 =
        new VersionedUrn().setUrn(entityUrn1).setVersionStamp("corpUserInfo:0");
    com.linkedin.entity.Entity writeEntity1 = createCorpUserEntity(entityUrn1, "tester@test.com");

    Urn entityUrn2 = UrnUtils.getUrn("urn:li:corpuser:tester2");
    VersionedUrn versionedUrn2 = new VersionedUrn().setUrn(entityUrn2);
    com.linkedin.entity.Entity writeEntity2 = createCorpUserEntity(entityUrn2, "tester2@test.com");

    SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata(1625792689, "run-123");
    SystemMetadata metadata2 = AspectGenerationUtils.createSystemMetadata(1625792690, "run-123");

    String aspectName = "corpUserInfo";
    String keyName = "corpUserKey";

    // 1. Ingest Entities
    _entityServiceImpl.ingestEntities(
        opContext,
        ImmutableList.of(writeEntity1, writeEntity2),
        TEST_AUDIT_STAMP,
        ImmutableList.of(metadata1, metadata2));

    // 2. Retrieve Entities
    Map<Urn, EntityResponse> readEntities =
        _entityServiceImpl.getEntitiesVersionedV2(
            opContext, ImmutableSet.of(versionedUrn1, versionedUrn2), ImmutableSet.of(aspectName));

    // 3. Compare Entity Objects

    // Entity 1
    EntityResponse readEntityResponse1 = readEntities.get(entityUrn1);
    assertEquals(2, readEntityResponse1.getAspects().size()); // Key + Info aspect.
    EnvelopedAspect envelopedAspect1 = readEntityResponse1.getAspects().get(aspectName);
    assertEquals(envelopedAspect1.getName(), aspectName);
    assertTrue(
        DataTemplateUtil.areEqual(
            writeEntity1.getValue().getCorpUserSnapshot().getAspects().get(0).getCorpUserInfo(),
            new CorpUserInfo(envelopedAspect1.getValue().data())));
    CorpUserKey expectedKey1 = new CorpUserKey();
    expectedKey1.setUsername("tester1");
    EnvelopedAspect envelopedKey1 = readEntityResponse1.getAspects().get(keyName);
    assertTrue(
        DataTemplateUtil.areEqual(expectedKey1, new CorpUserKey(envelopedKey1.getValue().data())));

    // Entity 2
    EntityResponse readEntityResponse2 = readEntities.get(entityUrn2);
    assertEquals(2, readEntityResponse2.getAspects().size()); // Key + Info aspect.
    EnvelopedAspect envelopedAspect2 = readEntityResponse2.getAspects().get(aspectName);
    assertEquals(envelopedAspect2.getName(), aspectName);
    assertTrue(
        DataTemplateUtil.areEqual(
            writeEntity2.getValue().getCorpUserSnapshot().getAspects().get(0).getCorpUserInfo(),
            new CorpUserInfo(envelopedAspect2.getValue().data())));
    CorpUserKey expectedKey2 = new CorpUserKey();
    expectedKey2.setUsername("tester2");
    EnvelopedAspect envelopedKey2 = readEntityResponse2.getAspects().get(keyName);
    assertTrue(
        DataTemplateUtil.areEqual(expectedKey2, new CorpUserKey(envelopedKey2.getValue().data())));

    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(2))
          .produceMetadataChangeLog(
              any(OperationContext.class), Mockito.eq(entityUrn1), Mockito.any(), Mockito.any());

      verify(_mockProducer, times(2))
          .produceMetadataChangeLog(
              any(OperationContext.class), Mockito.eq(entityUrn2), Mockito.any(), Mockito.any());
    }
    verifyNoMoreInteractions(_mockProducer);
  }

  @Test
  public void testIngestAspectsGetLatestAspects() throws Exception {

    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:test");

    List<Pair<String, RecordTemplate>> pairToIngest = new ArrayList<>();

    Status writeAspect1 = new Status().setRemoved(false);
    String aspectName1 = AspectGenerationUtils.getAspectName(writeAspect1);
    pairToIngest.add(getAspectRecordPair(writeAspect1, Status.class));

    CorpUserInfo writeAspect2 = AspectGenerationUtils.createCorpUserInfo("email@test.com");
    String aspectName2 = AspectGenerationUtils.getAspectName(writeAspect2);
    pairToIngest.add(getAspectRecordPair(writeAspect2, CorpUserInfo.class));

    SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata();
    _entityServiceImpl.ingestAspects(
        opContext, entityUrn, pairToIngest, TEST_AUDIT_STAMP, metadata1);

    Map<String, RecordTemplate> latestAspects =
        _entityServiceImpl.getLatestAspectsForUrn(
            opContext, entityUrn, new HashSet<>(Arrays.asList(aspectName1, aspectName2)), false);
    assertTrue(DataTemplateUtil.areEqual(writeAspect1, latestAspects.get(aspectName1)));
    assertTrue(DataTemplateUtil.areEqual(writeAspect2, latestAspects.get(aspectName2)));

    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(3))
          .produceMetadataChangeLog(
              any(OperationContext.class), Mockito.eq(entityUrn), Mockito.any(), Mockito.any());
    }
    verifyNoMoreInteractions(_mockProducer);
  }

  @Test
  public void testReingestAspectsGetLatestAspects() throws Exception {

    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:test");

    List<Pair<String, RecordTemplate>> pairToIngest = new ArrayList<>();

    CorpUserInfo writeAspect1 = AspectGenerationUtils.createCorpUserInfo("email@test.com");
    writeAspect1.setCustomProperties(new StringMap());
    String aspectName1 = AspectGenerationUtils.getAspectName(writeAspect1);
    pairToIngest.add(getAspectRecordPair(writeAspect1, CorpUserInfo.class));

    SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata(1, TEST_AUDIT_STAMP);
    _entityServiceImpl.ingestAspects(
        opContext, entityUrn, pairToIngest, TEST_AUDIT_STAMP, metadata1);

    final MetadataChangeLog initialChangeLog = new MetadataChangeLog();
    initialChangeLog.setEntityType(entityUrn.getEntityType());
    initialChangeLog.setEntityUrn(entityUrn);
    initialChangeLog.setChangeType(ChangeType.UPSERT);
    initialChangeLog.setAspectName(aspectName1);
    initialChangeLog.setCreated(TEST_AUDIT_STAMP);

    GenericAspect aspect = GenericRecordUtils.serializeAspect(pairToIngest.get(0).getSecond());

    initialChangeLog.setAspect(aspect);
    initialChangeLog.setSystemMetadata(metadata1);
    initialChangeLog.setEntityKeyAspect(
        GenericRecordUtils.serializeAspect(
            EntityKeyUtils.convertUrnToEntityKey(
                entityUrn,
                _testEntityRegistry.getEntitySpec(entityUrn.getEntityType()).getKeyAspectSpec())));
    initialChangeLog.setHeaders(new StringMap(Map.of(MCL_HEADER_DATABASE_ASPECT_VERSION, "0")));

    Map<String, RecordTemplate> latestAspects =
        _entityServiceImpl.getLatestAspectsForUrn(
            opContext, entityUrn, new HashSet<>(List.of(aspectName1)), false);
    assertTrue(DataTemplateUtil.areEqual(writeAspect1, latestAspects.get(aspectName1)));

    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.any(),
              Mockito.eq(initialChangeLog));
    }

    // Mockito detects the previous invocation and throws an error in verifying the second call
    // unless invocations are cleared
    clearInvocations(_mockProducer);

    _entityServiceImpl.ingestAspects(
        opContext, entityUrn, pairToIngest, TEST_AUDIT_STAMP, metadata1);

    verify(_mockProducer, times(0))
        .produceMetadataChangeLog(
            any(OperationContext.class), Mockito.any(), Mockito.any(), Mockito.any());

    verifyNoMoreInteractions(_mockProducer);
  }

  @Test
  public void testReingestLineageAspect() throws Exception {

    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:looker,testReingestLineageAspect,PROD)");

    List<Pair<String, RecordTemplate>> pairToIngest = new ArrayList<>();

    final UpstreamLineage upstreamLineage = AspectGenerationUtils.createUpstreamLineage();
    String aspectName1 = AspectGenerationUtils.getAspectName(upstreamLineage);
    pairToIngest.add(getAspectRecordPair(upstreamLineage, UpstreamLineage.class));

    _entityServiceImpl.ingestAspects(
        opContext,
        entityUrn,
        pairToIngest,
        TEST_AUDIT_STAMP,
        AspectGenerationUtils.createSystemMetadata());

    final MetadataChangeLog initialChangeLog = new MetadataChangeLog();
    initialChangeLog.setEntityType(entityUrn.getEntityType());
    initialChangeLog.setEntityUrn(entityUrn);
    initialChangeLog.setChangeType(ChangeType.UPSERT);
    initialChangeLog.setAspectName(aspectName1);
    initialChangeLog.setCreated(TEST_AUDIT_STAMP);

    GenericAspect aspect = GenericRecordUtils.serializeAspect(pairToIngest.get(0).getSecond());

    SystemMetadata initialSystemMetadata =
        AspectGenerationUtils.createSystemMetadata(1, TEST_AUDIT_STAMP);
    initialChangeLog.setAspect(aspect);
    initialChangeLog.setSystemMetadata(initialSystemMetadata);
    initialChangeLog.setEntityKeyAspect(
        GenericRecordUtils.serializeAspect(
            EntityKeyUtils.convertUrnToEntityKey(
                entityUrn,
                _testEntityRegistry.getEntitySpec(entityUrn.getEntityType()).getKeyAspectSpec())));
    initialChangeLog.setHeaders(new StringMap(Map.of(MCL_HEADER_DATABASE_ASPECT_VERSION, "0")));

    SystemMetadata futureSystemMetadata =
        AspectGenerationUtils.createSystemMetadata(1, TEST_AUDIT_STAMP);
    futureSystemMetadata.setLastObserved(futureSystemMetadata.getLastObserved() + 1);
    futureSystemMetadata.setAspectCreated(simulatePullFromDB(TEST_AUDIT_STAMP, AuditStamp.class));
    futureSystemMetadata.setRunId("run-123");
    futureSystemMetadata.setLastRunId("run-123");

    final MetadataChangeLog restateChangeLog = new MetadataChangeLog();
    restateChangeLog.setEntityType(entityUrn.getEntityType());
    restateChangeLog.setEntityUrn(entityUrn);
    restateChangeLog.setChangeType(ChangeType.RESTATE);
    restateChangeLog.setAspectName(aspectName1);
    restateChangeLog.setCreated(TEST_AUDIT_STAMP);
    restateChangeLog.setAspect(aspect);
    restateChangeLog.setSystemMetadata(futureSystemMetadata);
    restateChangeLog.setPreviousAspectValue(aspect);
    restateChangeLog.setPreviousSystemMetadata(
        simulatePullFromDB(initialSystemMetadata, SystemMetadata.class)
            .setLastRunId(null, SetMode.REMOVE_IF_NULL));
    restateChangeLog.setEntityKeyAspect(
        GenericRecordUtils.serializeAspect(
            EntityKeyUtils.convertUrnToEntityKey(
                entityUrn,
                _testEntityRegistry.getEntitySpec(entityUrn.getEntityType()).getKeyAspectSpec())));
    restateChangeLog.setHeaders(new StringMap(Map.of(MCL_HEADER_DATABASE_ASPECT_VERSION, "0")));

    Map<String, RecordTemplate> latestAspects =
        _entityServiceImpl.getLatestAspectsForUrn(
            opContext, entityUrn, new HashSet<>(List.of(aspectName1)), false);
    assertTrue(DataTemplateUtil.areEqual(upstreamLineage, latestAspects.get(aspectName1)));

    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.any(),
              Mockito.eq(initialChangeLog));
      verify(_mockProducer, times(4))
          .produceMetadataChangeLog(
              any(OperationContext.class), Mockito.eq(entityUrn), Mockito.any(), Mockito.any());
    }
    // verifyNoMoreInteractions(_mockProducer); // /TODO: This should be required, but somehow fails
    // with this.

    // Mockito detects the previous invocation and throws an error in verifying the second call
    // unless invocations are cleared
    clearInvocations(_mockProducer);

    _entityServiceImpl.ingestAspects(
        opContext, entityUrn, pairToIngest, TEST_AUDIT_STAMP, futureSystemMetadata);

    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.any(),
              Mockito.eq(restateChangeLog));
    }
    verifyNoMoreInteractions(_mockProducer);
  }

  @Test
  public void testReingestLineageProposal() throws Exception {

    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:looker,testReingestLineageProposal,PROD)");

    List<Pair<String, RecordTemplate>> pairToIngest = new ArrayList<>();

    final UpstreamLineage upstreamLineage = AspectGenerationUtils.createUpstreamLineage();
    String aspectName1 = AspectGenerationUtils.getAspectName(upstreamLineage);

    SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata(1, TEST_AUDIT_STAMP);
    MetadataChangeProposal mcp1 = new MetadataChangeProposal();
    mcp1.setEntityType(entityUrn.getEntityType());
    GenericAspect genericAspect = GenericRecordUtils.serializeAspect(upstreamLineage);
    mcp1.setAspect(genericAspect);
    mcp1.setEntityUrn(entityUrn);
    mcp1.setChangeType(ChangeType.UPSERT);
    mcp1.setSystemMetadata(metadata1);
    mcp1.setAspectName(UPSTREAM_LINEAGE_ASPECT_NAME);

    _entityServiceImpl.ingestProposal(opContext, mcp1, TEST_AUDIT_STAMP, false);

    final MetadataChangeLog initialChangeLog = new MetadataChangeLog();
    initialChangeLog.setEntityType(entityUrn.getEntityType());
    initialChangeLog.setEntityUrn(entityUrn);
    initialChangeLog.setChangeType(ChangeType.UPSERT);
    initialChangeLog.setAspectName(aspectName1);
    initialChangeLog.setCreated(TEST_AUDIT_STAMP);

    initialChangeLog.setAspect(genericAspect);
    initialChangeLog.setSystemMetadata(metadata1);
    initialChangeLog.setHeaders(new StringMap(Map.of(MCL_HEADER_DATABASE_ASPECT_VERSION, "0")));

    SystemMetadata futureSystemMetadata =
        AspectGenerationUtils.createSystemMetadata(1, TEST_AUDIT_STAMP);
    futureSystemMetadata.setLastObserved(futureSystemMetadata.getLastObserved() + 1);
    futureSystemMetadata.setAspectCreated(simulatePullFromDB(TEST_AUDIT_STAMP, AuditStamp.class));
    futureSystemMetadata.setRunId("run-123");

    MetadataChangeProposal mcp2 = new MetadataChangeProposal(mcp1.data().copy());
    mcp2.getSystemMetadata().setLastObserved(futureSystemMetadata.getLastObserved());

    final MetadataChangeLog restateChangeLog = new MetadataChangeLog();
    restateChangeLog.setEntityType(entityUrn.getEntityType());
    restateChangeLog.setEntityUrn(entityUrn);
    restateChangeLog.setChangeType(ChangeType.RESTATE);
    restateChangeLog.setAspectName(aspectName1);
    restateChangeLog.setCreated(TEST_AUDIT_STAMP);
    restateChangeLog.setAspect(genericAspect);
    restateChangeLog.setSystemMetadata(futureSystemMetadata);
    restateChangeLog.setPreviousAspectValue(genericAspect);
    restateChangeLog.setPreviousSystemMetadata(
        simulatePullFromDB(metadata1, SystemMetadata.class)
            .setLastRunId(null, SetMode.REMOVE_IF_NULL));
    restateChangeLog.setHeaders(new StringMap(Map.of(MCL_HEADER_DATABASE_ASPECT_VERSION, "0")));

    Map<String, RecordTemplate> latestAspects =
        _entityServiceImpl.getLatestAspectsForUrn(
            opContext, entityUrn, new HashSet<>(List.of(aspectName1)), false);
    assertTrue(DataTemplateUtil.areEqual(upstreamLineage, latestAspects.get(aspectName1)));

    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.any(),
              Mockito.eq(initialChangeLog));
      verify(_mockProducer, times(4))
          .produceMetadataChangeLog(
              any(OperationContext.class), Mockito.eq(entityUrn), Mockito.any(), Mockito.any());
    }
    verifyNoMoreInteractions(_mockProducer);

    // Mockito detects the previous invocation and throws an error in verifying the second call
    // unless invocations are cleared
    clearInvocations(_mockProducer);

    _entityServiceImpl.ingestProposal(opContext, mcp2, TEST_AUDIT_STAMP, false);

    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.any(),
              Mockito.eq(restateChangeLog));
    }

    verifyNoMoreInteractions(_mockProducer);
    clearInvocations(_mockProducer);
  }

  @Test
  public void testIngestTimeseriesAspect() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:foo,bar,PROD)");
    DatasetProfile datasetProfile = new DatasetProfile();
    datasetProfile.setRowCount(1000);
    datasetProfile.setColumnCount(15);
    datasetProfile.setTimestampMillis(0L);
    MetadataChangeProposal gmce = new MetadataChangeProposal();
    gmce.setEntityUrn(entityUrn);
    gmce.setChangeType(ChangeType.UPSERT);
    gmce.setEntityType("dataset");
    gmce.setAspectName("datasetProfile");
    JacksonDataTemplateCodec dataTemplateCodec = new JacksonDataTemplateCodec();
    byte[] datasetProfileSerialized = dataTemplateCodec.dataTemplateToBytes(datasetProfile);
    GenericAspect genericAspect = new GenericAspect();
    genericAspect.setValue(ByteString.unsafeWrap(datasetProfileSerialized));
    genericAspect.setContentType("application/json");
    gmce.setAspect(genericAspect);
    _entityServiceImpl.ingestProposal(opContext, gmce, TEST_AUDIT_STAMP, false);
    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(4))
          .produceMetadataChangeLog(
              any(OperationContext.class), Mockito.eq(entityUrn), Mockito.any(), Mockito.any());
    } else {
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class), Mockito.eq(entityUrn), Mockito.any(), Mockito.any());
    }
  }

  @Test
  public void testAsyncProposalVersioned() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:foo,bar,PROD)");
    DatasetProperties datasetProperties = new DatasetProperties();
    datasetProperties.setName("Foo Bar");
    MetadataChangeProposal gmce = new MetadataChangeProposal();
    gmce.setEntityUrn(entityUrn);
    gmce.setChangeType(ChangeType.UPSERT);
    gmce.setEntityType("dataset");
    gmce.setAspectName("datasetProperties");
    gmce.setSystemMetadata(new SystemMetadata());
    JacksonDataTemplateCodec dataTemplateCodec = new JacksonDataTemplateCodec();
    byte[] datasetPropertiesSerialized = dataTemplateCodec.dataTemplateToBytes(datasetProperties);
    GenericAspect genericAspect = new GenericAspect();
    genericAspect.setValue(ByteString.unsafeWrap(datasetPropertiesSerialized));
    genericAspect.setContentType("application/json");
    gmce.setAspect(genericAspect);
    _entityServiceImpl.ingestProposal(opContext, gmce, TEST_AUDIT_STAMP, true);
    verify(_mockProducer, times(0))
        .produceMetadataChangeLog(
            any(OperationContext.class), Mockito.eq(entityUrn), Mockito.any(), Mockito.any());

    ChangeItemImpl item =
        ChangeItemImpl.builder().build(gmce, TEST_AUDIT_STAMP, opContext.getAspectRetriever());

    verify(_mockProducer, times(1))
        .produceMetadataChangeProposal(
            any(OperationContext.class), Mockito.eq(entityUrn), Mockito.eq(item));
  }

  @Test
  public void testAsyncProposalTimeseries() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:foo,bar,PROD)");
    DatasetProfile datasetProfile = new DatasetProfile();
    datasetProfile.setRowCount(1000);
    datasetProfile.setColumnCount(15);
    datasetProfile.setTimestampMillis(0L);
    MetadataChangeProposal gmce = new MetadataChangeProposal();
    gmce.setEntityUrn(entityUrn);
    gmce.setChangeType(ChangeType.UPSERT);
    gmce.setEntityType("dataset");
    gmce.setAspectName("datasetProfile");
    JacksonDataTemplateCodec dataTemplateCodec = new JacksonDataTemplateCodec();
    byte[] datasetProfileSerialized = dataTemplateCodec.dataTemplateToBytes(datasetProfile);
    GenericAspect genericAspect = new GenericAspect();
    genericAspect.setValue(ByteString.unsafeWrap(datasetProfileSerialized));
    genericAspect.setContentType("application/json");
    gmce.setAspect(genericAspect);
    _entityServiceImpl.ingestProposal(opContext, gmce, TEST_AUDIT_STAMP, true);
    verify(_mockProducer, times(1))
        .produceMetadataChangeLog(
            any(OperationContext.class), Mockito.eq(entityUrn), Mockito.any(), Mockito.any());
    verify(_mockProducer, times(0))
        .produceMetadataChangeProposal(
            any(OperationContext.class), Mockito.eq(entityUrn), Mockito.eq(gmce));
  }

  @Test
  public void testUpdateGetAspect() throws AssertionError {
    // Test Writing a CorpUser Entity
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:test");

    String aspectName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    AspectSpec corpUserInfoSpec =
        opContext.getEntityRegistry().getEntitySpec("corpuser").getAspectSpec("corpUserInfo");

    // Ingest CorpUserInfo Aspect #1
    CorpUserInfo writeAspect = AspectGenerationUtils.createCorpUserInfo("email@test.com");

    // Validate retrieval of CorpUserInfo Aspect #1
    _entityServiceImpl.ingestAspects(
        opContext, entityUrn, List.of(Pair.of(aspectName, writeAspect)), TEST_AUDIT_STAMP, null);

    RecordTemplate readAspect1 = _entityServiceImpl.getAspect(opContext, entityUrn, aspectName, 0);
    assertTrue(DataTemplateUtil.areEqual(writeAspect, readAspect1));
    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.eq(corpUserInfoSpec),
              Mockito.any());
    }

    // Ingest CorpUserInfo Aspect #2
    writeAspect.setEmail("newemail@test.com");

    // Validate retrieval of CorpUserInfo Aspect #2
    _entityServiceImpl.ingestAspects(
        opContext, entityUrn, List.of(Pair.of(aspectName, writeAspect)), TEST_AUDIT_STAMP, null);

    RecordTemplate readAspect2 = _entityServiceImpl.getAspect(opContext, entityUrn, aspectName, 0);
    assertTrue(DataTemplateUtil.areEqual(writeAspect, readAspect2));
    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(2))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.eq(corpUserInfoSpec),
              Mockito.any());

      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.eq(
                  opContext
                      .getEntityRegistry()
                      .getEntitySpec("corpUser")
                      .getAspectSpec("corpUserKey")),
              Mockito.any());
    }

    verifyNoMoreInteractions(_mockProducer);
  }

  @Test
  public void testGetAspectAtVersion() throws AssertionError {
    // Test Writing a CorpUser Entity
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:test");

    String aspectName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    AspectSpec corpUserInfoSpec =
        opContext.getEntityRegistry().getEntitySpec("corpuser").getAspectSpec("corpUserInfo");

    // Ingest CorpUserInfo Aspect #1
    CorpUserInfo writeAspect1 = AspectGenerationUtils.createCorpUserInfo("email@test.com");
    CorpUserInfo writeAspect2 = AspectGenerationUtils.createCorpUserInfo("email2@test.com");

    // Validate retrieval of CorpUserInfo Aspect #1
    _entityServiceImpl.ingestAspects(
        opContext, entityUrn, List.of(Pair.of(aspectName, writeAspect1)), TEST_AUDIT_STAMP, null);

    VersionedAspect writtenVersionedAspect1 = new VersionedAspect();
    writtenVersionedAspect1.setAspect(Aspect.create(writeAspect1));
    writtenVersionedAspect1.setVersion(0);

    VersionedAspect readAspect1 =
        _entityServiceImpl.getVersionedAspect(opContext, entityUrn, aspectName, 0);
    assertTrue(DataTemplateUtil.areEqual(writtenVersionedAspect1, readAspect1));
    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.eq(corpUserInfoSpec),
              Mockito.any());
    }

    readAspect1 = _entityServiceImpl.getVersionedAspect(opContext, entityUrn, aspectName, -1);
    assertTrue(DataTemplateUtil.areEqual(writtenVersionedAspect1, readAspect1));

    // Validate retrieval of CorpUserInfo Aspect #2
    _entityServiceImpl.ingestAspects(
        opContext, entityUrn, List.of(Pair.of(aspectName, writeAspect2)), TEST_AUDIT_STAMP, null);

    VersionedAspect writtenVersionedAspect2 = new VersionedAspect();
    writtenVersionedAspect2.setAspect(Aspect.create(writeAspect2));
    writtenVersionedAspect2.setVersion(0);

    VersionedAspect readAspectVersion2 =
        _entityServiceImpl.getVersionedAspect(opContext, entityUrn, aspectName, 0);
    assertFalse(DataTemplateUtil.areEqual(writtenVersionedAspect1, readAspectVersion2));
    assertTrue(DataTemplateUtil.areEqual(writtenVersionedAspect2, readAspectVersion2));

    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(2))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.eq(corpUserInfoSpec),
              Mockito.any());
    }

    readAspect1 = _entityServiceImpl.getVersionedAspect(opContext, entityUrn, aspectName, -1);
    assertFalse(DataTemplateUtil.areEqual(writtenVersionedAspect1, readAspect1));

    // check key aspect
    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.eq(
                  opContext
                      .getEntityRegistry()
                      .getEntitySpec("corpuser")
                      .getAspectSpec("corpUserKey")),
              Mockito.any());
    }
    verifyNoMoreInteractions(_mockProducer);
  }

  @Test
  public void testRollbackAspect() throws AssertionError {
    Urn entityUrn1 = UrnUtils.getUrn("urn:li:corpuser:test1");
    Urn entityUrn2 = UrnUtils.getUrn("urn:li:corpuser:test2");
    Urn entityUrn3 = UrnUtils.getUrn("urn:li:corpuser:test3");

    SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata(1625792689, "run-123");
    SystemMetadata metadata2 = AspectGenerationUtils.createSystemMetadata(1635792689, "run-456");

    String aspectName = AspectGenerationUtils.getAspectName(new CorpUserInfo());

    // Ingest CorpUserInfo Aspect #1
    CorpUserInfo writeAspect1 = AspectGenerationUtils.createCorpUserInfo("email@test.com");

    // Ingest CorpUserInfo Aspect #2
    CorpUserInfo writeAspect2 = AspectGenerationUtils.createCorpUserInfo("email2@test.com");

    // Ingest CorpUserInfo Aspect #3
    CorpUserInfo writeAspect3 = AspectGenerationUtils.createCorpUserInfo("email3@test.com");

    // Ingest CorpUserInfo Aspect #1 Overwrite
    CorpUserInfo writeAspect1Overwrite =
        AspectGenerationUtils.createCorpUserInfo("email1.overwrite@test.com");

    List<ChangeItemImpl> items =
        List.of(
            ChangeItemImpl.builder()
                .urn(entityUrn1)
                .aspectName(aspectName)
                .recordTemplate(writeAspect1)
                .systemMetadata(metadata1)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(entityUrn2)
                .aspectName(aspectName)
                .recordTemplate(writeAspect2)
                .auditStamp(TEST_AUDIT_STAMP)
                .systemMetadata(metadata1)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(entityUrn3)
                .aspectName(aspectName)
                .recordTemplate(writeAspect3)
                .auditStamp(TEST_AUDIT_STAMP)
                .systemMetadata(metadata1)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(entityUrn1)
                .aspectName(aspectName)
                .recordTemplate(writeAspect1Overwrite)
                .systemMetadata(metadata2)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()));

    items.forEach(
        item -> {
          _entityServiceImpl.ingestAspects(
              opContext,
              AspectsBatchImpl.builder()
                  .retrieverContext(opContext.getRetrieverContext())
                  .items(List.of(item))
                  .build(opContext),
              true,
              true);
        });

    // this should no-op since this run has been overwritten
    AspectRowSummary rollbackOverwrittenAspect = new AspectRowSummary();
    rollbackOverwrittenAspect.setRunId("run-123");
    rollbackOverwrittenAspect.setAspectName(aspectName);
    rollbackOverwrittenAspect.setUrn(entityUrn1.toString());

    _entityServiceImpl.rollbackRun(
        opContext, ImmutableList.of(rollbackOverwrittenAspect), "run-123", true);

    // assert nothing was deleted
    RecordTemplate readAspectOriginal =
        _entityServiceImpl.getAspect(opContext, entityUrn1, aspectName, 1);
    assertTrue(DataTemplateUtil.areEqual(writeAspect1, readAspectOriginal));

    RecordTemplate readAspectOverwrite =
        _entityServiceImpl.getAspect(opContext, entityUrn1, aspectName, 0);
    assertTrue(DataTemplateUtil.areEqual(writeAspect1Overwrite, readAspectOverwrite));

    // this should delete the most recent aspect
    AspectRowSummary rollbackRecentAspect = new AspectRowSummary();
    rollbackRecentAspect.setRunId("run-456");
    rollbackRecentAspect.setAspectName(aspectName);
    rollbackRecentAspect.setUrn(entityUrn1.toString());

    _entityServiceImpl.rollbackRun(
        opContext, ImmutableList.of(rollbackOverwrittenAspect), "run-456", true);

    // assert the new most recent aspect is the original one
    RecordTemplate readNewRecentAspect =
        _entityServiceImpl.getAspect(opContext, entityUrn1, aspectName, 0);
    assertTrue(DataTemplateUtil.areEqual(writeAspect1, readNewRecentAspect));
  }

  @Test
  public void testRollbackKeyKeepsEntityWithAspectFromAnotherRun() throws AssertionError {
    Urn entityUrn1 = UrnUtils.getUrn("urn:li:corpuser:test1");

    SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata(1625792689, "run-123");
    SystemMetadata metadata2 = AspectGenerationUtils.createSystemMetadata(1635792689, "run-456");

    String aspectName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    String keyAspectName = opContext.getKeyAspectName(entityUrn1);

    // Ingest CorpUserInfo Aspect #1
    CorpUserInfo writeAspect1 = AspectGenerationUtils.createCorpUserInfo("email@test.com");

    RecordTemplate writeKey1 =
        EntityApiUtils.buildKeyAspect(opContext.getEntityRegistry(), entityUrn1);

    // Ingest CorpUserInfo Aspect #1 Overwrite
    CorpUserInfo writeAspect1Overwrite =
        AspectGenerationUtils.createCorpUserInfo("email1.overwrite@test.com");

    List<ChangeItemImpl> items =
        List.of(
            ChangeItemImpl.builder()
                .urn(entityUrn1)
                .aspectName(aspectName)
                .recordTemplate(writeAspect1)
                .systemMetadata(metadata1)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(entityUrn1)
                .aspectName(keyAspectName)
                .recordTemplate(writeKey1)
                .systemMetadata(metadata1)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(entityUrn1)
                .aspectName(aspectName)
                .recordTemplate(writeAspect1Overwrite)
                .systemMetadata(metadata2)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()));

    items.forEach(
        item ->
            _entityServiceImpl.ingestAspects(
                opContext,
                AspectsBatchImpl.builder()
                    .retrieverContext(opContext.getRetrieverContext())
                    .items(List.of(item))
                    .build(opContext),
                true,
                true));

    // this should no-op since the key should have been written in the first run
    AspectRowSummary rollbackKeyWithWrongRunId = new AspectRowSummary();
    rollbackKeyWithWrongRunId.setRunId("run-456");
    rollbackKeyWithWrongRunId.setAspectName("corpUserKey");
    rollbackKeyWithWrongRunId.setUrn(entityUrn1.toString());

    _entityServiceImpl.rollbackRun(
        opContext, ImmutableList.of(rollbackKeyWithWrongRunId), "run-456", true);

    // assert nothing was deleted
    RecordTemplate readAspectOriginal =
        _entityServiceImpl.getAspect(opContext, entityUrn1, aspectName, 1);
    assertTrue(DataTemplateUtil.areEqual(writeAspect1, readAspectOriginal));

    RecordTemplate readAspectOverwrite =
        _entityServiceImpl.getAspect(opContext, entityUrn1, aspectName, 0);
    assertTrue(DataTemplateUtil.areEqual(writeAspect1Overwrite, readAspectOverwrite));

    // the key is run-123's, but run-456 wrote an aspect to the entity since
    AspectRowSummary rollbackKeyWithCorrectRunId = new AspectRowSummary();
    rollbackKeyWithCorrectRunId.setRunId("run-123");
    rollbackKeyWithCorrectRunId.setAspectName("corpUserKey");
    rollbackKeyWithCorrectRunId.setUrn(entityUrn1.toString());

    _entityServiceImpl.rollbackRun(
        opContext, ImmutableList.of(rollbackKeyWithCorrectRunId), "run-123", true);

    // assert the entity is kept, with the aspect the other run wrote
    assertNotNull(_entityServiceImpl.getLatestAspect(opContext, entityUrn1, keyAspectName));
    RecordTemplate readNewRecentAspect =
        _entityServiceImpl.getAspect(opContext, entityUrn1, aspectName, 0);
    assertTrue(DataTemplateUtil.areEqual(writeAspect1Overwrite, readNewRecentAspect));
  }

  @Test
  public void testHardRollbackKeepsEntityWhenRunAspectWasOverwrittenByAnotherRun() {
    Urn urn = UrnUtils.getUrn("urn:li:corpuser:rollbackKeepsOverwritten");
    String keyName = opContext.getKeyAspectName(urn);
    String infoName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    SystemMetadata runA = AspectGenerationUtils.createSystemMetadata(1625792689, "run-a-keep");
    SystemMetadata runB = AspectGenerationUtils.createSystemMetadata(1635792689, "run-b-keep");
    CorpUserInfo overwrite = AspectGenerationUtils.createCorpUserInfo("overwrite@test.com");
    ingestKeyForRollback(urn, runA);
    ingestForRollback(urn, infoName, AspectGenerationUtils.createCorpUserInfo("a@test.com"), runA);
    ingestForRollback(urn, infoName, overwrite, runB);

    _entityServiceImpl.rollbackRun(
        opContext,
        ImmutableList.of(
            rollbackRow(urn, keyName, "run-a-keep"), rollbackRow(urn, infoName, "run-a-keep")),
        "run-a-keep",
        true);

    assertNotNull(_entityServiceImpl.getLatestAspect(opContext, urn, keyName));
    assertTrue(
        DataTemplateUtil.areEqual(
            overwrite, _entityServiceImpl.getLatestAspect(opContext, urn, infoName)));
  }

  @Test
  public void testHardRollbackDeletesEntityWrittenOnlyByTheRun() {
    Urn urn = UrnUtils.getUrn("urn:li:corpuser:rollbackDeletesOwnEntity");
    String keyName = opContext.getKeyAspectName(urn);
    String infoName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    String editableName = AspectGenerationUtils.getAspectName(new CorpUserEditableInfo());
    SystemMetadata runA = AspectGenerationUtils.createSystemMetadata(1625792689, "run-a-own");
    ingestKeyForRollback(urn, runA);
    ingestForRollback(urn, infoName, AspectGenerationUtils.createCorpUserInfo("a@test.com"), runA);
    ingestForRollback(urn, editableName, new CorpUserEditableInfo().setAboutMe("about"), runA);

    _entityServiceImpl.rollbackRun(
        opContext,
        ImmutableList.of(
            rollbackRow(urn, keyName, "run-a-own"),
            rollbackRow(urn, infoName, "run-a-own"),
            rollbackRow(urn, editableName, "run-a-own")),
        "run-a-own",
        true);

    assertNull(_entityServiceImpl.getLatestAspect(opContext, urn, keyName));
    assertNull(_entityServiceImpl.getLatestAspect(opContext, urn, infoName));
    assertNull(_entityServiceImpl.getLatestAspect(opContext, urn, editableName));
  }

  @Test
  public void testHardRollbackKeepsEntityWhenAnAspectWasWrittenWithTheDefaultRunId() {
    Urn urn = UrnUtils.getUrn("urn:li:corpuser:rollbackKeepsUiEdit");
    String keyName = opContext.getKeyAspectName(urn);
    String infoName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    String editableName = AspectGenerationUtils.getAspectName(new CorpUserEditableInfo());
    SystemMetadata runA = AspectGenerationUtils.createSystemMetadata(1625792689, "run-a-ui");
    SystemMetadata uiEdit = AspectGenerationUtils.createSystemMetadata(1635792689, DEFAULT_RUN_ID);
    CorpUserEditableInfo edited = new CorpUserEditableInfo().setAboutMe("edited in the UI");
    ingestKeyForRollback(urn, runA);
    ingestForRollback(urn, infoName, AspectGenerationUtils.createCorpUserInfo("a@test.com"), runA);
    ingestForRollback(urn, editableName, edited, uiEdit);

    _entityServiceImpl.rollbackRun(
        opContext, ImmutableList.of(rollbackRow(urn, keyName, "run-a-ui")), "run-a-ui", true);

    assertNotNull(_entityServiceImpl.getLatestAspect(opContext, urn, keyName));
    assertTrue(
        DataTemplateUtil.areEqual(
            edited, _entityServiceImpl.getLatestAspect(opContext, urn, editableName)));
  }

  @Test
  public void testHardRollbackDeletesEntityWhenOnlyItsStatusWasWrittenByAnotherRun() {
    Urn urn = UrnUtils.getUrn("urn:li:corpuser:rollbackIgnoresStatus");
    String keyName = opContext.getKeyAspectName(urn);
    String infoName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    String statusName = AspectGenerationUtils.getAspectName(new Status());
    SystemMetadata runA = AspectGenerationUtils.createSystemMetadata(1625792689, "run-a-status");
    SystemMetadata runB = AspectGenerationUtils.createSystemMetadata(1635792689, "run-b-status");
    ingestKeyForRollback(urn, runA);
    ingestForRollback(urn, infoName, AspectGenerationUtils.createCorpUserInfo("a@test.com"), runA);
    ingestForRollback(urn, statusName, new Status().setRemoved(false), runB);

    _entityServiceImpl.rollbackRun(
        opContext,
        ImmutableList.of(
            rollbackRow(urn, keyName, "run-a-status"), rollbackRow(urn, infoName, "run-a-status")),
        "run-a-status",
        true);

    assertNull(_entityServiceImpl.getLatestAspect(opContext, urn, keyName));
    assertNull(_entityServiceImpl.getLatestAspect(opContext, urn, infoName));
    assertNull(_entityServiceImpl.getLatestAspect(opContext, urn, statusName));
  }

  @Test
  public void testHardRollbackOfAKeptEntityStillRemovesTheRunsOwnAspects() {
    Urn urn = UrnUtils.getUrn("urn:li:corpuser:rollbackKeptEntityLosesOwnAspects");
    String keyName = opContext.getKeyAspectName(urn);
    String infoName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    String editableName = AspectGenerationUtils.getAspectName(new CorpUserEditableInfo());
    SystemMetadata runA = AspectGenerationUtils.createSystemMetadata(1625792689, "run-a-kept-own");
    SystemMetadata runB = AspectGenerationUtils.createSystemMetadata(1635792689, "run-b-kept-own");
    CorpUserInfo overwrite = AspectGenerationUtils.createCorpUserInfo("overwrite@test.com");
    ingestKeyForRollback(urn, runA);
    ingestForRollback(urn, infoName, AspectGenerationUtils.createCorpUserInfo("a@test.com"), runA);
    ingestForRollback(urn, editableName, new CorpUserEditableInfo().setAboutMe("about"), runA);
    ingestForRollback(urn, infoName, overwrite, runB);

    _entityServiceImpl.rollbackRun(
        opContext,
        ImmutableList.of(
            rollbackRow(urn, keyName, "run-a-kept-own"),
            rollbackRow(urn, infoName, "run-a-kept-own"),
            rollbackRow(urn, editableName, "run-a-kept-own")),
        "run-a-kept-own",
        true);

    // Run B's write keeps the entity and its own value, but run A's other aspect still goes.
    assertNotNull(_entityServiceImpl.getLatestAspect(opContext, urn, keyName));
    assertTrue(
        DataTemplateUtil.areEqual(
            overwrite, _entityServiceImpl.getLatestAspect(opContext, urn, infoName)));
    assertNull(_entityServiceImpl.getLatestAspect(opContext, urn, editableName));
  }

  @Test
  public void testHardRollbackKeepsEntityWithAnotherRunsAspectOnlyANewerVersionKnows() {
    // Read after a rollback: a newer version wrote an aspect this registry doesn't know, under
    // another run. Deleting the entity would delete that row too, so the entity stays.
    Urn urn = UrnUtils.getUrn("urn:li:corpuser:rollbackKeepsNewerVersionsRow");
    String keyName = opContext.getKeyAspectName(urn);
    String infoName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    SystemMetadata runA = AspectGenerationUtils.createSystemMetadata(1625792689, "run-a-newer");
    ingestKeyForRollback(urn, runA);
    ingestForRollback(urn, infoName, AspectGenerationUtils.createCorpUserInfo("a@test.com"), runA);
    insertRowOnlyANewerVersionKnows(urn, "run-b-newer");

    _entityServiceImpl.rollbackRun(
        opContext,
        ImmutableList.of(
            rollbackRow(urn, keyName, "run-a-newer"), rollbackRow(urn, infoName, "run-a-newer")),
        "run-a-newer",
        true);

    assertNotNull(_entityServiceImpl.getLatestAspect(opContext, urn, keyName));
    assertNotNull(
        _aspectDao.getAspect(
            opContext, urn.toString(), ASPECT_ONLY_A_NEWER_VERSION_KNOWS, ASPECT_LATEST_VERSION));
  }

  @Test
  public void testHardRollbackDeletesEntityWhenTheAspectOnlyANewerVersionKnowsIsTheRunsOwn() {
    Urn urn = UrnUtils.getUrn("urn:li:corpuser:rollbackDeletesOwnNewerVersionsRow");
    String keyName = opContext.getKeyAspectName(urn);
    String infoName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    SystemMetadata runA = AspectGenerationUtils.createSystemMetadata(1625792689, "run-a-own-newer");
    ingestKeyForRollback(urn, runA);
    ingestForRollback(urn, infoName, AspectGenerationUtils.createCorpUserInfo("a@test.com"), runA);
    insertRowOnlyANewerVersionKnows(urn, "run-a-own-newer");

    _entityServiceImpl.rollbackRun(
        opContext,
        ImmutableList.of(
            rollbackRow(urn, keyName, "run-a-own-newer"),
            rollbackRow(urn, infoName, "run-a-own-newer")),
        "run-a-own-newer",
        true);

    assertNull(_entityServiceImpl.getLatestAspect(opContext, urn, keyName));
    assertNull(
        _aspectDao.getAspect(
            opContext, urn.toString(), ASPECT_ONLY_A_NEWER_VERSION_KNOWS, ASPECT_LATEST_VERSION));
  }

  @Test
  public void testHardRollbackStrictHandlingDeletesEntityDespiteANewerVersionsRow() {
    // With unknown data not tolerated, the check sees only the registry's aspects, as before.
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    Urn urn = UrnUtils.getUrn("urn:li:corpuser:rollbackStrictIgnoresNewerVersionsRow");
    String keyName = opContext.getKeyAspectName(urn);
    String infoName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    SystemMetadata runA = AspectGenerationUtils.createSystemMetadata(1625792689, "run-a-strict");
    ingestKeyForRollback(urn, runA);
    ingestForRollback(urn, infoName, AspectGenerationUtils.createCorpUserInfo("a@test.com"), runA);
    insertRowOnlyANewerVersionKnows(urn, "run-b-strict");

    _entityServiceImpl.rollbackRun(
        opContext,
        ImmutableList.of(
            rollbackRow(urn, keyName, "run-a-strict"), rollbackRow(urn, infoName, "run-a-strict")),
        "run-a-strict",
        true);

    assertNull(_entityServiceImpl.getLatestAspect(opContext, urn, keyName));
  }

  @Test
  public void testSoftRollbackMarksEntityRemovedEvenWithAnAspectFromAnotherRun() {
    Urn urn = UrnUtils.getUrn("urn:li:corpuser:softRollbackWithOtherRun");
    String keyName = opContext.getKeyAspectName(urn);
    String infoName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    String statusName = AspectGenerationUtils.getAspectName(new Status());
    SystemMetadata runA = AspectGenerationUtils.createSystemMetadata(1625792689, "run-a-soft");
    SystemMetadata runB = AspectGenerationUtils.createSystemMetadata(1635792689, "run-b-soft");
    ingestKeyForRollback(urn, runA);
    ingestForRollback(urn, infoName, AspectGenerationUtils.createCorpUserInfo("a@test.com"), runA);
    ingestForRollback(urn, infoName, AspectGenerationUtils.createCorpUserInfo("b@test.com"), runB);

    _entityServiceImpl.rollbackRun(
        opContext, ImmutableList.of(rollbackRow(urn, keyName, "run-a-soft")), "run-a-soft", false);

    // Checks the removed flag rather than the whole aspect: a soft delete may set other Status
    // fields as well (e.g. lifecycleState).
    Status status = (Status) _entityServiceImpl.getLatestAspect(opContext, urn, statusName);
    assertNotNull(status);
    assertTrue(status.isRemoved());
  }

  private static final String ASPECT_ONLY_A_NEWER_VERSION_KNOWS = "aspectFromANewerVersion";

  /** A latest row a newer version wrote for an aspect this registry doesn't know. */
  private void insertRowOnlyANewerVersionKnows(Urn urn, String runId) {
    // No aspect spec exists for the name, so the row is handed to the store as written; both
    // stores insert what withVersion returns.
    SystemAspect row = mock(SystemAspect.class);
    when(row.withVersion(anyLong()))
        .thenAnswer(
            invocation ->
                EntityAspect.builder()
                    .urn(urn.toString())
                    .aspect(ASPECT_ONLY_A_NEWER_VERSION_KNOWS)
                    .version(invocation.getArgument(0))
                    .metadata("{}")
                    .createdBy(TEST_AUDIT_STAMP.getActor().toString())
                    .createdOn(new Timestamp(TEST_AUDIT_STAMP.getTime()))
                    .systemMetadata(
                        RecordUtils.toJsonString(
                            AspectGenerationUtils.createSystemMetadata(1645792689, runId)))
                    .build());
    _aspectDao.insertAspect(opContext, null, row, ASPECT_LATEST_VERSION);
  }

  private void ingestForRollback(
      Urn urn, String aspectName, RecordTemplate aspect, SystemMetadata systemMetadata) {
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(
                List.of(
                    ChangeItemImpl.builder()
                        .urn(urn)
                        .aspectName(aspectName)
                        .recordTemplate(aspect)
                        .systemMetadata(systemMetadata)
                        .auditStamp(TEST_AUDIT_STAMP)
                        .build(opContext.getAspectRetriever())))
            .build(opContext),
        true,
        true);
  }

  private void ingestKeyForRollback(Urn urn, SystemMetadata systemMetadata) {
    ingestForRollback(
        urn,
        opContext.getKeyAspectName(urn),
        EntityApiUtils.buildKeyAspect(opContext.getEntityRegistry(), urn),
        systemMetadata);
  }

  private static AspectRowSummary rollbackRow(Urn urn, String aspectName, String runId) {
    return new AspectRowSummary().setUrn(urn.toString()).setAspectName(aspectName).setRunId(runId);
  }

  @Test
  public void testIngestWithMaxVersionsOne_NoVersionHistory() throws AssertionError {
    doReturn(1)
        .when(_retentionService)
        .getMaxVersionsToKeepForWrite(any(), anyString(), anyString());

    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:maxVersionsOne");
    String aspectName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    CorpUserInfo first = AspectGenerationUtils.createCorpUserInfo("first@test.com");
    CorpUserInfo second = AspectGenerationUtils.createCorpUserInfo("second@test.com");

    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(
                List.of(
                    ChangeItemImpl.builder()
                        .urn(entityUrn)
                        .aspectName(aspectName)
                        .recordTemplate(first)
                        .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                        .auditStamp(TEST_AUDIT_STAMP)
                        .build(opContext.getAspectRetriever())))
            .build(opContext),
        true,
        true);
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(
                List.of(
                    ChangeItemImpl.builder()
                        .urn(entityUrn)
                        .aspectName(aspectName)
                        .recordTemplate(second)
                        .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                        .auditStamp(TEST_AUDIT_STAMP)
                        .build(opContext.getAspectRetriever())))
            .build(opContext),
        true,
        true);

    assertEquals(_entityServiceImpl.getAspect(opContext, entityUrn, aspectName, 0), second);
    assertNull(
        _entityServiceImpl.getAspect(opContext, entityUrn, aspectName, 1),
        "No version history when maxVersionsToKeep=1");
  }

  @Test
  public void testIngestWhenGetMaxVersionsToKeepForWriteThrows_FallbackToOne() throws Exception {
    @SuppressWarnings("unchecked")
    RetentionService<ChangeItemImpl> mockRetention = mock(RetentionService.class);
    when(mockRetention.getMaxVersionsToKeepForWrite(any(), anyString(), anyString()))
        .thenThrow(new RuntimeException("retention unavailable"));

    _entityServiceImpl.setRetentionService(mockRetention);

    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:retentionThrows");
    String aspectName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    CorpUserInfo aspect = AspectGenerationUtils.createCorpUserInfo("fallback@test.com");

    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(
                List.of(
                    ChangeItemImpl.builder()
                        .urn(entityUrn)
                        .aspectName(aspectName)
                        .recordTemplate(aspect)
                        .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                        .auditStamp(TEST_AUDIT_STAMP)
                        .build(opContext.getAspectRetriever())))
            .build(opContext),
        true,
        true);

    assertEquals(_entityServiceImpl.getAspect(opContext, entityUrn, aspectName, 0), aspect);
    assertNull(
        _entityServiceImpl.getAspect(opContext, entityUrn, aspectName, 1),
        "Fallback to 1 when getMaxVersionsToKeepForWrite throws");
  }

  @Test
  public void testRollbackUrn() throws AssertionError {
    Urn entityUrn1 = UrnUtils.getUrn("urn:li:corpuser:test1");
    Urn entityUrn2 = UrnUtils.getUrn("urn:li:corpuser:test2");
    Urn entityUrn3 = UrnUtils.getUrn("urn:li:corpuser:test3");

    SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata(1625792689, "run-123");
    SystemMetadata metadata2 = AspectGenerationUtils.createSystemMetadata(1635792689, "run-456");

    String aspectName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    String keyAspectName = opContext.getKeyAspectName(entityUrn1);

    // Ingest CorpUserInfo Aspect #1
    CorpUserInfo writeAspect1 = AspectGenerationUtils.createCorpUserInfo("email@test.com");

    RecordTemplate writeKey1 =
        EntityApiUtils.buildKeyAspect(opContext.getEntityRegistry(), entityUrn1);

    // Ingest CorpUserInfo Aspect #2
    CorpUserInfo writeAspect2 = AspectGenerationUtils.createCorpUserInfo("email2@test.com");

    // Ingest CorpUserInfo Aspect #3
    CorpUserInfo writeAspect3 = AspectGenerationUtils.createCorpUserInfo("email3@test.com");

    // Ingest CorpUserInfo Aspect #1 Overwrite
    CorpUserInfo writeAspect1Overwrite =
        AspectGenerationUtils.createCorpUserInfo("email1.overwrite@test.com");

    List<ChangeItemImpl> items =
        List.of(
            ChangeItemImpl.builder()
                .urn(entityUrn1)
                .aspectName(aspectName)
                .recordTemplate(writeAspect1)
                .systemMetadata(metadata1)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(entityUrn1)
                .aspectName(keyAspectName)
                .recordTemplate(writeKey1)
                .auditStamp(TEST_AUDIT_STAMP)
                .systemMetadata(metadata1)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(entityUrn2)
                .aspectName(aspectName)
                .recordTemplate(writeAspect2)
                .auditStamp(TEST_AUDIT_STAMP)
                .systemMetadata(metadata1)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(entityUrn3)
                .aspectName(aspectName)
                .recordTemplate(writeAspect3)
                .systemMetadata(metadata1)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(entityUrn1)
                .aspectName(aspectName)
                .recordTemplate(writeAspect1Overwrite)
                .systemMetadata(metadata2)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()));
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(items)
            .build(opContext),
        true,
        true);

    // this should no-op since the key should have been written in the furst run
    AspectRowSummary rollbackKeyWithWrongRunId = new AspectRowSummary();
    rollbackKeyWithWrongRunId.setRunId("run-456");
    rollbackKeyWithWrongRunId.setAspectName("CorpUserKey");
    rollbackKeyWithWrongRunId.setUrn(entityUrn1.toString());

    // this should delete all related aspects
    _entityServiceImpl.deleteUrn(opContext, UrnUtils.getUrn("urn:li:corpuser:test1"));

    // assert the new most recent aspect is null
    RecordTemplate readNewRecentAspect =
        _entityServiceImpl.getAspect(opContext, entityUrn1, aspectName, 0);
    assertTrue(DataTemplateUtil.areEqual(null, readNewRecentAspect));

    RecordTemplate deletedKeyAspect =
        _entityServiceImpl.getAspect(opContext, entityUrn1, "corpUserKey", 0);
    assertTrue(DataTemplateUtil.areEqual(null, deletedKeyAspect));
  }

  @Test
  public void testStreamAspectsReturnsOnlyTheLatestVersion() {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:streamAspectsLatest");
    CorpUserInfo first = AspectGenerationUtils.createCorpUserInfo("first@test.com");
    CorpUserInfo second = AspectGenerationUtils.createCorpUserInfo("second@test.com");
    String aspectName = AspectGenerationUtils.getAspectName(first);
    for (CorpUserInfo aspect : List.of(first, second)) {
      _entityServiceImpl.ingestAspects(
          opContext,
          AspectsBatchImpl.builder()
              .retrieverContext(opContext.getRetrieverContext())
              .items(
                  List.of(
                      ChangeItemImpl.builder()
                          .urn(entityUrn)
                          .aspectName(aspectName)
                          .recordTemplate(aspect)
                          .auditStamp(TEST_AUDIT_STAMP)
                          .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                          .build(opContext.getAspectRetriever())))
              .build(opContext),
          true,
          true);
    }
    // The first write is kept as version 1, which is history rather than the aspect's value.
    assertNotNull(_entityServiceImpl.getAspect(opContext, entityUrn, aspectName, 1));

    List<String> emails;
    try (Stream<EntityAspect> stream =
        _aspectDao.streamAspects(CORP_USER_ENTITY_NAME, aspectName)) {
      emails =
          stream
              .filter(entityAspect -> entityAspect.getUrn().equals(entityUrn.toString()))
              .map(
                  entityAspect ->
                      RecordUtils.toRecordTemplate(CorpUserInfo.class, entityAspect.getMetadata())
                          .getEmail())
              .collect(Collectors.toList());
    }
    assertEquals(emails, List.of("second@test.com"));
  }

  @Test
  public void testIngestGetLatestAspect() throws AssertionError {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:test");

    // Ingest CorpUserInfo Aspect #1
    CorpUserInfo writeAspect1 = AspectGenerationUtils.createCorpUserInfo("email@test.com");
    String aspectName = AspectGenerationUtils.getAspectName(writeAspect1);

    SystemMetadata metadata1 =
        AspectGenerationUtils.createSystemMetadata(
            1625792689, "run-123", null, "1", TEST_AUDIT_STAMP);
    SystemMetadata metadata2 =
        AspectGenerationUtils.createSystemMetadata(
            1635792689, "run-456", null, "2", TEST_AUDIT_STAMP);
    SystemMetadata expectedMetadata2 =
        AspectGenerationUtils.createSystemMetadata(
            1635792689, "run-456", "run-123", "2", TEST_AUDIT_STAMP);

    List<ChangeItemImpl> items =
        List.of(
            ChangeItemImpl.builder()
                .urn(entityUrn)
                .aspectName(aspectName)
                .recordTemplate(writeAspect1)
                .auditStamp(TEST_AUDIT_STAMP)
                .systemMetadata(metadata1)
                .build(opContext.getAspectRetriever()));
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(items)
            .build(opContext),
        true,
        true);

    // Validate retrieval of CorpUserInfo Aspect #1
    RecordTemplate readAspect1 =
        _entityServiceImpl.getLatestAspect(opContext, entityUrn, aspectName);
    assertTrue(DataTemplateUtil.areEqual(writeAspect1, readAspect1));

    if (!cdcModeChangeLog) {

      ArgumentCaptor<MetadataChangeLog> mclCaptor =
          ArgumentCaptor.forClass(MetadataChangeLog.class);
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.eq(
                  opContext
                      .getEntityRegistry()
                      .getEntitySpec("corpUser")
                      .getAspectSpec("corpUserInfo")),
              mclCaptor.capture());
      MetadataChangeLog mcl = mclCaptor.getValue();
      assertEquals(mcl.getEntityType(), "corpuser");
      assertNull(mcl.getPreviousAspectValue());
      assertNull(mcl.getPreviousSystemMetadata());
      assertEquals(mcl.getChangeType(), ChangeType.UPSERT);

      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.eq(
                  opContext
                      .getEntityRegistry()
                      .getEntitySpec("corpUser")
                      .getAspectSpec("corpUserKey")),
              Mockito.any());
    }

    verifyNoMoreInteractions(_mockProducer);

    reset(_mockProducer);

    // Ingest CorpUserInfo Aspect #2
    CorpUserInfo writeAspect2 = AspectGenerationUtils.createCorpUserInfo("email2@test.com");

    items =
        List.of(
            ChangeItemImpl.builder()
                .urn(entityUrn)
                .aspectName(aspectName)
                .recordTemplate(writeAspect2)
                .auditStamp(TEST_AUDIT_STAMP)
                .systemMetadata(metadata2)
                .build(opContext.getAspectRetriever()));
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(items)
            .build(opContext),
        true,
        true);

    // Validate retrieval of CorpUserInfo Aspect #2
    RecordTemplate readAspect2 =
        _entityServiceImpl.getLatestAspect(opContext, entityUrn, aspectName);
    EntityAspect readAspectDao1 =
        _aspectDao.getAspect(opContext, entityUrn.toString(), aspectName, 1);
    EntityAspect readAspectDao2 =
        _aspectDao.getAspect(opContext, entityUrn.toString(), aspectName, 0);

    assertTrue(DataTemplateUtil.areEqual(writeAspect2, readAspect2));
    SystemMetadataUtils.setNoOp(expectedMetadata2, false);
    assertTrue(
        DataTemplateUtil.areEqual(
            SystemMetadataUtils.parseSystemMetadata(readAspectDao2.getSystemMetadata()),
            expectedMetadata2),
        String.format(
            "Expected %s == %s",
            SystemMetadataUtils.parseSystemMetadata(readAspectDao2.getSystemMetadata()),
            expectedMetadata2));
    assertTrue(
        DataTemplateUtil.areEqual(
            SystemMetadataUtils.parseSystemMetadata(readAspectDao1.getSystemMetadata()), metadata1),
        String.format(
            "Expected %s == %s",
            SystemMetadataUtils.parseSystemMetadata(readAspectDao1.getSystemMetadata()),
            metadata1));

    if (!cdcModeChangeLog) {
      ArgumentCaptor<MetadataChangeLog> mclCaptor =
          ArgumentCaptor.forClass(MetadataChangeLog.class);
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.any(),
              mclCaptor.capture());
      MetadataChangeLog mcl = mclCaptor.getValue();
      assertEquals(mcl.getEntityType(), "corpuser");
      assertNotNull(mcl.getPreviousAspectValue());
      assertNotNull(mcl.getPreviousSystemMetadata());
      assertEquals(mcl.getChangeType(), ChangeType.UPSERT);
    }

    verifyNoMoreInteractions(_mockProducer);
  }

  @Test
  public void testIngestGetLatestEnvelopedAspect() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:test");

    // Ingest CorpUserInfo Aspect #1
    CorpUserInfo writeAspect1 = AspectGenerationUtils.createCorpUserInfo("email@test.com");
    String aspectName = AspectGenerationUtils.getAspectName(writeAspect1);

    SystemMetadata metadata1 =
        AspectGenerationUtils.createSystemMetadata(
            1625792689, "run-123", null, "1", TEST_AUDIT_STAMP);
    SystemMetadata metadata2 =
        AspectGenerationUtils.createSystemMetadata(
            1635792689, "run-456", null, "2", TEST_AUDIT_STAMP);
    SystemMetadata expectedMetadata2 =
        SystemMetadataUtils.setNoOp(
            AspectGenerationUtils.createSystemMetadata(
                1635792689, "run-456", "run-123", "2", TEST_AUDIT_STAMP),
            false);

    List<ChangeItemImpl> items =
        List.of(
            ChangeItemImpl.builder()
                .urn(entityUrn)
                .aspectName(aspectName)
                .recordTemplate(writeAspect1)
                .auditStamp(TEST_AUDIT_STAMP)
                .systemMetadata(metadata1)
                .build(opContext.getAspectRetriever()));
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(items)
            .build(opContext),
        true,
        true);

    // Validate retrieval of CorpUserInfo Aspect #1
    EnvelopedAspect readAspect1 =
        _entityServiceImpl.getLatestEnvelopedAspect(opContext, "corpuser", entityUrn, aspectName);
    assertTrue(
        DataTemplateUtil.areEqual(writeAspect1, new CorpUserInfo(readAspect1.getValue().data())));

    // Ingest CorpUserInfo Aspect #2
    CorpUserInfo writeAspect2 = AspectGenerationUtils.createCorpUserInfo("email2@test.com");

    items =
        List.of(
            ChangeItemImpl.builder()
                .urn(entityUrn)
                .aspectName(aspectName)
                .recordTemplate(writeAspect2)
                .systemMetadata(metadata2)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()));
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(items)
            .build(opContext),
        true,
        true);

    // Validate retrieval of CorpUserInfo Aspect #2
    EnvelopedAspect readAspect2 =
        _entityServiceImpl.getLatestEnvelopedAspect(opContext, "corpuser", entityUrn, aspectName);
    EntityAspect readAspectDao1 =
        _aspectDao.getAspect(opContext, entityUrn.toString(), aspectName, 1);
    EntityAspect readAspectDao2 =
        _aspectDao.getAspect(opContext, entityUrn.toString(), aspectName, 0);

    assertTrue(
        DataTemplateUtil.areEqual(writeAspect2, new CorpUserInfo(readAspect2.getValue().data())));
    assertTrue(
        DataTemplateUtil.areEqual(
            SystemMetadataUtils.parseSystemMetadata(readAspectDao2.getSystemMetadata()),
            expectedMetadata2),
        String.format(
            "Expected %s == %s",
            SystemMetadataUtils.parseSystemMetadata(readAspectDao2.getSystemMetadata()),
            expectedMetadata2));
    assertTrue(
        DataTemplateUtil.areEqual(
            SystemMetadataUtils.parseSystemMetadata(readAspectDao1.getSystemMetadata()), metadata1),
        String.format(
            "Expected %s == %s",
            SystemMetadataUtils.parseSystemMetadata(readAspectDao1.getSystemMetadata()),
            metadata1));

    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(2))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.eq(
                  opContext
                      .getEntityRegistry()
                      .getEntitySpec("corpUser")
                      .getAspectSpec("corpUserInfo")),
              Mockito.any());

      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.eq(
                  opContext
                      .getEntityRegistry()
                      .getEntitySpec("corpUser")
                      .getAspectSpec("corpUserKey")),
              Mockito.any());
    }

    verifyNoMoreInteractions(_mockProducer);
  }

  @Test
  public void testIngestSameAspect() throws AssertionError {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:testIngestSameAspect");

    // Ingest CorpUserInfo Aspect #1
    CorpUserInfo writeAspect1 = AspectGenerationUtils.createCorpUserInfo("email@test.com");
    String aspectName = AspectGenerationUtils.getAspectName(writeAspect1);

    SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata(1625792689, "run-123");
    SystemMetadata metadata2 = AspectGenerationUtils.createSystemMetadata(1625792689, "run-456");
    SystemMetadata expectedMetadata2 =
        AspectGenerationUtils.createSystemMetadata(
            1625792689, "run-456", "run-123", "1", TEST_AUDIT_STAMP);

    List<ChangeItemImpl> items =
        List.of(
            ChangeItemImpl.builder()
                .urn(entityUrn)
                .aspectName(aspectName)
                .recordTemplate(writeAspect1)
                .systemMetadata(metadata1)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()));
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(items)
            .build(opContext),
        true,
        true);

    // Validate retrieval of CorpUserInfo Aspect #1
    RecordTemplate readAspect1 =
        _entityServiceImpl.getLatestAspect(opContext, entityUrn, aspectName);
    assertTrue(DataTemplateUtil.areEqual(writeAspect1, readAspect1));

    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.eq(
                  opContext
                      .getEntityRegistry()
                      .getEntitySpec("corpUser")
                      .getAspectSpec("corpUserKey")),
              Mockito.any());

      ArgumentCaptor<MetadataChangeLog> mclCaptor =
          ArgumentCaptor.forClass(MetadataChangeLog.class);
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.eq(
                  opContext
                      .getEntityRegistry()
                      .getEntitySpec("corpUser")
                      .getAspectSpec("corpUserInfo")),
              mclCaptor.capture());
      MetadataChangeLog mcl = mclCaptor.getValue();
      assertEquals(mcl.getEntityType(), "corpuser");
      assertNull(mcl.getPreviousAspectValue());
      assertNull(mcl.getPreviousSystemMetadata());
      assertEquals(mcl.getChangeType(), ChangeType.UPSERT);
    }

    verifyNoMoreInteractions(_mockProducer);

    reset(_mockProducer);

    // Ingest CorpUserInfo Aspect #2
    CorpUserInfo writeAspect2 = AspectGenerationUtils.createCorpUserInfo("email@test.com");

    items =
        List.of(
            ChangeItemImpl.builder()
                .urn(entityUrn)
                .aspectName(aspectName)
                .recordTemplate(writeAspect2)
                .systemMetadata(metadata2)
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()));
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(items)
            .build(opContext),
        true,
        true);

    // Validate retrieval of CorpUserInfo Aspect #2
    RecordTemplate readAspect2 =
        _entityServiceImpl.getLatestAspect(opContext, entityUrn, aspectName);
    EntityAspect readAspectDao2 =
        _aspectDao.getAspect(opContext, entityUrn.toString(), aspectName, ASPECT_LATEST_VERSION);

    assertTrue(DataTemplateUtil.areEqual(writeAspect2, readAspect2));
    assertFalse(
        DataTemplateUtil.areEqual(
            SystemMetadataUtils.parseSystemMetadata(readAspectDao2.getSystemMetadata()),
            metadata2));
    assertFalse(
        DataTemplateUtil.areEqual(
            SystemMetadataUtils.parseSystemMetadata(readAspectDao2.getSystemMetadata()),
            metadata1));

    SystemMetadataUtils.setNoOp(expectedMetadata2, true);
    assertTrue(
        DataTemplateUtil.areEqual(
            SystemMetadataUtils.parseSystemMetadata(readAspectDao2.getSystemMetadata()),
            expectedMetadata2),
        String.format(
            "Expected %s == %s",
            SystemMetadataUtils.parseSystemMetadata(readAspectDao2.getSystemMetadata()),
            expectedMetadata2));

    if (!cdcModeChangeLog) {
      verify(_mockProducer, times(0))
          .produceMetadataChangeLog(
              any(OperationContext.class), Mockito.any(), Mockito.any(), Mockito.any());
    }

    verifyNoMoreInteractions(_mockProducer);
  }

  @Test
  public void testRetention() throws AssertionError {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:test1");

    String aspectName = AspectGenerationUtils.getAspectName(new CorpUserInfo());

    // Ingest CorpUserInfo Aspect
    CorpUserInfo writeAspect1 = AspectGenerationUtils.createCorpUserInfo("email@test.com");
    CorpUserInfo writeAspect1a = AspectGenerationUtils.createCorpUserInfo("email_a@test.com");
    CorpUserInfo writeAspect1b = AspectGenerationUtils.createCorpUserInfo("email_b@test.com");

    String aspectName2 = AspectGenerationUtils.getAspectName(new Status());
    // Ingest Status Aspect
    Status writeAspect2 = new Status().setRemoved(true);
    Status writeAspect2a = new Status().setRemoved(false);
    Status writeAspect2b = new Status().setRemoved(true);

    List<ChangeItemImpl> items =
        List.of(
            ChangeItemImpl.builder()
                .urn(entityUrn)
                .aspectName(aspectName)
                .recordTemplate(writeAspect1)
                .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(entityUrn)
                .aspectName(aspectName)
                .recordTemplate(writeAspect1a)
                .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(entityUrn)
                .aspectName(aspectName)
                .recordTemplate(writeAspect1b)
                .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(entityUrn)
                .aspectName(aspectName2)
                .recordTemplate(writeAspect2)
                .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(entityUrn)
                .aspectName(aspectName2)
                .recordTemplate(writeAspect2a)
                .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(entityUrn)
                .aspectName(aspectName2)
                .recordTemplate(writeAspect2b)
                .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()));

    items.forEach(
        item -> {
          _entityServiceImpl.ingestAspects(
              opContext,
              AspectsBatchImpl.builder()
                  .retrieverContext(opContext.getRetrieverContext())
                  .items(List.of(item))
                  .build(opContext),
              true,
              true);
        });

    assertEquals(_entityServiceImpl.getAspect(opContext, entityUrn, aspectName, 1), writeAspect1);
    assertEquals(_entityServiceImpl.getAspect(opContext, entityUrn, aspectName2, 1), writeAspect2);

    _retentionService.setRetention(
        opContext,
        null,
        null,
        new DataHubRetentionConfig()
            .setRetention(
                new Retention().setVersion(new VersionBasedRetention().setMaxVersions(2))));
    _retentionService.setRetention(
        opContext,
        "corpuser",
        "status",
        new DataHubRetentionConfig()
            .setRetention(
                new Retention().setVersion(new VersionBasedRetention().setMaxVersions(4))));

    // Ingest CorpUserInfo Aspect again
    CorpUserInfo writeAspect1c = AspectGenerationUtils.createCorpUserInfo("email_c@test.com");
    // Ingest Status Aspect again
    Status writeAspect2c = new Status().setRemoved(false);

    items =
        List.of(
            ChangeItemImpl.builder()
                .urn(entityUrn)
                .aspectName(aspectName)
                .recordTemplate(writeAspect1c)
                .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()),
            ChangeItemImpl.builder()
                .urn(entityUrn)
                .aspectName(aspectName2)
                .recordTemplate(writeAspect2c)
                .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                .auditStamp(TEST_AUDIT_STAMP)
                .build(opContext.getAspectRetriever()));
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(items)
            .build(opContext),
        true,
        true);

    assertNull(_entityServiceImpl.getAspect(opContext, entityUrn, aspectName, 1));
    assertEquals(_entityServiceImpl.getAspect(opContext, entityUrn, aspectName2, 1), writeAspect2);

    // Reset retention policies
    _retentionService.setRetention(
        opContext,
        null,
        null,
        new DataHubRetentionConfig()
            .setRetention(
                new Retention().setVersion(new VersionBasedRetention().setMaxVersions(1))));
    _retentionService.deleteRetention(opContext, "corpuser", "status");
    // Invoke batch apply
    _retentionService.batchApplyRetention(opContext, null, null);
    assertEquals(
        _entityServiceImpl
            .listLatestAspects(opContext, entityUrn.getEntityType(), aspectName, 0, 10)
            .getTotalCount(),
        1);
    assertEquals(
        _entityServiceImpl
            .listLatestAspects(opContext, entityUrn.getEntityType(), aspectName2, 0, 10)
            .getTotalCount(),
        1);
  }

  @Test
  public void testIngestAspectIfNotPresent() throws AssertionError {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:test1");

    String aspectName = AspectGenerationUtils.getAspectName(new CorpUserInfo());

    // Ingest CorpUserInfo Aspect
    CorpUserInfo writeAspect1 = AspectGenerationUtils.createCorpUserInfo("email@test.com");
    _entityServiceImpl.ingestAspectIfNotPresent(
        opContext,
        entityUrn,
        aspectName,
        writeAspect1,
        TEST_AUDIT_STAMP,
        AspectGenerationUtils.createSystemMetadata());
    CorpUserInfo writeAspect1a = AspectGenerationUtils.createCorpUserInfo("email_a@test.com");
    _entityServiceImpl.ingestAspectIfNotPresent(
        opContext,
        entityUrn,
        aspectName,
        writeAspect1a,
        TEST_AUDIT_STAMP,
        AspectGenerationUtils.createSystemMetadata());
    CorpUserInfo writeAspect1b = AspectGenerationUtils.createCorpUserInfo("email_b@test.com");
    _entityServiceImpl.ingestAspectIfNotPresent(
        opContext,
        entityUrn,
        aspectName,
        writeAspect1b,
        TEST_AUDIT_STAMP,
        AspectGenerationUtils.createSystemMetadata());

    String aspectName2 = AspectGenerationUtils.getAspectName(new Status());
    // Ingest Status Aspect
    Status writeAspect2 = new Status().setRemoved(true);
    _entityServiceImpl.ingestAspectIfNotPresent(
        opContext,
        entityUrn,
        aspectName2,
        writeAspect2,
        TEST_AUDIT_STAMP,
        AspectGenerationUtils.createSystemMetadata());
    Status writeAspect2a = new Status().setRemoved(false);
    _entityServiceImpl.ingestAspectIfNotPresent(
        opContext,
        entityUrn,
        aspectName2,
        writeAspect2a,
        TEST_AUDIT_STAMP,
        AspectGenerationUtils.createSystemMetadata());
    Status writeAspect2b = new Status().setRemoved(true);
    _entityServiceImpl.ingestAspectIfNotPresent(
        opContext,
        entityUrn,
        aspectName2,
        writeAspect2b,
        TEST_AUDIT_STAMP,
        AspectGenerationUtils.createSystemMetadata());

    assertEquals(_entityServiceImpl.getAspect(opContext, entityUrn, aspectName, 0), writeAspect1);
    assertEquals(_entityServiceImpl.getAspect(opContext, entityUrn, aspectName2, 0), writeAspect2);

    assertNull(_entityServiceImpl.getAspect(opContext, entityUrn, aspectName, 1));
    assertNull(_entityServiceImpl.getAspect(opContext, entityUrn, aspectName2, 1));

    assertEquals(
        _entityServiceImpl
            .listLatestAspects(opContext, entityUrn.getEntityType(), aspectName, 0, 10)
            .getTotalCount(),
        1);
    assertEquals(
        _entityServiceImpl
            .listLatestAspects(opContext, entityUrn.getEntityType(), aspectName2, 0, 10)
            .getTotalCount(),
        1);
  }

  /**
   * Equivalence for mocks fails when directly using the object as when converting from
   * RecordTemplate from JSON it reorders the fields. This simulates pulling the historical
   * SystemMetadata from the previous call.
   */
  protected <T extends RecordTemplate> T simulatePullFromDB(T aspect, Class<T> clazz)
      throws Exception {
    final ObjectMapper objectMapper = new ObjectMapper();
    objectMapper.setSerializationInclusion(JsonInclude.Include.NON_NULL);
    int maxSize =
        Integer.parseInt(
            System.getenv()
                .getOrDefault(INGESTION_MAX_SERIALIZED_STRING_LENGTH, MAX_JACKSON_STRING_SIZE));
    objectMapper
        .getFactory()
        .setStreamReadConstraints(StreamReadConstraints.builder().maxStringLength(maxSize).build());
    return RecordUtils.toRecordTemplate(clazz, RecordUtils.toJsonString(aspect));
  }

  @Test
  public void testRestoreIndices() throws Exception {
    if (this instanceof EbeanEntityServiceTest) {
      String urnStr = "urn:li:dataset:(urn:li:dataPlatform:looker,sample_dataset_unique,PROD)";
      Urn entityUrn = UrnUtils.getUrn(urnStr);
      List<Pair<String, RecordTemplate>> pairToIngest = new ArrayList<>();

      final UpstreamLineage upstreamLineage = AspectGenerationUtils.createUpstreamLineage();
      String aspectName1 = AspectGenerationUtils.getAspectName(upstreamLineage);
      pairToIngest.add(getAspectRecordPair(upstreamLineage, UpstreamLineage.class));

      SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata();

      _entityServiceImpl.ingestAspects(
          opContext, entityUrn, pairToIngest, TEST_AUDIT_STAMP, metadata1);

      clearInvocations(_mockProducer);

      RestoreIndicesArgs args = new RestoreIndicesArgs();
      args.aspectName(UPSTREAM_LINEAGE_ASPECT_NAME);
      args.batchSize(1);
      args.start(0);
      args.batchDelayMs(1L);
      args.numThreads(1);
      args.urn(urnStr);
      _entityServiceImpl.restoreIndices(opContext, args, obj -> {});

      ArgumentCaptor<MetadataChangeLog> mclCaptor =
          ArgumentCaptor.forClass(MetadataChangeLog.class);
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              Mockito.any(),
              mclCaptor.capture());
      MetadataChangeLog mcl = mclCaptor.getValue();
      assertEquals(mcl.getEntityType(), "dataset");
      assertNull(mcl.getPreviousAspectValue());
      assertNull(mcl.getPreviousSystemMetadata());
      assertEquals(mcl.getChangeType(), ChangeType.RESTATE);
      assertEquals(mcl.getSystemMetadata().getProperties().get(FORCE_INDEXING_KEY), "true");
    }
  }

  @Test
  public void testValidateUrn() throws Exception {
    // Valid URN
    Urn validTestUrn = new Urn("li", "corpuser", new TupleKey("testKey"));
    ValidationApiUtils.validateUrn(opContext.getEntityRegistry(), validTestUrn);

    // URN with trailing whitespace
    Urn testUrnWithTrailingWhitespace = new Urn("li", "corpuser", new TupleKey("testKey   "));
    try {
      ValidationApiUtils.validateUrn(opContext.getEntityRegistry(), testUrnWithTrailingWhitespace);
      Assert.fail("Should have raised IllegalArgumentException for URN with trailing whitespace");
    } catch (IllegalArgumentException e) {
      assertEquals(
          e.getMessage(), "Error: cannot provide an URN with leading or trailing whitespace");
    }

    // Urn purely too long
    String stringTooLong = "a".repeat(510);

    Urn testUrnTooLong = new Urn("li", "corpuser", new TupleKey(stringTooLong));
    try {
      ValidationApiUtils.validateUrn(opContext.getEntityRegistry(), testUrnTooLong);
      Assert.fail("Should have raised IllegalArgumentException for URN too long");
    } catch (IllegalArgumentException e) {
      assertEquals(
          e.getMessage(), "Error: cannot provide an URN longer than 512 bytes (when URL encoded)");
    }

    // Urn too long when URL encoded
    StringBuilder buildStringTooLongWhenEncoded = new StringBuilder();
    StringBuilder buildStringSameLengthWhenEncoded = new StringBuilder();
    for (int i = 0; i < 200; i++) {
      buildStringTooLongWhenEncoded.append('>');
      buildStringSameLengthWhenEncoded.append('a');
    }
    Urn testUrnTooLongWhenEncoded =
        new Urn("li", "corpUser", new TupleKey(buildStringTooLongWhenEncoded.toString()));
    Urn testUrnSameLengthWhenEncoded =
        new Urn("li", "corpUser", new TupleKey(buildStringSameLengthWhenEncoded.toString()));
    // Same length when encoded should be allowed, the encoded one should not be
    ValidationApiUtils.validateUrn(opContext.getEntityRegistry(), testUrnSameLengthWhenEncoded);
    try {
      ValidationApiUtils.validateUrn(opContext.getEntityRegistry(), testUrnTooLongWhenEncoded);
      Assert.fail("Should have raised IllegalArgumentException for URN too long");
    } catch (IllegalArgumentException e) {
      assertEquals(
          e.getMessage(), "Error: cannot provide an URN longer than 512 bytes (when URL encoded)");
    }

    // Urn containing disallowed character
    Urn testUrnSpecialCharValid = new Urn("li", "corpUser", new TupleKey("bob␇"));
    Urn testUrnSpecialCharInvalid = new Urn("li", "corpUser", new TupleKey("bob␟"));
    ValidationApiUtils.validateUrn(opContext.getEntityRegistry(), testUrnSpecialCharValid);
    try {
      ValidationApiUtils.validateUrn(opContext.getEntityRegistry(), testUrnSpecialCharInvalid);
      Assert.fail(
          "Should have raised IllegalArgumentException for URN containing the illegal char");
    } catch (IllegalArgumentException e) {
      assertEquals(e.getMessage(), "Error: URN cannot contain ␟ character");
    }

    Urn urnWithMismatchedParens = new Urn("li", "corpuser", new TupleKey("test(Key"));
    try {
      ValidationApiUtils.validateUrn(opContext.getEntityRegistry(), urnWithMismatchedParens);
      Assert.fail("Should have raised IllegalArgumentException for URN with mismatched parens");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains("[test(Key]"));
    }

    Urn invalidType = new Urn("li", "fakeMadeUpType", new TupleKey("testKey"));
    try {
      ValidationApiUtils.validateUrn(opContext.getEntityRegistry(), invalidType);
      Assert.fail(
          "Should have raised IllegalArgumentException for URN with non-existent entity type");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains("Failed to find entity with name fakeMadeUpType"));
    }

    Urn validFabricType =
        new Urn("li", "dataset", new TupleKey("urn:li:dataPlatform:foo", "bar", "PROD"));
    ValidationApiUtils.validateUrn(opContext.getEntityRegistry(), validFabricType);

    Urn invalidFabricType =
        new Urn("li", "dataset", new TupleKey("urn:li:dataPlatform:foo", "bar", "prod"));
    try {
      ValidationApiUtils.validateUrn(opContext.getEntityRegistry(), invalidFabricType);
      Assert.fail("Should have raised IllegalArgumentException for URN with invalid fabric type");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains(invalidFabricType.toString()));
    }

    Urn urnEndingInComma =
        new Urn("li", "dataset", new TupleKey("urn:li:dataPlatform:foo", "bar", "PROD", ""));
    try {
      ValidationApiUtils.validateUrn(opContext.getEntityRegistry(), urnEndingInComma);
      Assert.fail("Should have raised IllegalArgumentException for URN ending in comma");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage().contains(urnEndingInComma.toString()));
    }
  }

  @Test
  public void testUIPreProcessedProposal() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:foo,bar,PROD)");
    EditableDatasetProperties datasetProperties = new EditableDatasetProperties();
    datasetProperties.setDescription("Foo Bar");
    MetadataChangeProposal gmce = new MetadataChangeProposal();
    gmce.setEntityUrn(entityUrn);
    gmce.setChangeType(ChangeType.UPSERT);
    gmce.setEntityType("dataset");
    gmce.setAspectName("editableDatasetProperties");
    SystemMetadata systemMetadata = new SystemMetadata();
    StringMap properties = new StringMap();
    properties.put(APP_SOURCE, UI_SOURCE);
    systemMetadata.setProperties(properties);
    gmce.setSystemMetadata(systemMetadata);
    JacksonDataTemplateCodec dataTemplateCodec = new JacksonDataTemplateCodec();
    byte[] datasetPropertiesSerialized = dataTemplateCodec.dataTemplateToBytes(datasetProperties);
    GenericAspect genericAspect = new GenericAspect();
    genericAspect.setValue(ByteString.unsafeWrap(datasetPropertiesSerialized));
    genericAspect.setContentType("application/json");
    gmce.setAspect(genericAspect);
    _entityServiceImpl.ingestProposal(opContext, gmce, TEST_AUDIT_STAMP, false);

    if (!cdcModeChangeLog) { // TODO: This needs an additional check to make sure preprocess was
      // called even though mcl was not produced.
      ArgumentCaptor<MetadataChangeLog> captor = ArgumentCaptor.forClass(MetadataChangeLog.class);
      ArgumentCaptor<AspectSpec> aspectSpecCaptor = ArgumentCaptor.forClass(AspectSpec.class);
      verify(_mockProducer, times(4))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(entityUrn),
              aspectSpecCaptor.capture(),
              captor.capture());
      assertEquals(
          captor.getValue().getSystemMetadata().getProperties().get(APP_SOURCE), UI_SOURCE);
      assertEquals(
          aspectSpecCaptor.getAllValues().stream()
              .map(AspectSpec::getName)
              .collect(Collectors.toSet()),
          Set.of(
              "browsePathsV2",
              "editableDatasetProperties",
              // "browsePaths",
              "dataPlatformInstance",
              "datasetKey"));
    }
    ArgumentCaptor<MetadataChangeLog> mceCaptor = ArgumentCaptor.forClass(MetadataChangeLog.class);
    verify(_mockUpdateIndicesService, times(4))
        .handleChangeEvent(eq(opContext), mceCaptor.capture());
    assertEquals(
        mceCaptor.getValue().getSystemMetadata().getProperties().get(APP_SOURCE), UI_SOURCE);
    assertEquals(mceCaptor.getValue().getEntityUrn(), entityUrn);
  }

  @Test
  public void testSyncHeaderPreProcessedProposal() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:foo,bar,PROD)");
    EditableDatasetProperties datasetProperties = new EditableDatasetProperties();
    datasetProperties.setDescription("Foo Bar");
    MetadataChangeProposal gmce = new MetadataChangeProposal();
    gmce.setEntityUrn(entityUrn);
    gmce.setChangeType(ChangeType.UPSERT);
    gmce.setEntityType("dataset");
    gmce.setAspectName("editableDatasetProperties");

    JacksonDataTemplateCodec dataTemplateCodec = new JacksonDataTemplateCodec();
    byte[] datasetPropertiesSerialized = dataTemplateCodec.dataTemplateToBytes(datasetProperties);
    GenericAspect genericAspect = new GenericAspect();
    genericAspect.setValue(ByteString.unsafeWrap(datasetPropertiesSerialized));
    genericAspect.setContentType("application/json");
    gmce.setAspect(genericAspect);

    // verify with sync header
    StringMap headers = new StringMap();
    headers.put(SYNC_INDEX_UPDATE_HEADER_NAME, "true");
    gmce.setHeaders(headers);

    ArgumentCaptor<MetadataChangeLog> mceCaptor = ArgumentCaptor.forClass(MetadataChangeLog.class);
    _entityServiceImpl.ingestProposal(opContext, gmce, TEST_AUDIT_STAMP, false);

    verify(_mockUpdateIndicesService, times(1))
        .handleChangeEvent(eq(opContext), mceCaptor.capture());
    assertTrue(
        mceCaptor
            .getValue()
            .getHeaders()
            .get(SYNC_INDEX_UPDATE_HEADER_NAME)
            .equalsIgnoreCase("true"));
    assertEquals(mceCaptor.getValue().getEntityUrn(), entityUrn);
  }

  @Test
  public void testWithoutSyncHeaderOrUISourcePreProcessedProposal() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:foo,bar,PROD)");
    EditableDatasetProperties datasetProperties = new EditableDatasetProperties();
    datasetProperties.setDescription("Foo Bar");
    MetadataChangeProposal gmce = new MetadataChangeProposal();
    gmce.setEntityUrn(entityUrn);
    gmce.setChangeType(ChangeType.UPSERT);
    gmce.setEntityType("dataset");
    gmce.setAspectName("editableDatasetProperties");

    JacksonDataTemplateCodec dataTemplateCodec = new JacksonDataTemplateCodec();
    byte[] datasetPropertiesSerialized = dataTemplateCodec.dataTemplateToBytes(datasetProperties);
    GenericAspect genericAspect = new GenericAspect();
    genericAspect.setValue(ByteString.unsafeWrap(datasetPropertiesSerialized));
    genericAspect.setContentType("application/json");
    gmce.setAspect(genericAspect);

    ArgumentCaptor<MetadataChangeLog> mceCaptor = ArgumentCaptor.forClass(MetadataChangeLog.class);
    _entityServiceImpl.ingestProposal(opContext, gmce, TEST_AUDIT_STAMP, false);

    verify(_mockUpdateIndicesService, never()).handleChangeEvent(any(), any());
  }

  @Test
  public void testWithNullUpdateIndicesServicePreProcessedProposal() throws Exception {
    _entityServiceImpl.setUpdateIndicesService(
        null); // this should cause skipping of the sync index update
    Urn entityUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:foo,bar,PROD)");
    EditableDatasetProperties datasetProperties = new EditableDatasetProperties();
    datasetProperties.setDescription("Foo Bar");
    MetadataChangeProposal gmce = new MetadataChangeProposal();
    gmce.setEntityUrn(entityUrn);
    gmce.setChangeType(ChangeType.UPSERT);
    gmce.setEntityType("dataset");
    gmce.setAspectName("editableDatasetProperties");

    StringMap headers = new StringMap();
    headers.put(SYNC_INDEX_UPDATE_HEADER_NAME, "true");
    gmce.setHeaders(headers);

    JacksonDataTemplateCodec dataTemplateCodec = new JacksonDataTemplateCodec();
    byte[] datasetPropertiesSerialized = dataTemplateCodec.dataTemplateToBytes(datasetProperties);
    GenericAspect genericAspect = new GenericAspect();
    genericAspect.setValue(ByteString.unsafeWrap(datasetPropertiesSerialized));
    genericAspect.setContentType("application/json");
    gmce.setAspect(genericAspect);

    ArgumentCaptor<MetadataChangeLog> mceCaptor = ArgumentCaptor.forClass(MetadataChangeLog.class);
    _entityServiceImpl.ingestProposal(opContext, gmce, TEST_AUDIT_STAMP, false);

    verify(_mockUpdateIndicesService, never()).handleChangeEvent(any(), any());
  }

  @Test
  public void testPreprocessEventInvalidatesEntityGraphCacheOnUiSource() {
    EntityGraphCache mockEntityGraphCache = mock(EntityGraphCache.class);
    OperationContext testOpContext = mock(OperationContext.class);
    when(testOpContext.getEntityGraphCache()).thenReturn(mockEntityGraphCache);

    Urn entityUrn = UrnUtils.getUrn("urn:li:domain:test");
    MetadataChangeLog mcl = new MetadataChangeLog();
    mcl.setEntityUrn(entityUrn);
    mcl.setEntityType("domain");
    mcl.setAspectName("domainProperties");
    mcl.setChangeType(ChangeType.UPSERT);
    SystemMetadata systemMetadata = new SystemMetadata();
    StringMap properties = new StringMap();
    properties.put(APP_SOURCE, UI_SOURCE);
    systemMetadata.setProperties(properties);
    mcl.setSystemMetadata(systemMetadata);

    assertTrue(_entityServiceImpl.preprocessEvent(testOpContext, mcl));
    verify(_mockUpdateIndicesService).handleChangeEvent(eq(testOpContext), eq(mcl));
    verify(mockEntityGraphCache).invalidateOnSyncBatch(any());
  }

  @Test
  public void testPreprocessEventSkipsEntityGraphCacheWithoutUiOrSyncHeader() {
    EntityGraphCache mockEntityGraphCache = mock(EntityGraphCache.class);
    OperationContext testOpContext = mock(OperationContext.class);
    when(testOpContext.getEntityGraphCache()).thenReturn(mockEntityGraphCache);

    Urn entityUrn = UrnUtils.getUrn("urn:li:domain:test");
    MetadataChangeLog mcl = new MetadataChangeLog();
    mcl.setEntityUrn(entityUrn);
    mcl.setEntityType("domain");
    mcl.setAspectName("domainProperties");

    assertFalse(_entityServiceImpl.preprocessEvent(testOpContext, mcl));
    verify(_mockUpdateIndicesService, never()).handleChangeEvent(any(), any());
    verify(mockEntityGraphCache, never()).invalidateOnSyncBatch(any());
  }

  @Test
  public void testStructuredPropertyIngestProposal() throws Exception {
    String urnStr = "urn:li:dataset:(urn:li:dataPlatform:looker,sample_dataset_unique,PROD)";
    Urn entityUrn = UrnUtils.getUrn(urnStr);

    // Ingest one structured property definition
    String definitionAspectName = "propertyDefinition";
    Urn firstPropertyUrn = UrnUtils.getUrn("urn:li:structuredProperty:firstStructuredProperty");
    MetadataChangeProposal gmce = new MetadataChangeProposal();
    gmce.setEntityUrn(firstPropertyUrn);
    gmce.setChangeType(ChangeType.UPSERT);
    gmce.setEntityType("structuredProperty");
    gmce.setAspectName(definitionAspectName);
    StructuredPropertyDefinition structuredPropertyDefinition =
        new StructuredPropertyDefinition()
            .setQualifiedName("firstStructuredProperty")
            .setValueType(Urn.createFromString(DATA_TYPE_URN_PREFIX + "string"))
            .setEntityTypes(new UrnArray(Urn.createFromString(ENTITY_TYPE_URN_PREFIX + "dataset")));
    JacksonDataTemplateCodec dataTemplateCodec = new JacksonDataTemplateCodec();
    byte[] definitionSerialized =
        dataTemplateCodec.dataTemplateToBytes(structuredPropertyDefinition);
    GenericAspect genericAspect = new GenericAspect();
    genericAspect.setValue(ByteString.unsafeWrap(definitionSerialized));
    genericAspect.setContentType("application/json");
    gmce.setAspect(genericAspect);
    _entityServiceImpl.ingestProposal(opContext, gmce, TEST_AUDIT_STAMP, false);

    if (!cdcModeChangeLog) {
      ArgumentCaptor<MetadataChangeLog> captor = ArgumentCaptor.forClass(MetadataChangeLog.class);
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(firstPropertyUrn),
              Mockito.eq(structuredPropertiesDefinitionAspect),
              captor.capture());
    }
    assertEquals(
        _entityServiceImpl.getAspect(opContext, firstPropertyUrn, definitionAspectName, 0),
        structuredPropertyDefinition);

    Urn secondPropertyUrn = UrnUtils.getUrn("urn:li:structuredProperty:secondStructuredProperty");
    assertNull(_entityServiceImpl.getAspect(opContext, secondPropertyUrn, definitionAspectName, 0));
    assertEquals(
        _entityServiceImpl.getAspect(opContext, firstPropertyUrn, definitionAspectName, 0),
        structuredPropertyDefinition);

    Set<StructuredPropertyDefinition> defs;
    try (Stream<EntityAspect> stream =
        _aspectDao.streamAspects(
            STRUCTURED_PROPERTY_ENTITY_NAME, STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)) {
      defs =
          stream
              .map(
                  entityAspect ->
                      EntityUtils.toSystemAspect(
                              opContext, opContext.getRetrieverContext(), entityAspect)
                          .get()
                          .getAspect(StructuredPropertyDefinition.class))
              .collect(Collectors.toSet());
    }

    assertEquals(defs.size(), 1);
    assertEquals(defs, Set.of(structuredPropertyDefinition));

    SystemEntityClient mockSystemEntityClient = Mockito.mock(SystemEntityClient.class);
    Mockito.when(
            mockSystemEntityClient.getLatestAspectObject(
                any(OperationContext.class),
                eq(firstPropertyUrn),
                eq("propertyDefinition"),
                anyBoolean()))
        .thenReturn(new com.linkedin.entity.Aspect(structuredPropertyDefinition.data()));

    // Add a value for that property
    PrimitivePropertyValueArray propertyValues = new PrimitivePropertyValueArray();
    propertyValues.add(PrimitivePropertyValue.create("hello"));
    StructuredPropertyValueAssignment assignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(firstPropertyUrn)
            .setValues(propertyValues);
    StructuredProperties structuredProperties =
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(assignment));
    MetadataChangeProposal asgnMce = new MetadataChangeProposal();
    asgnMce.setEntityUrn(entityUrn);
    asgnMce.setChangeType(ChangeType.UPSERT);
    asgnMce.setEntityType("dataset");
    asgnMce.setAspectName("structuredProperties");
    JacksonDataTemplateCodec asgnTemplateCodec = new JacksonDataTemplateCodec();
    byte[] asgnSerialized = asgnTemplateCodec.dataTemplateToBytes(structuredProperties);
    GenericAspect asgnGenericAspect = new GenericAspect();
    asgnGenericAspect.setValue(ByteString.unsafeWrap(asgnSerialized));
    asgnGenericAspect.setContentType("application/json");
    asgnMce.setAspect(asgnGenericAspect);
    _entityServiceImpl.ingestProposal(opContext, asgnMce, TEST_AUDIT_STAMP, false);
    assertEquals(
        _entityServiceImpl.getAspect(opContext, entityUrn, "structuredProperties", 0),
        structuredProperties);

    // Ingest second structured property definition
    MetadataChangeProposal gmce2 = new MetadataChangeProposal();
    gmce2.setEntityUrn(secondPropertyUrn);
    gmce2.setChangeType(ChangeType.UPSERT);
    gmce2.setEntityType("structuredProperty");
    gmce2.setAspectName(definitionAspectName);
    StructuredPropertyDefinition secondDefinition =
        new StructuredPropertyDefinition()
            .setQualifiedName("secondStructuredProperty")
            .setValueType(Urn.createFromString(DATA_TYPE_URN_PREFIX + "number"))
            .setEntityTypes(new UrnArray(Urn.createFromString(ENTITY_TYPE_URN_PREFIX + "dataset")));
    JacksonDataTemplateCodec secondDataTemplate = new JacksonDataTemplateCodec();
    byte[] secondDefinitionSerialized = secondDataTemplate.dataTemplateToBytes(secondDefinition);
    GenericAspect secondGenericAspect = new GenericAspect();
    secondGenericAspect.setValue(ByteString.unsafeWrap(secondDefinitionSerialized));
    secondGenericAspect.setContentType("application/json");
    gmce2.setAspect(secondGenericAspect);
    _entityServiceImpl.ingestProposal(opContext, gmce2, TEST_AUDIT_STAMP, false);
    if (!cdcModeChangeLog) {

      ArgumentCaptor<MetadataChangeLog> secondCaptor =
          ArgumentCaptor.forClass(MetadataChangeLog.class);
      verify(_mockProducer, times(1))
          .produceMetadataChangeLog(
              any(OperationContext.class),
              Mockito.eq(secondPropertyUrn),
              Mockito.eq(structuredPropertiesDefinitionAspect),
              secondCaptor.capture());
    }
    assertEquals(
        _entityServiceImpl.getAspect(opContext, firstPropertyUrn, definitionAspectName, 0),
        structuredPropertyDefinition);
    assertEquals(
        _entityServiceImpl.getAspect(opContext, secondPropertyUrn, definitionAspectName, 0),
        secondDefinition);
    try (Stream<EntityAspect> stream =
        _aspectDao.streamAspects(
            STRUCTURED_PROPERTY_ENTITY_NAME, STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)) {
      defs =
          stream
              .map(
                  entityAspect ->
                      EntityUtils.toSystemAspect(
                              opContext, opContext.getRetrieverContext(), entityAspect)
                          .get()
                          .getAspect(StructuredPropertyDefinition.class))
              .collect(Collectors.toSet());
    }

    assertEquals(defs.size(), 2);
    assertEquals(defs, Set.of(secondDefinition, structuredPropertyDefinition));

    Mockito.when(
            mockSystemEntityClient.getLatestAspectObject(
                any(OperationContext.class),
                eq(secondPropertyUrn),
                eq("propertyDefinition"),
                anyBoolean()))
        .thenReturn(new com.linkedin.entity.Aspect(secondDefinition.data()));

    // Get existing value for first structured property
    assertEquals(
        _entityServiceImpl.getAspect(opContext, entityUrn, "structuredProperties", 0),
        structuredProperties);

    // Add a value for second property
    propertyValues = new PrimitivePropertyValueArray();
    propertyValues.add(PrimitivePropertyValue.create(15.0));
    StructuredPropertyValueAssignment secondAssignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(secondPropertyUrn)
            .setValues(propertyValues);
    StructuredProperties secondPropertyArr =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(assignment, secondAssignment));
    MetadataChangeProposal asgn2Mce = new MetadataChangeProposal();
    asgn2Mce.setEntityUrn(entityUrn);
    asgn2Mce.setChangeType(ChangeType.UPSERT);
    asgn2Mce.setEntityType("dataset");
    asgn2Mce.setAspectName("structuredProperties");
    JacksonDataTemplateCodec asgnTemplateCodec2 = new JacksonDataTemplateCodec();
    byte[] asgnSerialized2 = asgnTemplateCodec2.dataTemplateToBytes(secondPropertyArr);
    GenericAspect asgnGenericAspect2 = new GenericAspect();
    asgnGenericAspect2.setValue(ByteString.unsafeWrap(asgnSerialized2));
    asgnGenericAspect2.setContentType("application/json");
    asgn2Mce.setAspect(asgnGenericAspect2);
    _entityServiceImpl.ingestProposal(opContext, asgn2Mce, TEST_AUDIT_STAMP, false);
    StructuredProperties expectedProperties =
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(assignment, secondAssignment));
    assertEquals(
        _entityServiceImpl.getAspect(opContext, entityUrn, "structuredProperties", 0),
        expectedProperties);

    if (cdcModeChangeLog) {
      verifyNoMoreInteractions(_mockProducer);
    }
  }

  @Test
  public void testCreateChangeTypeProposal() {
    Urn user1 = UrnUtils.getUrn("urn:li:corpuser:test1");
    Urn user2 = UrnUtils.getUrn("urn:li:corpuser:test2");
    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:looker,testCreateChangeTypeProposal,PROD)");

    MetadataChangeProposal initialCreateProposal = new MetadataChangeProposal();
    initialCreateProposal.setEntityUrn(entityUrn);
    initialCreateProposal.setChangeType(ChangeType.CREATE);
    initialCreateProposal.setEntityType(entityUrn.getEntityType());
    initialCreateProposal.setAspectName(OWNERSHIP_ASPECT_NAME);
    initialCreateProposal.setAspect(
        GenericRecordUtils.serializeAspect(
            new Ownership()
                .setOwners(
                    new OwnerArray(
                        new Owner()
                            .setOwner(user1)
                            .setType(OwnershipType.CUSTOM)
                            .setTypeUrn(DEFAULT_OWNERSHIP_TYPE_URN)))));

    MetadataChangeProposal secondCreateProposal = new MetadataChangeProposal();
    secondCreateProposal.setEntityUrn(entityUrn);
    secondCreateProposal.setChangeType(ChangeType.CREATE);
    secondCreateProposal.setEntityType(entityUrn.getEntityType());
    secondCreateProposal.setAspectName(OWNERSHIP_ASPECT_NAME);
    secondCreateProposal.setAspect(
        GenericRecordUtils.serializeAspect(
            new Ownership()
                .setOwners(
                    new OwnerArray(
                        new Owner()
                            .setOwner(user2)
                            .setType(OwnershipType.CUSTOM)
                            .setTypeUrn(DEFAULT_OWNERSHIP_TYPE_URN)))));

    _entityServiceImpl.ingestProposal(opContext, initialCreateProposal, TEST_AUDIT_STAMP, false);

    // create when entity exists should be denied
    assertThrows(
        ValidationException.class,
        () ->
            _entityServiceImpl.ingestProposal(
                userContext, secondCreateProposal, TEST_AUDIT_STAMP, false));
  }

  @Test
  public void testExists() throws Exception {
    Urn existentUrn = UrnUtils.getUrn("urn:li:corpuser:exists");
    Urn softDeletedUrn = UrnUtils.getUrn("urn:li:corpuser:softDeleted");
    Urn nonExistentUrn = UrnUtils.getUrn("urn:li:corpuser:nonExistent");
    Urn noStatusUrn = UrnUtils.getUrn("urn:li:corpuser:noStatus");

    List<Pair<String, RecordTemplate>> pairToIngest = new ArrayList<>();
    SystemMetadata metadata = AspectGenerationUtils.createSystemMetadata();

    // to ensure existence
    CorpUserInfo userInfoAspect = AspectGenerationUtils.createCorpUserInfo("email@test.com");
    pairToIngest.add(getAspectRecordPair(userInfoAspect, CorpUserInfo.class));

    _entityServiceImpl.ingestAspects(
        opContext, noStatusUrn, pairToIngest, TEST_AUDIT_STAMP, metadata);

    Status statusExistsAspect = new Status().setRemoved(false);
    pairToIngest.add(getAspectRecordPair(statusExistsAspect, Status.class));

    _entityServiceImpl.ingestAspects(
        opContext, existentUrn, pairToIngest, TEST_AUDIT_STAMP, metadata);

    Status statusRemovedAspect = new Status().setRemoved(true);
    pairToIngest.set(1, getAspectRecordPair(statusRemovedAspect, Status.class));

    _entityServiceImpl.ingestAspects(
        opContext, softDeletedUrn, pairToIngest, TEST_AUDIT_STAMP, metadata);

    Set<Urn> inputUrns = Set.of(existentUrn, softDeletedUrn, nonExistentUrn, noStatusUrn);
    assertEquals(
        _entityServiceImpl.exists(opContext, inputUrns, false), Set.of(existentUrn, noStatusUrn));
    assertEquals(
        _entityServiceImpl.exists(opContext, inputUrns, true),
        Set.of(existentUrn, noStatusUrn, softDeletedUrn));
  }

  @Test
  public void testBatchCollapse() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:testBatchCollapse");
    SystemMetadata systemMetadata = AspectGenerationUtils.createSystemMetadata();
    ChangeItemImpl item1 =
        ChangeItemImpl.builder()
            .urn(entityUrn)
            .aspectName(STATUS_ASPECT_NAME)
            .recordTemplate(new Status().setRemoved(true))
            .systemMetadata(systemMetadata.copy())
            .auditStamp(TEST_AUDIT_STAMP)
            .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null));
    ChangeItemImpl item2 =
        ChangeItemImpl.builder()
            .urn(entityUrn)
            .aspectName(STATUS_ASPECT_NAME)
            .recordTemplate(new Status().setRemoved(false))
            .systemMetadata(systemMetadata.copy())
            .auditStamp(TEST_AUDIT_STAMP)
            .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null));
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(List.of(item1, item2))
            .build(opContext),
        false,
        true);

    // List aspects urns
    ListUrnsResult batch = _entityServiceImpl.listUrns(opContext, entityUrn.getEntityType(), 0, 2);

    assertEquals(batch.getStart().intValue(), 0);
    assertEquals(batch.getCount().intValue(), 1);
    assertEquals(batch.getTotal().intValue(), 1);
    assertEquals(batch.getEntities().size(), 1);
    assertEquals(entityUrn.toString(), batch.getEntities().get(0).toString());

    EnvelopedAspect envelopedAspect =
        _entityServiceImpl.getLatestEnvelopedAspect(
            opContext, CORP_USER_ENTITY_NAME, entityUrn, STATUS_ASPECT_NAME);
    assertEquals(
        envelopedAspect.getSystemMetadata().getVersion(),
        "2",
        "Expected version 2 after collapsing the updates");
    assertEquals(
        envelopedAspect.getValue().toString(),
        "{removed=false}",
        "Expected 2nd item to be the latest");
  }

  @Test
  public void testBatchPatchWithTrailingNoOp() throws Exception {
    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,testBatchPatchWithTrailingNoOp,PROD)");
    TagUrn tag1 = TagUrn.createFromString("urn:li:tag:tag1");
    TagUrn tag2 = TagUrn.createFromString("urn:li:tag:tag2");
    TagUrn tagOther = TagUrn.createFromString("urn:li:tag:other");

    SystemMetadata systemMetadata = AspectGenerationUtils.createSystemMetadata();

    ChangeItemImpl initialAspectTag1 =
        ChangeItemImpl.builder()
            .urn(entityUrn)
            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
            .recordTemplate(
                new GlobalTags()
                    .setTags(new TagAssociationArray(new TagAssociation().setTag(tag1))))
            .systemMetadata(systemMetadata.copy())
            .auditStamp(TEST_AUDIT_STAMP)
            .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null));

    PatchItemImpl patchAdd2 =
        PatchItemImpl.builder()
            .urn(entityUrn)
            .entitySpec(_testEntityRegistry.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
            .aspectSpec(
                _testEntityRegistry
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(GLOBAL_TAGS_ASPECT_NAME))
            .patch(new GlobalTagsPatchBuilder().addTag(tag2, "test-context").getJsonPatch())
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(_testEntityRegistry);

    PatchItemImpl patchRemoveNonExistent =
        PatchItemImpl.builder()
            .urn(entityUrn)
            .entitySpec(_testEntityRegistry.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
            .aspectSpec(
                _testEntityRegistry
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(GLOBAL_TAGS_ASPECT_NAME))
            .patch(new GlobalTagsPatchBuilder().removeTag(tagOther).getJsonPatch())
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(_testEntityRegistry);

    // establish base entity
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(List.of(initialAspectTag1))
            .build(opContext),
        false,
        true);

    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(List.of(patchAdd2, patchRemoveNonExistent))
            .build(opContext),
        false,
        true);

    // List aspects urns
    ListUrnsResult batch = _entityServiceImpl.listUrns(opContext, entityUrn.getEntityType(), 0, 1);

    assertEquals(batch.getStart().intValue(), 0);
    assertEquals(batch.getCount().intValue(), 1);
    assertEquals(batch.getTotal().intValue(), 1);
    assertEquals(batch.getEntities().size(), 1);
    assertEquals(entityUrn.toString(), batch.getEntities().get(0).toString());

    EnvelopedAspect envelopedAspect =
        _entityServiceImpl.getLatestEnvelopedAspect(
            opContext, DATASET_ENTITY_NAME, entityUrn, GLOBAL_TAGS_ASPECT_NAME);
    assertEquals(
        envelopedAspect.getSystemMetadata().getVersion(),
        "2",
        "Expected version 3. 1 - Initial, + 1 add, 1 remove");
    assertEquals(
        new GlobalTags(envelopedAspect.getValue().data())
            .getTags().stream().map(TagAssociation::getTag).collect(Collectors.toSet()),
        Set.of(tag1, tag2),
        "Expected both tags");
  }

  @Test
  public void testBatchPatchAdd() throws Exception {
    Urn entityUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:snowflake,testBatchPatchAdd,PROD)");
    TagUrn tag1 = TagUrn.createFromString("urn:li:tag:tag1");
    TagUrn tag2 = TagUrn.createFromString("urn:li:tag:tag2");
    TagUrn tag3 = TagUrn.createFromString("urn:li:tag:tag3");

    SystemMetadata systemMetadata = AspectGenerationUtils.createSystemMetadata();

    ChangeItemImpl initialAspectTag1 =
        ChangeItemImpl.builder()
            .urn(entityUrn)
            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
            .recordTemplate(
                new GlobalTags()
                    .setTags(new TagAssociationArray(new TagAssociation().setTag(tag1))))
            .systemMetadata(systemMetadata.copy())
            .auditStamp(TEST_AUDIT_STAMP)
            .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null));

    PatchItemImpl patchAdd3 =
        PatchItemImpl.builder()
            .urn(entityUrn)
            .entitySpec(_testEntityRegistry.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
            .aspectSpec(
                _testEntityRegistry
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(GLOBAL_TAGS_ASPECT_NAME))
            .patch(new GlobalTagsPatchBuilder().addTag(tag3, "test-context").getJsonPatch())
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(_testEntityRegistry);

    PatchItemImpl patchAdd2 =
        PatchItemImpl.builder()
            .urn(entityUrn)
            .entitySpec(_testEntityRegistry.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
            .aspectSpec(
                _testEntityRegistry
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(GLOBAL_TAGS_ASPECT_NAME))
            .patch(new GlobalTagsPatchBuilder().addTag(tag2, "test-context").getJsonPatch())
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(_testEntityRegistry);

    PatchItemImpl patchAdd1 =
        PatchItemImpl.builder()
            .urn(entityUrn)
            .entitySpec(_testEntityRegistry.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
            .aspectSpec(
                _testEntityRegistry
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(GLOBAL_TAGS_ASPECT_NAME))
            .patch(new GlobalTagsPatchBuilder().addTag(tag1, "test-context").getJsonPatch())
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(_testEntityRegistry);

    // establish base entity
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(List.of(initialAspectTag1))
            .build(opContext),
        false,
        true);

    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(List.of(patchAdd3, patchAdd2, patchAdd1))
            .build(opContext),
        false,
        true);

    // List aspects urns
    ListUrnsResult batch = _entityServiceImpl.listUrns(opContext, entityUrn.getEntityType(), 0, 1);

    assertEquals(batch.getStart().intValue(), 0);
    assertEquals(batch.getCount().intValue(), 1);
    assertEquals(batch.getTotal().intValue(), 1);
    assertEquals(batch.getEntities().size(), 1);
    assertEquals(entityUrn.toString(), batch.getEntities().get(0).toString());

    EnvelopedAspect envelopedAspect =
        _entityServiceImpl.getLatestEnvelopedAspect(
            opContext, DATASET_ENTITY_NAME, entityUrn, GLOBAL_TAGS_ASPECT_NAME);
    assertEquals(envelopedAspect.getSystemMetadata().getVersion(), "4", "Expected version 4");
    assertEquals(
        new GlobalTags(envelopedAspect.getValue().data())
            .getTags().stream().map(TagAssociation::getTag).collect(Collectors.toSet()),
        Set.of(tag1, tag2, tag3),
        "Expected all tags");
  }

  @Test
  public void testBatchPatchAddDuplicate() throws Exception {
    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,testBatchPatchAddDuplicate,PROD)");
    List<TagAssociation> initialTags =
        List.of(
                TagUrn.createFromString("urn:li:tag:__default_large_table"),
                TagUrn.createFromString("urn:li:tag:__default_low_queries"),
                TagUrn.createFromString("urn:li:tag:__default_low_changes"),
                TagUrn.createFromString("urn:li:tag:!10TB+ tables"))
            .stream()
            .map(tag -> new TagAssociation().setTag(tag))
            .collect(Collectors.toList());
    TagUrn tag2 = TagUrn.createFromString("urn:li:tag:$ 1TB+");

    SystemMetadata systemMetadata = AspectGenerationUtils.createSystemMetadata();

    SystemMetadata patchSystemMetadata = new SystemMetadata();
    patchSystemMetadata.setLastObserved(systemMetadata.getLastObserved() + 1);
    patchSystemMetadata.setProperties(new StringMap(Map.of(APP_SOURCE, METADATA_TESTS_SOURCE)));

    ChangeItemImpl initialAspectTag1 =
        ChangeItemImpl.builder()
            .urn(entityUrn)
            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
            .recordTemplate(new GlobalTags().setTags(new TagAssociationArray(initialTags)))
            .systemMetadata(systemMetadata.copy())
            .auditStamp(TEST_AUDIT_STAMP)
            .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null));

    PatchItemImpl patchAdd2 =
        PatchItemImpl.builder()
            .urn(entityUrn)
            .entitySpec(_testEntityRegistry.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
            .aspectSpec(
                _testEntityRegistry
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(GLOBAL_TAGS_ASPECT_NAME))
            .patch(new GlobalTagsPatchBuilder().addTag(tag2, "test-context").getJsonPatch())
            .systemMetadata(patchSystemMetadata)
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(_testEntityRegistry);

    // establish base entity
    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(List.of(initialAspectTag1))
            .build(opContext),
        false,
        true);

    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(List.of(patchAdd2, patchAdd2)) // duplicate
            .build(opContext),
        false,
        true);

    // List aspects urns
    ListUrnsResult batch = _entityServiceImpl.listUrns(opContext, entityUrn.getEntityType(), 0, 1);

    assertEquals(batch.getStart().intValue(), 0);
    assertEquals(batch.getCount().intValue(), 1);
    assertEquals(batch.getTotal().intValue(), 1);
    assertEquals(batch.getEntities().size(), 1);
    assertEquals(entityUrn.toString(), batch.getEntities().get(0).toString());

    EnvelopedAspect envelopedAspect =
        _entityServiceImpl.getLatestEnvelopedAspect(
            opContext, DATASET_ENTITY_NAME, entityUrn, GLOBAL_TAGS_ASPECT_NAME);
    assertEquals(envelopedAspect.getSystemMetadata().getVersion(), "2", "Expected version 2");
    assertEquals(
        new GlobalTags(envelopedAspect.getValue().data())
            .getTags().stream().map(TagAssociation::getTag).collect(Collectors.toSet()),
        Stream.concat(initialTags.stream().map(TagAssociation::getTag), Stream.of(tag2))
            .collect(Collectors.toSet()),
        "Expected all tags");
  }

  @Test
  public void testPatchRemoveNonExistent() throws Exception {
    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,testPatchRemoveNonExistent,PROD)");
    TagUrn tag1 = TagUrn.createFromString("urn:li:tag:tag1");

    PatchItemImpl patchRemove =
        PatchItemImpl.builder()
            .urn(entityUrn)
            .entitySpec(_testEntityRegistry.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
            .aspectSpec(
                _testEntityRegistry
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(GLOBAL_TAGS_ASPECT_NAME))
            .patch(new GlobalTagsPatchBuilder().removeTag(tag1).getJsonPatch())
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(_testEntityRegistry);

    List<UpdateAspectResult> results =
        _entityServiceImpl.ingestAspects(
            opContext,
            AspectsBatchImpl.builder()
                .retrieverContext(opContext.getRetrieverContext())
                .items(List.of(patchRemove))
                .build(opContext),
            false,
            true);

    assertEquals(results.size(), 4, "Expected default aspects + empty globalTags");

    // List aspects urns
    ListUrnsResult batch = _entityServiceImpl.listUrns(opContext, entityUrn.getEntityType(), 0, 1);

    assertEquals(batch.getStart().intValue(), 0);
    assertEquals(batch.getCount().intValue(), 1);
    assertEquals(batch.getTotal().intValue(), 1);
    assertEquals(batch.getEntities().size(), 1);
    assertEquals(entityUrn.toString(), batch.getEntities().get(0).toString());

    EnvelopedAspect envelopedAspect =
        _entityServiceImpl.getLatestEnvelopedAspect(
            opContext, DATASET_ENTITY_NAME, entityUrn, GLOBAL_TAGS_ASPECT_NAME);
    assertEquals(envelopedAspect.getSystemMetadata().getVersion(), "1", "Expected version 4");
    assertEquals(
        new GlobalTags(envelopedAspect.getValue().data())
            .getTags().stream().map(TagAssociation::getTag).collect(Collectors.toSet()),
        Set.of(),
        "Expected empty tags");
  }

  @Test
  public void testPatchAddNonExistent() throws Exception {
    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,testPatchAddNonExistent,PROD)");
    TagUrn tag1 = TagUrn.createFromString("urn:li:tag:tag1");

    PatchItemImpl patchAdd =
        PatchItemImpl.builder()
            .urn(entityUrn)
            .entitySpec(_testEntityRegistry.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectName(GLOBAL_TAGS_ASPECT_NAME)
            .aspectSpec(
                _testEntityRegistry
                    .getEntitySpec(DATASET_ENTITY_NAME)
                    .getAspectSpec(GLOBAL_TAGS_ASPECT_NAME))
            .patch(new GlobalTagsPatchBuilder().addTag(tag1, "test-context").getJsonPatch())
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .build(_testEntityRegistry);

    List<UpdateAspectResult> results =
        _entityServiceImpl.ingestAspects(
            opContext,
            AspectsBatchImpl.builder()
                .retrieverContext(opContext.getRetrieverContext())
                .items(List.of(patchAdd))
                .build(opContext),
            false,
            true);

    assertEquals(results.size(), 4, "Expected default aspects + globalTags");

    // List aspects urns
    ListUrnsResult batch = _entityServiceImpl.listUrns(opContext, entityUrn.getEntityType(), 0, 1);

    assertEquals(batch.getStart().intValue(), 0);
    assertEquals(batch.getCount().intValue(), 1);
    assertEquals(batch.getTotal().intValue(), 1);
    assertEquals(batch.getEntities().size(), 1);
    assertEquals(entityUrn.toString(), batch.getEntities().get(0).toString());

    EnvelopedAspect envelopedAspect =
        _entityServiceImpl.getLatestEnvelopedAspect(
            opContext, DATASET_ENTITY_NAME, entityUrn, GLOBAL_TAGS_ASPECT_NAME);
    assertEquals(envelopedAspect.getSystemMetadata().getVersion(), "1", "Expected version 4");
    assertEquals(
        new GlobalTags(envelopedAspect.getValue().data())
            .getTags().stream().map(TagAssociation::getTag).collect(Collectors.toSet()),
        Set.of(tag1),
        "Expected all tags");
  }

  @Test
  public void testIfEntityExistsDropsWriteToMissingEntity() throws Exception {
    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,ifEntityExistsMissing,PROD)");

    _entityServiceImpl.ingestAspects(
        opContext, batchOf(ifEntityExistsTagPatch(entityUrn)), true, true);

    assertFalse(_entityServiceImpl.exists(opContext, entityUrn, true));
    verify(_mockProducer, never())
        .produceMetadataChangeLog(
            any(OperationContext.class), Mockito.eq(entityUrn), Mockito.any(), Mockito.any());
  }

  @Test
  public void testIfEntityExistsAppliesWriteToExistingEntity() throws Exception {
    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,ifEntityExistsExisting,PROD)");
    _entityServiceImpl.ingestAspects(opContext, batchOf(statusUpsert(entityUrn)), false, true);

    _entityServiceImpl.ingestAspects(
        opContext, batchOf(ifEntityExistsTagPatch(entityUrn)), false, true);

    assertEquals(latestTags(entityUrn), Set.of(TagUrn.createFromString("urn:li:tag:tag1")));
  }

  @DataProvider(name = "ifEntityExistsChangeTypes")
  public Object[][] ifEntityExistsChangeTypes() {
    return new Object[][] {{ChangeType.UPSERT}, {ChangeType.CREATE}, {ChangeType.CREATE_ENTITY}};
  }

  @Test(dataProvider = "ifEntityExistsChangeTypes")
  public void testIfEntityExistsDropsNonPatchWriteToMissingEntity(ChangeType changeType)
      throws Exception {
    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,ifEntityExistsMissing"
                + changeType
                + ",PROD)");

    _entityServiceImpl.ingestProposal(
        opContext, batchOf(ifEntityExistsStatus(entityUrn, changeType)), false);

    assertFalse(_entityServiceImpl.exists(opContext, entityUrn, true));
  }

  @Test
  public void testIfEntityExistsAppliesUpsertToExistingEntity() throws Exception {
    Urn missingUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,ifEntityExistsUpsertMissing,PROD)");
    Urn existingUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,ifEntityExistsUpsertExisting,PROD)");
    _entityServiceImpl.ingestAspects(opContext, batchOf(statusUpsert(existingUrn)), false, true);

    _entityServiceImpl.ingestProposal(
        opContext,
        batchOf(
            ifEntityExistsStatus(missingUrn, ChangeType.UPSERT),
            ifEntityExistsStatus(existingUrn, ChangeType.UPSERT)),
        false);

    assertFalse(_entityServiceImpl.exists(opContext, missingUrn, true));
    assertEquals(
        _entityServiceImpl
            .getLatestEnvelopedAspect(
                opContext, DATASET_ENTITY_NAME, existingUrn, STATUS_ASPECT_NAME)
            .getValue()
            .data(),
        new Status().setRemoved(true).data());
  }

  @Test
  public void testIfEntityExistsHasNoEffectOnTimeseriesWrite() throws Exception {
    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,ifEntityExistsTimeseriesOnly,PROD)");
    ChangeItemImpl profileUpsert =
        ChangeItemImpl.builder()
            .urn(entityUrn)
            .aspectName(DATASET_PROFILE_ASPECT_NAME)
            .recordTemplate(new DatasetProfile().setTimestampMillis(0L).setRowCount(1L))
            .headers(Map.of(IF_ENTITY_EXISTS_HEADER_NAME, "true"))
            .systemMetadata(AspectGenerationUtils.createSystemMetadata())
            .auditStamp(TEST_AUDIT_STAMP)
            .build(opContext.getAspectRetriever());

    _entityServiceImpl.ingestProposal(opContext, batchOf(profileUpsert), false);

    assertTrue(_entityServiceImpl.exists(opContext, entityUrn, true));
  }

  @DataProvider(name = "guardedFirst")
  public Object[][] guardedFirst() {
    return new Object[][] {{true}, {false}};
  }

  @Test(dataProvider = "guardedFirst")
  public void testIfEntityExistsDoesNotBlockOtherWritesCreatingEntity(boolean guardedFirst)
      throws Exception {
    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,ifEntityExistsMixed"
                + guardedFirst
                + ",PROD)");
    BatchItem guarded = ifEntityExistsTagPatch(entityUrn);
    BatchItem status = statusUpsert(entityUrn);

    _entityServiceImpl.ingestAspects(
        opContext, guardedFirst ? batchOf(guarded, status) : batchOf(status, guarded), false, true);

    assertTrue(_entityServiceImpl.exists(opContext, entityUrn, true));
    assertNull(
        _entityServiceImpl.getLatestEnvelopedAspect(
            opContext, DATASET_ENTITY_NAME, entityUrn, GLOBAL_TAGS_ASPECT_NAME));
  }

  @Test(dataProvider = "guardedFirst")
  public void testDataProductsRemovePatchOnMissingEntity(boolean guarded) throws Exception {
    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:hive,dataProductsRemove" + guarded + ",PROD)");
    GenericJsonPatch.PatchOp removeOp = new GenericJsonPatch.PatchOp();
    removeOp.setOp(PatchOperationType.REMOVE.getValue());
    removeOp.setPath("/dataProducts/urn:li:dataProduct:my_product");
    MetadataChangeProposal proposal =
        new MetadataChangeProposal()
            .setEntityUrn(entityUrn)
            .setEntityType(DATASET_ENTITY_NAME)
            .setAspectName(DATA_PRODUCTS_ASPECT_NAME)
            .setChangeType(ChangeType.PATCH)
            .setAspect(
                GenericRecordUtils.serializePatch(
                    GenericJsonPatch.builder().patch(List.of(removeOp)).build().getJsonPatch()));
    if (guarded) {
      proposal.setHeaders(new StringMap(Map.of(IF_ENTITY_EXISTS_HEADER_NAME, "true")));
    }

    _entityServiceImpl.ingestProposal(
        opContext,
        batchOf(
            PatchItemImpl.builder()
                .build(proposal, TEST_AUDIT_STAMP, opContext.getEntityRegistry())),
        false);

    // Without the header the REMOVE is applied to the aspect's default and re-creates the entity.
    assertEquals(_entityServiceImpl.exists(opContext, entityUrn, true), !guarded);
  }

  @Test(dataProvider = "guardedFirst")
  public void testStructuredPropertiesRemovePatchOnMissingEntity(boolean guarded) throws Exception {
    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:hive,structuredPropertiesRemove"
                + guarded
                + ",PROD)");
    Urn propertyUrn = UrnUtils.getUrn("urn:li:structuredProperty:removedProperty");

    _entityServiceImpl.ingestProposal(
        opContext, batchOf(structuredPropertyRemovePatch(entityUrn, propertyUrn, guarded)), false);

    // Without the header the REMOVE is applied to the aspect's default and re-creates the entity.
    assertEquals(_entityServiceImpl.exists(opContext, entityUrn, true), !guarded);
  }

  @Test
  public void testGuardedStructuredPropertiesRemovePatchOnExistingEntity() throws Exception {
    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:hive,structuredPropertiesRemoveExisting,PROD)");
    Urn propertyUrn = UrnUtils.getUrn("urn:li:structuredProperty:removedExistingProperty");
    StructuredPropertyDefinition definition =
        new StructuredPropertyDefinition()
            .setQualifiedName("removedExistingProperty")
            .setValueType(Urn.createFromString(DATA_TYPE_URN_PREFIX + "string"))
            .setEntityTypes(new UrnArray(Urn.createFromString(ENTITY_TYPE_URN_PREFIX + "dataset")));
    _entityServiceImpl.ingestProposal(
        opContext,
        new MetadataChangeProposal()
            .setEntityUrn(propertyUrn)
            .setEntityType(STRUCTURED_PROPERTY_ENTITY_NAME)
            .setAspectName(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)
            .setChangeType(ChangeType.UPSERT)
            .setAspect(GenericRecordUtils.serializeAspect(definition)),
        TEST_AUDIT_STAMP,
        false);
    PrimitivePropertyValueArray values = new PrimitivePropertyValueArray();
    values.add(PrimitivePropertyValue.create("value"));
    _entityServiceImpl.ingestProposal(
        opContext,
        new MetadataChangeProposal()
            .setEntityUrn(entityUrn)
            .setEntityType(DATASET_ENTITY_NAME)
            .setAspectName(STRUCTURED_PROPERTIES_ASPECT_NAME)
            .setChangeType(ChangeType.UPSERT)
            .setAspect(
                GenericRecordUtils.serializeAspect(
                    new StructuredProperties()
                        .setProperties(
                            new StructuredPropertyValueAssignmentArray(
                                new StructuredPropertyValueAssignment()
                                    .setPropertyUrn(propertyUrn)
                                    .setValues(values))))),
        TEST_AUDIT_STAMP,
        false);

    _entityServiceImpl.ingestProposal(
        opContext, batchOf(structuredPropertyRemovePatch(entityUrn, propertyUrn, true)), false);

    assertTrue(_entityServiceImpl.exists(opContext, entityUrn, true));
    StructuredProperties stored =
        (StructuredProperties)
            _entityServiceImpl.getAspect(
                opContext, entityUrn, STRUCTURED_PROPERTIES_ASPECT_NAME, 0);
    assertNotNull(stored);
    assertTrue(stored.getProperties().isEmpty());
  }

  @Test
  public void testIfEntityExistsDropsWriteWhenTimeseriesWriteCreatesEntity() throws Exception {
    Urn entityUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:snowflake,ifEntityExistsTimeseries,PROD)");
    ChangeItemImpl profileUpsert =
        ChangeItemImpl.builder()
            .urn(entityUrn)
            .aspectName(DATASET_PROFILE_ASPECT_NAME)
            .recordTemplate(new DatasetProfile().setTimestampMillis(0L).setRowCount(1L))
            .systemMetadata(AspectGenerationUtils.createSystemMetadata())
            .auditStamp(TEST_AUDIT_STAMP)
            .build(opContext.getAspectRetriever());

    _entityServiceImpl.ingestProposal(
        opContext, batchOf(ifEntityExistsTagPatch(entityUrn), profileUpsert), false);

    assertTrue(_entityServiceImpl.exists(opContext, entityUrn, true));
    assertNull(
        _entityServiceImpl.getLatestEnvelopedAspect(
            opContext, DATASET_ENTITY_NAME, entityUrn, GLOBAL_TAGS_ASPECT_NAME));
  }

  private AspectsBatchImpl batchOf(BatchItem... items) {
    return AspectsBatchImpl.builder()
        .retrieverContext(opContext.getRetrieverContext())
        .items(List.of(items))
        .build(opContext);
  }

  private PatchItemImpl structuredPropertyRemovePatch(
      Urn entityUrn, Urn propertyUrn, boolean guarded) {
    GenericJsonPatch.PatchOp removeOp = new GenericJsonPatch.PatchOp();
    removeOp.setOp(PatchOperationType.REMOVE.getValue());
    removeOp.setPath("/properties/" + propertyUrn);
    MetadataChangeProposal proposal =
        new MetadataChangeProposal()
            .setEntityUrn(entityUrn)
            .setEntityType(DATASET_ENTITY_NAME)
            .setAspectName(STRUCTURED_PROPERTIES_ASPECT_NAME)
            .setChangeType(ChangeType.PATCH)
            .setAspect(
                GenericRecordUtils.serializePatch(
                    GenericJsonPatch.builder().patch(List.of(removeOp)).build().getJsonPatch()));
    if (guarded) {
      proposal.setHeaders(new StringMap(Map.of(IF_ENTITY_EXISTS_HEADER_NAME, "true")));
    }
    return PatchItemImpl.builder().build(proposal, TEST_AUDIT_STAMP, opContext.getEntityRegistry());
  }

  private PatchItemImpl ifEntityExistsTagPatch(Urn entityUrn) throws Exception {
    MetadataChangeProposal proposal =
        new GlobalTagsPatchBuilder()
            .urn(entityUrn)
            .addTag(TagUrn.createFromString("urn:li:tag:tag1"), null)
            .build()
            .setHeaders(new StringMap(Map.of(IF_ENTITY_EXISTS_HEADER_NAME, "true")));
    return PatchItemImpl.builder().build(proposal, TEST_AUDIT_STAMP, opContext.getEntityRegistry());
  }

  private ChangeItemImpl ifEntityExistsStatus(Urn entityUrn, ChangeType changeType) {
    return ChangeItemImpl.builder()
        .urn(entityUrn)
        .changeType(changeType)
        .aspectName(STATUS_ASPECT_NAME)
        .recordTemplate(new Status().setRemoved(true))
        .headers(Map.of(IF_ENTITY_EXISTS_HEADER_NAME, "true"))
        .systemMetadata(AspectGenerationUtils.createSystemMetadata())
        .auditStamp(TEST_AUDIT_STAMP)
        .build(opContext.getAspectRetriever());
  }

  private ChangeItemImpl statusUpsert(Urn entityUrn) {
    return ChangeItemImpl.builder()
        .urn(entityUrn)
        .aspectName(STATUS_ASPECT_NAME)
        .recordTemplate(new Status().setRemoved(false))
        .systemMetadata(AspectGenerationUtils.createSystemMetadata())
        .auditStamp(TEST_AUDIT_STAMP)
        .build(opContext.getAspectRetriever());
  }

  private Set<TagUrn> latestTags(Urn entityUrn) throws Exception {
    return new GlobalTags(
            _entityServiceImpl
                .getLatestEnvelopedAspect(
                    opContext, DATASET_ENTITY_NAME, entityUrn, GLOBAL_TAGS_ASPECT_NAME)
                .getValue()
                .data())
        .getTags().stream().map(TagAssociation::getTag).collect(Collectors.toSet());
  }

  @Test
  public void testDeleteUrnWithRunIdFilterNonMatch() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:deleteWithFilterNonMatch");

    // Create aspects with different run IDs
    SystemMetadata metadata1 = AspectGenerationUtils.createSystemMetadata();
    metadata1.setRunId("run-123");

    SystemMetadata metadata2 = AspectGenerationUtils.createSystemMetadata();
    metadata2.setRunId("run-456"); // Different run ID

    String aspectName = AspectGenerationUtils.getAspectName(new CorpUserInfo());

    // First ingest the aspect that should survive (run-456)
    CorpUserInfo writeAspect1 = AspectGenerationUtils.createCorpUserInfo("first@test.com");
    List<Pair<String, RecordTemplate>> firstPair = new ArrayList<>();
    firstPair.add(getAspectRecordPair(writeAspect1, CorpUserInfo.class));
    _entityServiceImpl.ingestAspects(opContext, entityUrn, firstPair, TEST_AUDIT_STAMP, metadata2);

    // Then ingest the aspect that should be deleted (run-123)
    CorpUserInfo writeAspect2 = AspectGenerationUtils.createCorpUserInfo("second@test.com");
    List<Pair<String, RecordTemplate>> secondPair = new ArrayList<>();
    secondPair.add(getAspectRecordPair(writeAspect2, CorpUserInfo.class));
    _entityServiceImpl.ingestAspects(opContext, entityUrn, secondPair, TEST_AUDIT_STAMP, metadata1);

    // When we try to delete with runId=run-123, the version with runId=run-456 should survive
    RollbackResult result =
        _entityServiceImpl.deleteAspectWithoutMCL(
            opContext,
            entityUrn.toString(),
            aspectName,
            Collections.singletonMap("runId", "run-123"),
            true);

    // The aspect with run-456 should still exist
    RecordTemplate survivingAspect =
        _entityServiceImpl.getLatestAspect(opContext, entityUrn, aspectName);
    assertTrue(DataTemplateUtil.areEqual(writeAspect1, survivingAspect));

    // Verify the RollbackResult details
    assertNotNull(result);
    assertEquals(result.getUrn(), entityUrn);
    assertEquals(result.getEntityName(), "corpuser");
    assertEquals(result.getAspectName(), aspectName);
  }

  @Test
  public void testDeleteUrnWithRunIdFilterNonMatchVersionGap() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:deleteWithFilterNonMatch");
    String aspectName = AspectGenerationUtils.getAspectName(new CorpUserInfo());

    // Metadata that should be preserved (run-456)
    SystemMetadata metadata456 = AspectGenerationUtils.createSystemMetadata();
    metadata456.setRunId("run-456"); // Different run ID
    CorpUserInfo writeAspect456 = AspectGenerationUtils.createCorpUserInfo("first@test.com");
    List<Pair<String, RecordTemplate>> firstPair = new ArrayList<>();
    firstPair.add(getAspectRecordPair(writeAspect456, CorpUserInfo.class));
    _entityServiceImpl.ingestAspects(
        opContext, entityUrn, firstPair, TEST_AUDIT_STAMP, metadata456);

    // Metadata that should be deleted (run-123)
    SystemMetadata metadata123 = AspectGenerationUtils.createSystemMetadata();
    metadata123.setRunId("run-123");
    CorpUserInfo writeAspect123 = AspectGenerationUtils.createCorpUserInfo("second@test.com");
    List<Pair<String, RecordTemplate>> secondPair = new ArrayList<>();
    secondPair.add(getAspectRecordPair(writeAspect123, CorpUserInfo.class));
    _entityServiceImpl.ingestAspects(
        opContext, entityUrn, secondPair, TEST_AUDIT_STAMP, metadata123);

    // Then insert another run-123 with version gap
    _aspectDao.insertAspect(
        opContext,
        null,
        EntityAspect.EntitySystemAspect.builder()
            .forInsert(
                EntityAspect.builder()
                    .urn(entityUrn.toString())
                    .aspect(aspectName)
                    .metadata(RecordUtils.toJsonString(writeAspect123))
                    .createdBy(TEST_AUDIT_STAMP.getActor().toString())
                    .createdOn(new Timestamp(TEST_AUDIT_STAMP.getTime()))
                    .systemMetadata(RecordUtils.toJsonString(metadata123))
                    .build(),
                opContext.getEntityRegistry()),
        10L);

    // When we try to delete with runId=run-123, the version with runId=run-456 should survive
    RollbackResult result =
        _entityServiceImpl.deleteAspectWithoutMCL(
            opContext,
            entityUrn.toString(),
            aspectName,
            Collections.singletonMap("runId", "run-123"),
            true);

    // The aspect with run-456 should still exist
    RecordTemplate survivingAspect =
        _entityServiceImpl.getLatestAspect(opContext, entityUrn, aspectName);
    assertTrue(DataTemplateUtil.areEqual(writeAspect456, survivingAspect));

    // Verify the RollbackResult details
    assertNotNull(result);
    assertEquals(result.getUrn(), entityUrn);
    assertEquals(result.getEntityName(), "corpuser");
    assertEquals(result.getAspectName(), aspectName);
  }

  private <T extends RecordTemplate> void ingestOne(Urn urn, T aspect, Class<T> clazz)
      throws Exception {
    _entityServiceImpl.ingestAspects(
        opContext,
        urn,
        List.of(
            new Pair<String, RecordTemplate>(AspectGenerationUtils.getAspectName(aspect), aspect)),
        TEST_AUDIT_STAMP,
        AspectGenerationUtils.createSystemMetadata());
  }

  private SchemaMetadata schemaMetadataWithFields(String... fieldPaths) {
    SchemaFieldArray fields = new SchemaFieldArray();
    for (String path : fieldPaths) {
      fields.add(
          new SchemaField()
              .setFieldPath(path)
              .setNativeDataType("string")
              .setType(
                  new SchemaFieldDataType()
                      .setType(SchemaFieldDataType.Type.create(new StringType()))));
    }
    return new SchemaMetadata()
        .setSchemaName("test")
        .setPlatform(new DataPlatformUrn("hive"))
        .setVersion(0)
        .setHash("")
        .setPlatformSchema(SchemaMetadata.PlatformSchema.create(new OtherSchema().setRawSchema("")))
        .setFields(fields);
  }

  private Urn ingestDatasetWithSchemaFieldEntities(String name, String... fieldPaths)
      throws Exception {
    Urn datasetUrn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive," + name + ",PROD)");
    ingestOne(datasetUrn, schemaMetadataWithFields(fieldPaths), SchemaMetadata.class);
    for (String path : fieldPaths) {
      ingestOne(
          SchemaFieldUtils.generateSchemaFieldUrn(datasetUrn, path),
          new Status().setRemoved(false),
          Status.class);
    }
    return datasetUrn;
  }

  /** Hard deletes as the APIs run them, against this test's storage. */
  private static HardDeleteService hardDeletes(
      EntityService<?> entityService, boolean reliable, boolean deleteColumns) {
    DeleteEntityService deleteEntityService =
        DeleteEntityService.builder()
            .entityService(entityService)
            .deleteDependentsEnabled(false)
            .deleteColumnsEnabled(deleteColumns)
            .build();
    return new HardDeleteService(
        entityService,
        deleteEntityService,
        mock(TimeseriesAspectService.class),
        new ReliableHardDelete(entityService, reliable),
        null,
        100,
        GraphReferenceOverLimit.SKIP,
        List::of);
  }

  @Test
  public void testHardDeleteOfDatasetRemovesItsSchemaFieldEntities() throws Exception {
    Urn datasetUrn = ingestDatasetWithSchemaFieldEntities("schemaFieldCleanup", "col_a", "col_b");
    Urn otherDataset = ingestDatasetWithSchemaFieldEntities("schemaFieldKept", "col_a");
    Urn colA = SchemaFieldUtils.generateSchemaFieldUrn(datasetUrn, "col_a");
    Urn colB = SchemaFieldUtils.generateSchemaFieldUrn(datasetUrn, "col_b");
    Urn otherColA = SchemaFieldUtils.generateSchemaFieldUrn(otherDataset, "col_a");
    assertTrue(_entityServiceImpl.exists(opContext, colA, true));

    hardDeletes(_entityServiceImpl, false, true).deleteEntity(opContext, datasetUrn);

    assertFalse(_entityServiceImpl.exists(opContext, datasetUrn, true));
    assertFalse(_entityServiceImpl.exists(opContext, colA, true));
    assertFalse(_entityServiceImpl.exists(opContext, colB, true));
    assertTrue(_entityServiceImpl.exists(opContext, otherColA, true));
  }

  @Test
  public void testHardDeleteOfDatasetRemovesColumnsStoredUnderTheirV1Path() throws Exception {
    String v2Path = "[version=2.0].[type=struct].[type=string].address";
    Urn datasetUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,schemaFieldV1Alias,PROD)");
    Urn v2Column = SchemaFieldUtils.generateSchemaFieldUrn(datasetUrn, v2Path);
    Urn v1Column = SchemaFieldUtils.generateSchemaFieldUrn(datasetUrn, "address");
    ingestOne(datasetUrn, schemaMetadataWithFields(v2Path), SchemaMetadata.class);
    ingestOne(v2Column, new Status().setRemoved(false), Status.class);
    ingestOne(v1Column, new Status().setRemoved(true), Status.class);

    hardDeletes(_entityServiceImpl, false, true).deleteEntity(opContext, datasetUrn);

    assertEquals(
        _entityServiceImpl.exists(opContext, List.of(datasetUrn, v2Column, v1Column), true),
        Set.of());
  }

  @DataProvider
  public Object[] reliableHardDelete() {
    return new Object[] {false, true};
  }

  @Test(dataProvider = "reliableHardDelete")
  public void testAnInterruptedHardDeleteOfADatasetCanBeRepeated(boolean reliable)
      throws Exception {
    Urn datasetUrn =
        ingestDatasetWithSchemaFieldEntities("schemaFieldStopped" + reliable, "col_a", "col_b");
    Urn colA = SchemaFieldUtils.generateSchemaFieldUrn(datasetUrn, "col_a");
    Urn colB = SchemaFieldUtils.generateSchemaFieldUrn(datasetUrn, "col_b");
    List<Urn> all = List.of(datasetUrn, colA, colB);
    EntityServiceImpl failing = spy(_entityServiceImpl);
    doThrow(new IllegalStateException("storage down"))
        .when(failing)
        .deleteUrn(any(), eq(colB), any(DeleteCeiling.class));
    doThrow(new IllegalStateException("storage down")).when(failing).deleteUrn(any(), eq(colB));

    assertThrows(
        IllegalStateException.class,
        () -> hardDeletes(failing, reliable, true).deleteEntity(opContext, datasetUrn));
    assertTrue(
        _entityServiceImpl.exists(opContext, all, true).containsAll(Set.of(datasetUrn, colB)));

    hardDeletes(_entityServiceImpl, reliable, true).deleteEntity(opContext, datasetUrn);
    assertEquals(_entityServiceImpl.exists(opContext, all, true), Set.of());
  }

  /** Users add tags and descriptions to columns; undoing an ingestion run must not lose them. */
  @Test
  public void testRollbackThatRemovesADatasetKeepsItsColumns() throws Exception {
    Urn datasetUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,schemaFieldRollback,PROD)");
    Urn column = SchemaFieldUtils.generateSchemaFieldUrn(datasetUrn, "col_a");
    SystemMetadata run = AspectGenerationUtils.createSystemMetadata(1625792689, "column-run");
    _entityServiceImpl.ingestAspects(
        opContext,
        datasetUrn,
        List.of(Pair.of(SCHEMA_METADATA_ASPECT_NAME, schemaMetadataWithFields("col_a"))),
        TEST_AUDIT_STAMP,
        run);
    ingestOne(column, new Status().setRemoved(false), Status.class);

    _entityServiceImpl.rollbackRun(
        opContext,
        List.of(
            new AspectRowSummary()
                .setUrn(datasetUrn.toString())
                .setRunId("column-run")
                .setAspectName(DATASET_KEY_ASPECT_NAME)
                .setTimestamp(1625792689)),
        "column-run",
        true);

    assertEquals(
        _entityServiceImpl.exists(opContext, List.of(datasetUrn, column), true), Set.of(column));
  }

  @Test
  public void testWithColumnDeletesOffOnlyASnapshotsColumnCopiesAreDeleted() throws Exception {
    Urn live = ingestDatasetWithSchemaFieldEntities("schemaFieldLive", "col_a");
    Urn liveColumn = SchemaFieldUtils.generateSchemaFieldUrn(live, "col_a");
    Urn snapshotUrn =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,schemaFieldSnapshot~1,PROD)");
    Urn columnCopy = SchemaFieldUtils.generateSchemaFieldUrn(snapshotUrn, "col_a");
    ingestSnapshotAspect(
        snapshotUrn, SCHEMA_METADATA_ASPECT_NAME, schemaMetadataWithFields("col_a"));
    ingestSnapshotAspect(columnCopy, STATUS_ASPECT_NAME, new Status().setRemoved(false));
    assertTrue(VersionSnapshotMarkers.isSnapshot(opContext, snapshotUrn));

    HardDeleteService service = hardDeletes(_entityServiceImpl, true, false);
    service.deleteEntity(opContext, snapshotUrn);
    service.deleteEntity(opContext, live);

    assertEquals(
        _entityServiceImpl.exists(
            opContext, List.of(snapshotUrn, columnCopy, live, liveColumn), true),
        Set.of(liveColumn));
    assertFalse(VersionSnapshotMarkers.isSnapshot(opContext, snapshotUrn));
  }

  private void ingestSnapshotAspect(Urn urn, String aspectName, RecordTemplate aspect) {
    SystemMetadata marked = AspectGenerationUtils.createSystemMetadata();
    VersionSnapshotMarker.mark(marked, urn);
    _entityServiceImpl.ingestAspects(
        opContext, urn, List.of(Pair.of(aspectName, aspect)), TEST_AUDIT_STAMP, marked);
  }

  private static Map<String, String> upToVersion(long version) {
    return Map.of(EntityService.DELETE_CONDITION_MAX_VERSION, String.valueOf(version));
  }

  @Test
  public void testDeleteAspectUpToVersionLeavesANewerLatestAndItsHistory() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:deleteUpToVersionNewer");
    String aspectName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    ingestOne(
        entityUrn, AspectGenerationUtils.createCorpUserInfo("v1@test.com"), CorpUserInfo.class);
    CorpUserInfo latest = AspectGenerationUtils.createCorpUserInfo("v2@test.com");
    ingestOne(entityUrn, latest, CorpUserInfo.class);

    // The latest is version 2: a bound of 1 matches nothing.
    assertTrue(
        _entityServiceImpl
            .deleteAspect(opContext, entityUrn.toString(), aspectName, upToVersion(1), true)
            .isEmpty());
    assertTrue(
        DataTemplateUtil.areEqual(
            latest, _entityServiceImpl.getLatestAspect(opContext, entityUrn, aspectName)));
    assertNotNull(_aspectDao.getAspect(opContext, entityUrn.toString(), aspectName, 1L));
  }

  @Test
  public void testDeleteAspectUpToVersionRemovesEveryVersionAtOrBelowIt() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:deleteUpToVersionAll");
    String aspectName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    ingestOne(
        entityUrn, AspectGenerationUtils.createCorpUserInfo("v1@test.com"), CorpUserInfo.class);
    ingestOne(
        entityUrn, AspectGenerationUtils.createCorpUserInfo("v2@test.com"), CorpUserInfo.class);

    assertTrue(
        _entityServiceImpl
            .deleteAspect(opContext, entityUrn.toString(), aspectName, upToVersion(2), true)
            .isPresent());
    assertNull(_entityServiceImpl.getLatestAspect(opContext, entityUrn, aspectName));
    assertNull(_aspectDao.getAspect(opContext, entityUrn.toString(), aspectName, 1L));
  }

  @Test
  public void testBoundedDeleteUrnDeletesAnUnchangedEntityAsToday() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:boundedDeleteUnchanged");
    ingestOne(
        entityUrn, AspectGenerationUtils.createCorpUserInfo("a@test.com"), CorpUserInfo.class);
    DeleteCeiling ceiling = _entityServiceImpl.captureDeleteCeiling(opContext, entityUrn).get();

    RollbackRunResult result = _entityServiceImpl.deleteUrn(opContext, entityUrn, ceiling);

    assertEquals(result.getRollbackResults().size(), 1);
    assertTrue(result.getRollbackResults().get(0).getKeyAffected());
    assertTrue(_entityServiceImpl.captureDeleteCeiling(opContext, entityUrn).isEmpty());
  }

  @Test
  public void testBoundedDeleteUrnKeepsAnEntityWrittenSinceTheCapture() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:boundedDeleteNewerVersion");
    String infoName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    String editableName = AspectGenerationUtils.getAspectName(new CorpUserEditableInfo());
    ingestOne(
        entityUrn, AspectGenerationUtils.createCorpUserInfo("v1@test.com"), CorpUserInfo.class);
    ingestOne(
        entityUrn, new CorpUserEditableInfo().setAboutMe("captured"), CorpUserEditableInfo.class);
    DeleteCeiling ceiling = _entityServiceImpl.captureDeleteCeiling(opContext, entityUrn).get();
    CorpUserInfo newer = AspectGenerationUtils.createCorpUserInfo("v2@test.com");
    ingestOne(entityUrn, newer, CorpUserInfo.class);

    RollbackRunResult result = _entityServiceImpl.deleteUrn(opContext, entityUrn, ceiling);

    assertTrue(
        result.getRollbackResults().stream()
            .noneMatch(r -> Boolean.TRUE.equals(r.getKeyAffected())));
    assertNotNull(
        _entityServiceImpl.getLatestAspect(
            opContext, entityUrn, opContext.getKeyAspectName(entityUrn)));
    assertTrue(
        DataTemplateUtil.areEqual(
            newer, _entityServiceImpl.getLatestAspect(opContext, entityUrn, infoName)));
    assertNull(_entityServiceImpl.getLatestAspect(opContext, entityUrn, editableName));
  }

  @Test
  public void testBoundedDeleteUrnKeepsAnEntityWithAnAspectAddedSinceTheCapture() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:boundedDeleteNewAspect");
    String infoName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    String editableName = AspectGenerationUtils.getAspectName(new CorpUserEditableInfo());
    ingestOne(
        entityUrn, AspectGenerationUtils.createCorpUserInfo("a@test.com"), CorpUserInfo.class);
    DeleteCeiling ceiling = _entityServiceImpl.captureDeleteCeiling(opContext, entityUrn).get();
    CorpUserEditableInfo added = new CorpUserEditableInfo().setAboutMe("added later");
    ingestOne(entityUrn, added, CorpUserEditableInfo.class);

    _entityServiceImpl.deleteUrn(opContext, entityUrn, ceiling);

    assertNotNull(
        _entityServiceImpl.getLatestAspect(
            opContext, entityUrn, opContext.getKeyAspectName(entityUrn)));
    assertNull(_entityServiceImpl.getLatestAspect(opContext, entityUrn, infoName));
    assertTrue(
        DataTemplateUtil.areEqual(
            added, _entityServiceImpl.getLatestAspect(opContext, entityUrn, editableName)));
  }

  @Test
  public void testBoundedDeleteUrnKeepsAnEntityDeletedAndRecreatedSinceTheCapture()
      throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:boundedDeleteRecreated");
    String infoName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    ingestOne(
        entityUrn, AspectGenerationUtils.createCorpUserInfo("old@test.com"), CorpUserInfo.class);
    DeleteCeiling ceiling = _entityServiceImpl.captureDeleteCeiling(opContext, entityUrn).get();
    _entityServiceImpl.deleteUrn(opContext, entityUrn);
    // Recreated later: versions restart at 1, at or below the captured ones.
    CorpUserInfo recreated = AspectGenerationUtils.createCorpUserInfo("new@test.com");
    _entityServiceImpl.ingestAspects(
        opContext,
        entityUrn,
        List.of(new Pair<String, RecordTemplate>(infoName, recreated)),
        new AuditStamp()
            .setActor(TEST_AUDIT_STAMP.getActor())
            .setTime(TEST_AUDIT_STAMP.getTime() + 1000),
        AspectGenerationUtils.createSystemMetadata());

    RollbackRunResult result = _entityServiceImpl.deleteUrn(opContext, entityUrn, ceiling);

    assertTrue(result.getRollbackResults().isEmpty());
    assertTrue(
        DataTemplateUtil.areEqual(
            recreated, _entityServiceImpl.getLatestAspect(opContext, entityUrn, infoName)));
  }

  /**
   * The entity is deleted and recreated between two of the aspect-by-aspect deletes that follow a
   * kept entity: its versions restart at 1, within the captured ones, so only the key row tells the
   * entities apart. Nothing of the recreated entity is deleted.
   */
  @Test
  public void testBoundedDeleteUrnLeavesAnEntityRecreatedDuringTheAspectDeletes() throws Exception {
    Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:boundedDeleteRecreatedMidway");
    String infoName = AspectGenerationUtils.getAspectName(new CorpUserInfo());
    String editableName = AspectGenerationUtils.getAspectName(new CorpUserEditableInfo());
    ingestOne(
        entityUrn, AspectGenerationUtils.createCorpUserInfo("old@test.com"), CorpUserInfo.class);
    ingestOne(entityUrn, new CorpUserEditableInfo().setAboutMe("old"), CorpUserEditableInfo.class);
    DeleteCeiling ceiling = _entityServiceImpl.captureDeleteCeiling(opContext, entityUrn).get();
    // Written since the capture: the entity is kept and its aspects deleted one by one.
    ingestOne(
        entityUrn, AspectGenerationUtils.createCorpUserInfo("newer@test.com"), CorpUserInfo.class);

    CorpUserInfo recreatedInfo = AspectGenerationUtils.createCorpUserInfo("new@test.com");
    CorpUserEditableInfo recreatedEditable = new CorpUserEditableInfo().setAboutMe("new");
    EntityServiceImpl entityService = spy(_entityServiceImpl);
    AtomicBoolean recreated = new AtomicBoolean();
    doAnswer(
            invocation -> {
              Object deleted = invocation.callRealMethod();
              if (recreated.compareAndSet(false, true)) {
                _entityServiceImpl.deleteUrn(opContext, entityUrn);
                _entityServiceImpl.ingestAspects(
                    opContext,
                    entityUrn,
                    List.of(
                        new Pair<String, RecordTemplate>(infoName, recreatedInfo),
                        new Pair<String, RecordTemplate>(editableName, recreatedEditable)),
                    new AuditStamp()
                        .setActor(TEST_AUDIT_STAMP.getActor())
                        .setTime(TEST_AUDIT_STAMP.getTime() + 1000),
                    AspectGenerationUtils.createSystemMetadata());
              }
              return deleted;
            })
        .when(entityService)
        .deleteAspect(any(), anyString(), anyString(), anyMap(), anyBoolean(), anyBoolean());

    RollbackRunResult result = entityService.deleteUrn(opContext, entityUrn, ceiling);

    assertTrue(recreated.get());
    assertTrue(
        result.getRollbackResults().stream()
            .noneMatch(r -> Boolean.TRUE.equals(r.getKeyAffected())));
    assertTrue(
        DataTemplateUtil.areEqual(
            recreatedInfo, _entityServiceImpl.getLatestAspect(opContext, entityUrn, infoName)));
    assertTrue(
        DataTemplateUtil.areEqual(
            recreatedEditable,
            _entityServiceImpl.getLatestAspect(opContext, entityUrn, editableName)));
  }

  @Test
  public void testFailedAspectValidation() throws Exception {
    final OperationContext testContext =
        TestOperationContexts.Builder.builder()
            .systemTelemetryContextSupplier(() -> null) // mocked
            .entityRegistrySupplier(
                () ->
                    AspectTestUtils.enhanceRegistryWithTestPlugins(
                        TestOperationContexts.defaultEntityRegistry()))
            .buildSystemContext();

    try (MockedStatic<Span> mockedStatic = Mockito.mockStatic(Span.class)) {
      Urn entityUrn = UrnUtils.getUrn("urn:li:corpuser:testFailedAspectValidation");

      // Create an aspect that will trigger validation failure
      CorpUserInfo invalidAspect = new CorpUserInfo().setActive(true);

      String aspectName = AspectGenerationUtils.getAspectName(invalidAspect);

      // Mock the span recording behavior
      Span mockSpan = Mockito.mock(Span.class);
      when(mockSpan.recordException(any(IllegalStateException.class))).thenReturn(mockSpan);
      when(mockSpan.setStatus(any(StatusCode.class), anyString())).thenReturn(mockSpan);
      when(mockSpan.setAttribute(anyString(), anyString())).thenReturn(mockSpan);

      // Configure the static Span.current() to return our mock
      mockedStatic.when(Span::current).thenReturn(mockSpan);

      // Create test items that will fail validation
      List<ChangeItemImpl> items =
          List.of(
              ChangeItemImpl.builder()
                  .urn(entityUrn)
                  .aspectName(aspectName)
                  .recordTemplate(invalidAspect)
                  .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                  .auditStamp(TEST_AUDIT_STAMP)
                  // Set invalid version to trigger validation failure
                  .headers(Map.of("If-Version-Match", "-10000"))
                  .build(testContext.getAspectRetriever()));

      // Create a mock Future that completes successfully
      @SuppressWarnings("unchecked")
      Future<Void> mockFuture = Mockito.mock(Future.class);
      when(mockFuture.get()).thenReturn(null);

      // Make producer return our mock Future
      when(_mockProducer.produceFailedMetadataChangeProposalAsync(
              any(OperationContext.class), any(MCPItem.class), any(Set.class)))
          .thenReturn(mockFuture);

      // Execute the ingest which should trigger validation failures
      _entityServiceImpl.ingestAspects(
          testContext,
          AspectsBatchImpl.builder()
              .retrieverContext(testContext.getRetrieverContext())
              .items(items)
              .build(testContext),
          true,
          true);

      // Verify span error recording
      verify(mockSpan).recordException(any(IllegalStateException.class));
      verify(mockSpan).setStatus(StatusCode.ERROR, "Batch contains failed aspect validations.");
      verify(mockSpan).setAttribute(MetricUtils.ERROR_TYPE, IllegalStateException.class.getName());

      // Verify failed MCP production
      verify(_mockProducer, times(1))
          .produceFailedMetadataChangeProposalAsync(
              eq(testContext), any(MCPItem.class), any(Set.class));

      // Verify Future.get() was called
      verify(mockFuture, times(1)).get();
    }
  }

  @DataProvider(name = "forceGenericPatch")
  public Object[][] forceGenericPatch() {
    return new Object[][] {{true}, {false}};
  }

  /**
   * If-Version-Match on a PATCH applies whether the patch runs as a generic JSON patch or through
   * the aspect's patch template: a stale version is rejected and the current version is written.
   */
  @Test(dataProvider = "forceGenericPatch")
  public void testIfVersionMatchAppliesToPatch(boolean forceGenericPatch) throws Exception {
    OperationContext testContext =
        TestOperationContexts.Builder.builder()
            .systemTelemetryContextSupplier(() -> null)
            .entityRegistrySupplier(
                () ->
                    AspectTestUtils.enhanceRegistryWithTestPlugins(
                        TestOperationContexts.defaultEntityRegistry()))
            .buildSystemContext();
    Mockito.doReturn(CompletableFuture.completedFuture(null))
        .when(_mockProducer)
        .produceFailedMetadataChangeProposalAsync(
            any(OperationContext.class), any(MCPItem.class), any(Set.class));

    Urn datasetUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:test,ifVersionMatchPatch"
                + (forceGenericPatch ? "Generic" : "Template")
                + ",PROD)");
    _entityServiceImpl.ingestAspects(
        testContext,
        AspectsBatchImpl.builder()
            .retrieverContext(testContext.getRetrieverContext())
            .items(
                List.of(
                    ChangeItemImpl.builder()
                        .urn(datasetUrn)
                        .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
                        .recordTemplate(new DatasetProperties().setDescription("initial"))
                        .systemMetadata(AspectGenerationUtils.createSystemMetadata())
                        .auditStamp(TEST_AUDIT_STAMP)
                        .build(testContext.getAspectRetriever())))
            .build(testContext),
        false,
        true);
    String currentVersion =
        String.valueOf(
            ConditionalWriteValidator.resolveAspectVersion(
                _entityServiceImpl.getLatestEnvelopedAspect(
                    testContext, DATASET_ENTITY_NAME, datasetUrn, DATASET_PROPERTIES_ASPECT_NAME)));

    ingestDescriptionPatch(testContext, datasetUrn, forceGenericPatch, "stale", "999");
    assertEquals(latestDescription(testContext, datasetUrn), "initial");
    verify(_mockProducer, times(1))
        .produceFailedMetadataChangeProposalAsync(
            any(OperationContext.class), any(MCPItem.class), any(Set.class));

    ingestDescriptionPatch(testContext, datasetUrn, forceGenericPatch, "current", currentVersion);
    assertEquals(latestDescription(testContext, datasetUrn), "current");
    verify(_mockProducer, times(1))
        .produceFailedMetadataChangeProposalAsync(
            any(OperationContext.class), any(MCPItem.class), any(Set.class));
  }

  private void ingestDescriptionPatch(
      OperationContext testContext,
      Urn datasetUrn,
      boolean forceGenericPatch,
      String description,
      String ifVersionMatch)
      throws Exception {
    GenericJsonPatch.PatchOp descriptionOp = new GenericJsonPatch.PatchOp();
    descriptionOp.setOp(PatchOperationType.ADD.getValue());
    descriptionOp.setPath("/description");
    descriptionOp.setValue(description);
    GenericJsonPatch patch =
        GenericJsonPatch.builder()
            .patch(List.of(descriptionOp))
            .forceGenericPatch(forceGenericPatch)
            .build();
    MetadataChangeProposal proposal =
        new MetadataChangeProposal()
            .setEntityType(DATASET_ENTITY_NAME)
            .setEntityUrn(datasetUrn)
            .setAspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .setChangeType(ChangeType.PATCH)
            .setAspect(
                new GenericAspect()
                    .setContentType("application/json")
                    .setValue(
                        ByteString.copyString(
                            new ObjectMapper().writeValueAsString(patch), StandardCharsets.UTF_8)))
            .setHeaders(
                new StringMap(
                    Map.of(
                        ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH, ifVersionMatch)));
    _entityServiceImpl.ingestAspects(
        testContext,
        AspectsBatchImpl.builder()
            .retrieverContext(testContext.getRetrieverContext())
            .items(
                List.of(
                    PatchItemImpl.builder()
                        .build(proposal, TEST_AUDIT_STAMP, testContext.getEntityRegistry())))
            .build(testContext),
        false,
        true);
  }

  private String latestDescription(OperationContext testContext, Urn datasetUrn) throws Exception {
    return new DatasetProperties(
            _entityServiceImpl
                .getLatestEnvelopedAspect(
                    testContext, DATASET_ENTITY_NAME, datasetUrn, DATASET_PROPERTIES_ASPECT_NAME)
                .getValue()
                .data())
        .getDescription();
  }

  @Test
  public void testAssertionInfoPatchPreservesNote() throws Exception {
    Urn assertionUrn = UrnUtils.getUrn("urn:li:assertion:testAssertionInfoPatch");
    Urn datasetUrn =
        UrnUtils.getUrn(
            "urn:li:dataset:(urn:li:dataPlatform:testPlatform,assertionInfoPatch,PROD)");

    AssertionNote note =
        new AssertionNote()
            .setContent("keep me")
            .setLastModified(new AuditStamp().setTime(1).setActor(new CorpuserUrn("test-user")));

    DatasetAssertionInfo initialDatasetAssertion =
        new DatasetAssertionInfo()
            .setDataset(datasetUrn)
            .setScope(DatasetAssertionScope.DATASET_ROWS)
            .setOperator(AssertionStdOperator.BETWEEN);

    AssertionInfo initialInfo =
        new AssertionInfo()
            .setType(AssertionType.DATASET)
            .setDatasetAssertion(initialDatasetAssertion)
            .setNote(note)
            .setCustomProperties(new StringMap(Map.of("expectation_suite_name", "initial")));

    SystemMetadata systemMetadata = AspectGenerationUtils.createSystemMetadata();

    ChangeItemImpl initialAspect =
        ChangeItemImpl.builder()
            .urn(assertionUrn)
            .aspectName(ASSERTION_INFO_ASPECT_NAME)
            .recordTemplate(initialInfo)
            .systemMetadata(systemMetadata.copy())
            .auditStamp(TEST_AUDIT_STAMP)
            .build(TestOperationContexts.emptyActiveUsersAspectRetriever(null));

    GenericJsonPatch.PatchOp typePatch = new GenericJsonPatch.PatchOp();
    typePatch.setOp(PatchOperationType.ADD.getValue());
    typePatch.setPath("/type");
    typePatch.setValue("DATASET");

    GenericJsonPatch.PatchOp datasetAssertionPatch = new GenericJsonPatch.PatchOp();
    datasetAssertionPatch.setOp(PatchOperationType.ADD.getValue());
    datasetAssertionPatch.setPath("/datasetAssertion");
    datasetAssertionPatch.setValue(
        Map.of(
            "dataset",
            datasetUrn.toString(),
            "scope",
            DatasetAssertionScope.DATASET_SCHEMA.toString(),
            "operator",
            AssertionStdOperator.EQUAL_TO.toString()));

    GenericJsonPatch.PatchOp expectationSuitePatch = new GenericJsonPatch.PatchOp();
    expectationSuitePatch.setOp(PatchOperationType.ADD.getValue());
    expectationSuitePatch.setPath("/customProperties/expectation_suite_name");
    expectationSuitePatch.setValue("updated");

    GenericJsonPatch genericPatch =
        GenericJsonPatch.builder()
            .patch(List.of(typePatch, datasetAssertionPatch, expectationSuitePatch))
            .forceGenericPatch(true)
            .build();
    ObjectMapper objectMapper = new ObjectMapper();
    GenericAspect patchAspect =
        new GenericAspect()
            .setValue(
                ByteString.copyString(
                    objectMapper.writeValueAsString(genericPatch), StandardCharsets.UTF_8));
    MetadataChangeProposal patchProposal =
        new MetadataChangeProposal()
            .setEntityType(ASSERTION_ENTITY_NAME)
            .setEntityUrn(assertionUrn)
            .setAspectName(ASSERTION_INFO_ASPECT_NAME)
            .setChangeType(ChangeType.PATCH)
            .setAspect(patchAspect);
    PatchItemImpl patchItem =
        PatchItemImpl.builder()
            .build(patchProposal, AuditStampUtils.createDefaultAuditStamp(), _testEntityRegistry);

    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(List.of(initialAspect))
            .build(opContext),
        false,
        true);

    _entityServiceImpl.ingestAspects(
        opContext,
        AspectsBatchImpl.builder()
            .retrieverContext(opContext.getRetrieverContext())
            .items(List.of(patchItem))
            .build(opContext),
        false,
        true);

    EnvelopedAspect envelopedAspect =
        _entityServiceImpl.getLatestEnvelopedAspect(
            opContext, ASSERTION_ENTITY_NAME, assertionUrn, ASSERTION_INFO_ASPECT_NAME);
    AssertionInfo patchedInfo = new AssertionInfo(envelopedAspect.getValue().data());

    assertEquals(patchedInfo.getNote().getContent(), "keep me");
    assertEquals(patchedInfo.getCustomProperties().get("expectation_suite_name"), "updated");
    assertEquals(
        patchedInfo.getDatasetAssertion().getScope(), DatasetAssertionScope.DATASET_SCHEMA);
    assertEquals(patchedInfo.getDatasetAssertion().getOperator(), AssertionStdOperator.EQUAL_TO);
  }

  @Test
  public void testCountAspect() throws Exception {
    if (!(this instanceof EbeanEntityServiceTest)) {
      return;
    }

    // Setup: Create test data with different URNs and aspects
    Urn entityUrn1 = UrnUtils.getUrn("urn:li:corpuser:testCountAspect1");
    Urn entityUrn2 = UrnUtils.getUrn("urn:li:corpuser:testCountAspect2");
    Urn entityUrn3 =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:test,testCountAspect3,PROD)");

    CorpUserInfo userInfo1 = AspectGenerationUtils.createCorpUserInfo("test1@test.com");
    CorpUserInfo userInfo2 = AspectGenerationUtils.createCorpUserInfo("test2@test.com");
    DatasetProperties datasetProperties = new DatasetProperties();
    datasetProperties.setDescription("Test dataset");

    SystemMetadata metadata = AspectGenerationUtils.createSystemMetadata();

    // Ingest test aspects
    _entityServiceImpl.ingestAspects(
        opContext,
        entityUrn1,
        List.of(new Pair<>(AspectGenerationUtils.getAspectName(userInfo1), userInfo1)),
        TEST_AUDIT_STAMP,
        metadata);

    _entityServiceImpl.ingestAspects(
        opContext,
        entityUrn2,
        List.of(new Pair<>(AspectGenerationUtils.getAspectName(userInfo2), userInfo2)),
        TEST_AUDIT_STAMP,
        metadata);

    _entityServiceImpl.ingestAspects(
        opContext,
        entityUrn3,
        List.of(
            new Pair<>(AspectGenerationUtils.getAspectName(datasetProperties), datasetProperties)),
        TEST_AUDIT_STAMP,
        metadata);

    List<String> logMessages = new ArrayList<>();

    // Test case 1: No filter - should return count of all aspects
    RestoreIndicesArgs args1 = new RestoreIndicesArgs();
    int count1 = _entityServiceImpl.countAspect(opContext, args1, logMessages::add);
    assertTrue(count1 >= 3, "Should have at least 3 aspects (corpUserInfo x2 + datasetProperties)");

    // Test case 2: urnLike filter - should return count of aspects matching the URN pattern
    RestoreIndicesArgs args2 = new RestoreIndicesArgs();
    args2.urnLike = "%corpuser:testCountAspect%";
    int count2 = _entityServiceImpl.countAspect(opContext, args2, logMessages::add);
    assertTrue(count2 >= 2, "Should have at least 2 corpuser aspects");

    // Test case 3: urnLike + aspectName filter - should return count of matching aspects
    RestoreIndicesArgs args3 = new RestoreIndicesArgs();
    args3.urnLike = "%corpuser:testCountAspect%";
    args3.aspectName = "corpUserInfo";
    int count3 = _entityServiceImpl.countAspect(opContext, args3, logMessages::add);
    assertEquals(count3, 2, "Should have exactly 2 corpUserInfo aspects for testCountAspect users");

    // Test case 4: aspectName filter only
    RestoreIndicesArgs args4 = new RestoreIndicesArgs();
    args4.aspectName = "datasetProperties";
    int count4 = _entityServiceImpl.countAspect(opContext, args4, logMessages::add);
    assertTrue(count4 >= 1, "Should have at least 1 datasetProperties aspect");

    // Verify logger was called
    assertFalse(logMessages.isEmpty(), "Logger should have been called");
  }

  @Nonnull
  protected com.linkedin.entity.Entity createCorpUserEntity(Urn entityUrn, String email)
      throws Exception {
    CorpuserUrn corpuserUrn = CorpuserUrn.createFromUrn(entityUrn);
    com.linkedin.entity.Entity entity = new com.linkedin.entity.Entity();
    Snapshot snapshot = new Snapshot();
    CorpUserSnapshot corpUserSnapshot = new CorpUserSnapshot();
    List<CorpUserAspect> userAspects = new ArrayList<>();
    userAspects.add(CorpUserAspect.create(AspectGenerationUtils.createCorpUserInfo(email)));
    corpUserSnapshot.setAspects(new CorpUserAspectArray(userAspects));
    corpUserSnapshot.setUrn(corpuserUrn);
    snapshot.setCorpUserSnapshot(corpUserSnapshot);
    entity.setValue(snapshot);
    return entity;
  }

  protected <T extends RecordTemplate> Pair<String, RecordTemplate> getAspectRecordPair(
      T aspect, Class<T> clazz) throws Exception {
    final ObjectMapper objectMapper = new ObjectMapper();
    objectMapper.setSerializationInclusion(JsonInclude.Include.NON_NULL);
    int maxSize =
        Integer.parseInt(
            System.getenv()
                .getOrDefault(INGESTION_MAX_SERIALIZED_STRING_LENGTH, MAX_JACKSON_STRING_SIZE));
    objectMapper
        .getFactory()
        .setStreamReadConstraints(StreamReadConstraints.builder().maxStringLength(maxSize).build());
    RecordTemplate recordTemplate =
        RecordUtils.toRecordTemplate(clazz, objectMapper.writeValueAsString(aspect));
    return new Pair<>(AspectGenerationUtils.getAspectName(aspect), recordTemplate);
  }
}
