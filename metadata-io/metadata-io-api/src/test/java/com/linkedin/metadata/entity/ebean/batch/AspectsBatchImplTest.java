package com.linkedin.metadata.entity.ebean.batch;

import static com.linkedin.metadata.Constants.*;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.FabricType;
import com.linkedin.common.Status;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.DataPlatformUrn;
import com.linkedin.common.urn.DatasetUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.ByteString;
import com.linkedin.data.schema.annotation.PathSpecBasedSchemaAnnotationVisitor;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.dataset.DatasetProperties;
import com.linkedin.domain.DomainAssociation;
import com.linkedin.domain.DomainAssociationArray;
import com.linkedin.domain.Domains;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutator;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutatorChain;
import com.linkedin.metadata.aspect.patch.GenericJsonPatch;
import com.linkedin.metadata.aspect.patch.PatchOperationType;
import com.linkedin.metadata.aspect.patch.builder.DatasetPropertiesPatchBuilder;
import com.linkedin.metadata.aspect.patch.builder.DomainsPatchBuilder;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MutationHook;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.models.registry.ConfigEntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistryException;
import com.linkedin.metadata.models.registry.MergedEntityRegistry;
import com.linkedin.metadata.models.registry.SnapshotEntityRegistry;
import com.linkedin.metadata.snapshot.Snapshot;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.mxe.GenericAspect;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import com.linkedin.test.metadata.aspect.batch.TestSystemAspect;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.BeforeTest;
import org.testng.annotations.Test;

public class AspectsBatchImplTest {

  private EntityRegistry testRegistry;
  private CachingAspectRetriever mockAspectRetriever;
  private RetrieverContext retrieverContext;

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @BeforeTest
  public void beforeTest() throws EntityRegistryException {
    PathSpecBasedSchemaAnnotationVisitor.class
        .getClassLoader()
        .setClassAssertionStatus(PathSpecBasedSchemaAnnotationVisitor.class.getName(), false);

    EntityRegistry snapshotEntityRegistry = new SnapshotEntityRegistry();
    EntityRegistry configEntityRegistry =
        new ConfigEntityRegistry(
            Snapshot.class.getClassLoader().getResourceAsStream("AspectsBatchImplTest.yaml"));
    this.testRegistry =
        new MergedEntityRegistry(snapshotEntityRegistry).apply(configEntityRegistry);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @BeforeMethod
  public void setup() {
    this.mockAspectRetriever = mock(CachingAspectRetriever.class);
    when(this.mockAspectRetriever.getEntityRegistry()).thenReturn(testRegistry);
    this.retrieverContext =
        RetrieverContext.builder()
            .searchRetriever(mock(SearchRetriever.class))
            .cachingAspectRetriever(mockAspectRetriever)
            .graphRetriever(mock(GraphRetriever.class))
            .build();
  }

  @Test
  public void buildValidatesWithPrimaryReadPreference() {
    AtomicReference<OperationFingerprint> seen = new AtomicReference<>();
    AspectPayloadValidator validator =
        new AspectPayloadValidator() {
          @Override
          protected Stream<AspectValidationException> validateProposedAspects(
              @Nonnull OperationFingerprint operationContext,
              @Nonnull Collection<? extends BatchItem> mcpItems,
              @Nonnull com.linkedin.metadata.aspect.RetrieverContext retrieverContext) {
            seen.set(operationContext);
            return Stream.empty();
          }

          @Override
          protected Stream<AspectValidationException> validatePreCommitAspects(
              @Nonnull OperationFingerprint operationContext,
              @Nonnull Collection<ChangeMCP> changeMCPs,
              @Nonnull com.linkedin.metadata.aspect.RetrieverContext retrieverContext) {
            return Stream.empty();
          }

          @Override
          public AspectPluginConfig getConfig() {
            return null;
          }

          @Override
          public AspectPayloadValidator setConfig(@Nonnull AspectPluginConfig config) {
            return this;
          }
        };
    EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.getAllAspectPayloadValidators()).thenReturn(List.of(validator));
    CachingAspectRetriever retriever = mock(CachingAspectRetriever.class);
    when(retriever.getEntityRegistry()).thenReturn(registry);
    RetrieverContext context =
        RetrieverContext.builder()
            .searchRetriever(mock(SearchRetriever.class))
            .cachingAspectRetriever(retriever)
            .graphRetriever(mock(GraphRetriever.class))
            .build();
    OperationContext readContext =
        TestOperationContexts.systemContextNoSearchAuthorization()
            .withReadPreference(ReadPreference.READ);

    AspectsBatchImpl.builder().items(List.of()).retrieverContext(context).build(readContext);

    assertNotNull(seen.get());
    assertEquals(
        ((OperationContext) seen.get()).getPrimaryStorageContext().getReadPreference(),
        ReadPreference.PRIMARY);
  }

  @Test
  public void testBuildingKeepsFailsOnRejection() {
    // Both builds keep the caller's choice; buildSkippingRejected goes through build.
    assertTrue(
        AspectsBatchImpl.builder()
            .items(List.of())
            .retrieverContext(retrieverContext)
            .failsOnRejection(true)
            .build(TestOperationContexts.systemContextNoSearchAuthorization())
            .failsOnRejection());
    assertTrue(
        AspectsBatchImpl.builder()
            .items(List.of())
            .retrieverContext(retrieverContext)
            .failsOnRejection(true)
            .buildWithoutValidation()
            .failsOnRejection());
  }

  @Test
  public void toUpsertBatchItemsChangeItemTest() {
    List<ChangeItemImpl> testItems =
        List.of(
            ChangeItemImpl.builder()
                .urn(
                    UrnUtils.getUrn(
                        "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)"))
                .changeType(ChangeType.UPSERT)
                .aspectName(STATUS_ASPECT_NAME)
                .entitySpec(testRegistry.getEntitySpec(DATASET_ENTITY_NAME))
                .aspectSpec(
                    testRegistry
                        .getEntitySpec(DATASET_ENTITY_NAME)
                        .getAspectSpec(STATUS_ASPECT_NAME))
                .auditStamp(AuditStampUtils.createDefaultAuditStamp())
                .recordTemplate(new Status().setRemoved(true))
                .build(mockAspectRetriever),
            ChangeItemImpl.builder()
                .urn(
                    UrnUtils.getUrn(
                        "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_deleted,PROD)"))
                .changeType(ChangeType.UPSERT)
                .aspectName(STATUS_ASPECT_NAME)
                .entitySpec(testRegistry.getEntitySpec(DATASET_ENTITY_NAME))
                .aspectSpec(
                    testRegistry
                        .getEntitySpec(DATASET_ENTITY_NAME)
                        .getAspectSpec(STATUS_ASPECT_NAME))
                .auditStamp(AuditStampUtils.createDefaultAuditStamp())
                .recordTemplate(new Status().setRemoved(false))
                .build(mockAspectRetriever));

    AspectsBatchImpl testBatch =
        AspectsBatchImpl.builder().items(testItems).retrieverContext(retrieverContext).build(null);

    assertEquals(
        testBatch.toUpsertBatchItems(
            OperationFingerprint.EMPTY,
            new HashMap<>(),
            new HashMap<>(),
            (changeMCP, systemAspect) -> systemAspect),
        Pair.of(Map.of(), testItems),
        "Expected noop, pass through with no additional MCPs or changes");
  }

  @Test
  public void buildStripsAppSourceAndSemanticApplyTogether() {
    StringMap properties = new StringMap();
    properties.put(APP_SOURCE, SYSTEM_UPDATE_SOURCE);
    properties.put(SEMANTIC_APPLY_PROPERTY, "true");
    SystemMetadata systemMetadata = new SystemMetadata().setProperties(properties);
    ChangeItemImpl item =
        ChangeItemImpl.builder()
            .urn(
                UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)"))
            .changeType(ChangeType.UPSERT)
            .aspectName(STATUS_ASPECT_NAME)
            .entitySpec(testRegistry.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                testRegistry.getEntitySpec(DATASET_ENTITY_NAME).getAspectSpec(STATUS_ASPECT_NAME))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .recordTemplate(new Status().setRemoved(false))
            .systemMetadata(systemMetadata)
            .build(mockAspectRetriever);

    AspectsBatchImpl.builder().items(List.of(item)).retrieverContext(retrieverContext).build(null);

    StringMap remaining = item.getSystemMetadata().getProperties();
    assertFalse(remaining.containsKey(APP_SOURCE));
    assertFalse(remaining.containsKey(SEMANTIC_APPLY_PROPERTY));
  }

  @Test
  public void buildStripsAVersionSnapshotMarkerFromANonSystemWrite() {
    // Validators and mutation hooks skip marked rows, so a caller must never keep a marker, even
    // when the snapshot feature (and with it the write guard) is off.
    Urn urn = UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)");
    StringMap properties = new StringMap();
    properties.put(VersionSnapshotMarker.SYSTEM_METADATA_KEY, urn.toString());
    properties.put(VersionSnapshotMarker.HEAD_KEY, urn.toString());
    ChangeItemImpl item =
        ChangeItemImpl.builder()
            .urn(urn)
            .changeType(ChangeType.UPSERT)
            .aspectName(STATUS_ASPECT_NAME)
            .entitySpec(testRegistry.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                testRegistry.getEntitySpec(DATASET_ENTITY_NAME).getAspectSpec(STATUS_ASPECT_NAME))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .recordTemplate(new Status().setRemoved(false))
            .systemMetadata(new SystemMetadata().setProperties(properties))
            .build(mockAspectRetriever);

    AspectsBatchImpl.builder().items(List.of(item)).retrieverContext(retrieverContext).build(null);

    assertFalse(VersionSnapshotMarker.isSnapshotRow(item));
    assertFalse(
        item.getSystemMetadata().getProperties().containsKey(VersionSnapshotMarker.HEAD_KEY));
  }

  @Test
  public void buildStripsAspectCreatedFromANonSystemWrite() {
    SystemMetadata systemMetadata =
        new SystemMetadata().setAspectCreated(AuditStampUtils.createDefaultAuditStamp());
    ChangeItemImpl item =
        ChangeItemImpl.builder()
            .urn(
                UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)"))
            .changeType(ChangeType.UPSERT)
            .aspectName(STATUS_ASPECT_NAME)
            .entitySpec(testRegistry.getEntitySpec(DATASET_ENTITY_NAME))
            .aspectSpec(
                testRegistry.getEntitySpec(DATASET_ENTITY_NAME).getAspectSpec(STATUS_ASPECT_NAME))
            .auditStamp(AuditStampUtils.createDefaultAuditStamp())
            .recordTemplate(new Status().setRemoved(false))
            .systemMetadata(systemMetadata)
            .build(mockAspectRetriever);

    AspectsBatchImpl.builder().items(List.of(item)).retrieverContext(retrieverContext).build(null);

    assertFalse(item.getSystemMetadata().hasAspectCreated());
  }

  @Test
  public void anIfMatchPatchOnAMissingAspectIsSkippedWithoutDroppingTheRest() {
    Urn missing =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)");
    Urn created =
        UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_deleted,PROD)");
    PatchItemImpl conditional =
        PatchItemImpl.builder()
            .build(
                new DatasetPropertiesPatchBuilder()
                    .urn(missing)
                    .setDescription("only if present")
                    .ifAspectExists()
                    .build(),
                AuditStampUtils.createDefaultAuditStamp(),
                testRegistry);
    PatchItemImpl plain =
        PatchItemImpl.builder()
            .build(
                new DatasetPropertiesPatchBuilder().urn(created).setDescription("always").build(),
                AuditStampUtils.createDefaultAuditStamp(),
                testRegistry);

    List<ChangeMCP> upserts =
        AspectsBatchImpl.builder()
            .items(List.of(conditional, plain))
            .retrieverContext(retrieverContext)
            .build(null)
            .toUpsertBatchItems(
                OperationFingerprint.EMPTY,
                new HashMap<>(),
                new HashMap<>(),
                (changeMCP, systemAspect) -> systemAspect)
            .getSecond();

    assertTrue(conditional.requiresExistingAspect());
    assertEquals(upserts.size(), 1);
    assertEquals(upserts.get(0).getUrn(), created);
  }

  @Test
  public void toUpsertBatchItemsPatchItemTest() {
    GenericJsonPatch.PatchOp testPatchOp = new GenericJsonPatch.PatchOp();
    testPatchOp.setOp(PatchOperationType.REMOVE.getValue());
    testPatchOp.setPath(
        String.format(
            "/properties/%s", "urn:li:structuredProperty:io.acryl.privacy.retentionTime"));

    List<PatchItemImpl> testItems =
        List.of(
            PatchItemImpl.builder()
                .urn(
                    UrnUtils.getUrn(
                        "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)"))
                .entitySpec(testRegistry.getEntitySpec(DATASET_ENTITY_NAME))
                .aspectName(STRUCTURED_PROPERTIES_ASPECT_NAME)
                .aspectSpec(
                    testRegistry
                        .getEntitySpec(DATASET_ENTITY_NAME)
                        .getAspectSpec(STRUCTURED_PROPERTIES_ASPECT_NAME))
                .patch(
                    GenericJsonPatch.builder()
                        .arrayPrimaryKeys(Map.of("properties", List.of("propertyUrn")))
                        .patch(List.of(testPatchOp))
                        .build()
                        .getJsonPatch())
                .auditStamp(AuditStampUtils.createDefaultAuditStamp())
                .build(retrieverContext.getAspectRetriever().getEntityRegistry()),
            PatchItemImpl.builder()
                .urn(
                    UrnUtils.getUrn(
                        "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_deleted,PROD)"))
                .entitySpec(testRegistry.getEntitySpec(DATASET_ENTITY_NAME))
                .aspectName(STRUCTURED_PROPERTIES_ASPECT_NAME)
                .aspectSpec(
                    testRegistry
                        .getEntitySpec(DATASET_ENTITY_NAME)
                        .getAspectSpec(STRUCTURED_PROPERTIES_ASPECT_NAME))
                .patch(
                    GenericJsonPatch.builder()
                        .arrayPrimaryKeys(Map.of("properties", List.of("propertyUrn")))
                        .patch(List.of(testPatchOp))
                        .build()
                        .getJsonPatch())
                .auditStamp(AuditStampUtils.createDefaultAuditStamp())
                .build(retrieverContext.getAspectRetriever().getEntityRegistry()));

    AspectsBatchImpl testBatch =
        AspectsBatchImpl.builder().items(testItems).retrieverContext(retrieverContext).build(null);

    assertEquals(
        testBatch.toUpsertBatchItems(
            OperationFingerprint.EMPTY,
            new HashMap<>(),
            new HashMap<>(),
            (changeMCP, systemAspect) -> systemAspect),
        Pair.of(
            Map.of(),
            List.of(
                ChangeItemImpl.builder()
                    .urn(
                        UrnUtils.getUrn(
                            "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)"))
                    .changeType(ChangeType.UPSERT)
                    .aspectName(STRUCTURED_PROPERTIES_ASPECT_NAME)
                    .entitySpec(testRegistry.getEntitySpec(DATASET_ENTITY_NAME))
                    .aspectSpec(
                        testRegistry
                            .getEntitySpec(DATASET_ENTITY_NAME)
                            .getAspectSpec(STRUCTURED_PROPERTIES_ASPECT_NAME))
                    .auditStamp(testItems.get(0).getAuditStamp())
                    .recordTemplate(
                        new StructuredProperties()
                            .setProperties(new StructuredPropertyValueAssignmentArray()))
                    .systemMetadata(testItems.get(0).getSystemMetadata())
                    .build(mockAspectRetriever),
                ChangeItemImpl.builder()
                    .urn(
                        UrnUtils.getUrn(
                            "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_deleted,PROD)"))
                    .changeType(ChangeType.UPSERT)
                    .aspectName(STRUCTURED_PROPERTIES_ASPECT_NAME)
                    .entitySpec(testRegistry.getEntitySpec(DATASET_ENTITY_NAME))
                    .aspectSpec(
                        testRegistry
                            .getEntitySpec(DATASET_ENTITY_NAME)
                            .getAspectSpec(STRUCTURED_PROPERTIES_ASPECT_NAME))
                    .auditStamp(testItems.get(1).getAuditStamp())
                    .recordTemplate(
                        new StructuredProperties()
                            .setProperties(new StructuredPropertyValueAssignmentArray()))
                    .systemMetadata(testItems.get(1).getSystemMetadata())
                    .build(mockAspectRetriever))),
        "Expected patch items converted to upsert change items");
  }

  @Test
  public void toUpsertBatchItemsProposedItemTest() {
    AuditStamp auditStamp = AuditStampUtils.createDefaultAuditStamp();
    List<ProposedItem> testItems =
        List.of(
            ProposedItem.builder()
                .build(
                    new MetadataChangeProposal()
                        .setEntityUrn(
                            UrnUtils.getUrn(
                                "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)"))
                        .setAspectName(STATUS_ASPECT_NAME)
                        .setEntityType(DATASET_ENTITY_NAME)
                        .setChangeType(ChangeType.UPSERT)
                        .setAspect(
                            new GenericAspect()
                                .setContentType("application/json")
                                .setValue(
                                    ByteString.copyString(
                                        "{\"foo\":\"bar\",\"removed\":false}",
                                        StandardCharsets.UTF_8))),
                    auditStamp,
                    testRegistry),
            ProposedItem.builder()
                .build(
                    new MetadataChangeProposal()
                        .setEntityUrn(
                            UrnUtils.getUrn(
                                "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_deleted,PROD)"))
                        .setAspectName(STATUS_ASPECT_NAME)
                        .setEntityType(DATASET_ENTITY_NAME)
                        .setChangeType(ChangeType.UPSERT)
                        .setAspect(
                            new GenericAspect()
                                .setContentType("application/json")
                                .setValue(
                                    ByteString.copyString(
                                        "{\"foo\":\"bar\",\"removed\":false}",
                                        StandardCharsets.UTF_8))),
                    auditStamp,
                    testRegistry));

    AspectsBatchImpl testBatch =
        AspectsBatchImpl.builder().items(testItems).retrieverContext(retrieverContext).build(null);

    assertEquals(
        testBatch.toUpsertBatchItems(
            OperationFingerprint.EMPTY,
            new HashMap<>(),
            new HashMap<>(),
            (changeMCP, systemAspect) -> systemAspect),
        Pair.of(
            Map.of(),
            List.of(
                ChangeItemImpl.builder()
                    .urn(
                        UrnUtils.getUrn(
                            "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)"))
                    .changeType(ChangeType.UPSERT)
                    .aspectName(STATUS_ASPECT_NAME)
                    .entitySpec(testRegistry.getEntitySpec(DATASET_ENTITY_NAME))
                    .aspectSpec(
                        testRegistry
                            .getEntitySpec(DATASET_ENTITY_NAME)
                            .getAspectSpec(STATUS_ASPECT_NAME))
                    .auditStamp(auditStamp)
                    .systemMetadata(testItems.get(0).getSystemMetadata())
                    .recordTemplate(new Status().setRemoved(false))
                    .build(mockAspectRetriever),
                ChangeItemImpl.builder()
                    .urn(
                        UrnUtils.getUrn(
                            "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_deleted,PROD)"))
                    .changeType(ChangeType.UPSERT)
                    .aspectName(STATUS_ASPECT_NAME)
                    .entitySpec(testRegistry.getEntitySpec(DATASET_ENTITY_NAME))
                    .aspectSpec(
                        testRegistry
                            .getEntitySpec(DATASET_ENTITY_NAME)
                            .getAspectSpec(STATUS_ASPECT_NAME))
                    .auditStamp(auditStamp)
                    .systemMetadata(testItems.get(1).getSystemMetadata())
                    .recordTemplate(new Status().setRemoved(false))
                    .build(mockAspectRetriever))),
        "Mutation to status aspect");
  }

  @Test(expectedExceptions = ValidationException.class)
  public void toUpsertBatchItemsProposedItemInvalidAspectTest() {
    AuditStamp auditStamp = AuditStampUtils.createDefaultAuditStamp();
    ProposedItem.builder()
        .build(
            new MetadataChangeProposal()
                .setEntityUrn(
                    UrnUtils.getUrn(
                        "urn:li:dataset:(urn:li:dataPlatform:hive,fct_users_created,PROD)"))
                .setAspectName("my-custom-aspect")
                .setEntityType(DATASET_ENTITY_NAME)
                .setChangeType(ChangeType.UPSERT)
                .setAspect(
                    new GenericAspect()
                        .setContentType("application/json")
                        .setValue(
                            ByteString.copyString("{\"foo\":\"bar\"}", StandardCharsets.UTF_8))),
            auditStamp,
            testRegistry);
  }

  @Test
  public void unknownEntityTypeRejectsBatchLikeUnknownAspect() {
    // A sync batch naming an entity type or aspect this registry doesn't know (e.g. sent by a
    // client built for a newer version) is rejected the same way for both, rather than the unknown
    // entity type being dropped silently while the call reports success.
    MetadataChangeProposal known =
        upsert(
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)"),
            STATUS_ASPECT_NAME);
    MetadataChangeProposal unknownEntityType =
        upsert(UrnUtils.getUrn("urn:li:entityFromNewerBuild:x"), STATUS_ASPECT_NAME);
    MetadataChangeProposal unknownAspect =
        upsert(
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)"),
            "aspectFromNewerBuild");

    for (MetadataChangeProposal unknown : List.of(unknownEntityType, unknownAspect)) {
      assertThrows(
          ValidationException.class,
          () ->
              AspectsBatchImpl.builder()
                  .mcps(
                      ImmutableList.of(known, unknown),
                      AuditStampUtils.createDefaultAuditStamp(),
                      retrieverContext));
    }
  }

  @Test
  public void nestedUnknownEntityTypeRejectsBatchLikeUnknownEntityType() {
    // A known entity type whose key nests one this registry doesn't know (e.g. a schema field of a
    // newer version's entity type) is rejected like an unknown entity type, upsert or patch, rather
    // than dropped silently while the call reports success.
    MetadataChangeProposal known =
        upsert(
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)"),
            STATUS_ASPECT_NAME);
    Urn nested = UrnUtils.getUrn("urn:li:schemaField:(urn:li:entityFromNewerBuild:x,col)");

    for (MetadataChangeProposal unknown :
        List.of(upsert(nested, STATUS_ASPECT_NAME), statusPatch(nested))) {
      assertThrows(
          ValidationException.class,
          () ->
              AspectsBatchImpl.builder()
                  .mcps(
                      ImmutableList.of(known, unknown),
                      AuditStampUtils.createDefaultAuditStamp(),
                      retrieverContext));
    }
  }

  @Test
  public void nestedTypeNoNewerVersionRegisteredIsRejectedToo() {
    // Only a newer version's types count as its data on reads, but a write is rejected for any
    // unknown nested type, as for an unknown outer type: a typo is a 400, not dropped as success.
    UnknownDataHandlingsForTests.use(
        TolerantHandling.of(true, true, "entityFromNewerBuild"::equals));
    MetadataChangeProposal known =
        upsert(
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)"),
            STATUS_ASPECT_NAME);
    MetadataChangeProposal typoParent =
        upsert(UrnUtils.getUrn("urn:li:schemaField:(urn:li:datsaet:x,col)"), STATUS_ASPECT_NAME);

    assertThrows(
        ValidationException.class,
        () ->
            AspectsBatchImpl.builder()
                .mcps(
                    ImmutableList.of(known, typoParent),
                    AuditStampUtils.createDefaultAuditStamp(),
                    retrieverContext));
  }

  @Test
  public void urnShapedTextInAStringKeyFieldIsNotANestedType() {
    // datasetKey.name is a string: a name that looks like a urn of an unknown type is just text.
    MetadataChangeProposal urnShapedName =
        upsert(
            UrnUtils.getUrn(
                "urn:li:dataset:(urn:li:dataPlatform:kafka,urn:li:entityFromNewerBuild:x,PROD)"),
            STATUS_ASPECT_NAME);

    AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .mcps(
                ImmutableList.of(urnShapedName),
                AuditStampUtils.createDefaultAuditStamp(),
                retrieverContext)
            .build(null);

    assertEquals(batch.getItems().size(), 1);
  }

  @Test
  public void strictHandlingSkipsNestedUnknownEntityTypeAsBefore() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    MetadataChangeProposal known =
        upsert(
            UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,db.table,PROD)"),
            STATUS_ASPECT_NAME);
    MetadataChangeProposal nested =
        upsert(
            UrnUtils.getUrn("urn:li:schemaField:(urn:li:entityFromNewerBuild:x,col)"),
            STATUS_ASPECT_NAME);

    AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .mcps(
                ImmutableList.of(known, nested),
                AuditStampUtils.createDefaultAuditStamp(),
                retrieverContext)
            .build(null);

    assertEquals(batch.getItems().size(), 1);
  }

  private static MetadataChangeProposal statusPatch(Urn urn) {
    return new MetadataChangeProposal()
        .setEntityUrn(urn)
        .setEntityType(urn.getEntityType())
        .setAspectName(STATUS_ASPECT_NAME)
        .setChangeType(ChangeType.PATCH)
        .setAspect(
            new GenericAspect()
                .setContentType("application/json-patch+json")
                .setValue(
                    ByteString.copyString(
                        "[{\"op\":\"add\",\"path\":\"/removed\",\"value\":true}]",
                        StandardCharsets.UTF_8)));
  }

  @Test
  public void strictHandlingValidatesUrnBeforeEntityType() {
    // Strict handling keeps the original order: urn validation fails first, with the
    // IllegalArgumentException batch building skips, instead of a ValidationException.
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    Urn unknownEntityType = UrnUtils.getUrn("urn:li:entityFromNewerBuild:x");

    assertThrows(
        IllegalArgumentException.class,
        () ->
            DeleteItemImpl.builder()
                .urn(unknownEntityType)
                .aspectName(STATUS_ASPECT_NAME)
                .auditStamp(AuditStampUtils.createDefaultAuditStamp())
                .build(mockAspectRetriever));
  }

  private static MetadataChangeProposal upsert(Urn urn, String aspectName) {
    return new MetadataChangeProposal()
        .setEntityUrn(urn)
        .setEntityType(urn.getEntityType())
        .setAspectName(aspectName)
        .setChangeType(ChangeType.UPSERT)
        .setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)));
  }

  @Test
  public void singleInvalidDoesntBreakBatch() {
    MetadataChangeProposal proposal1 =
        new DatasetPropertiesPatchBuilder()
            .urn(new DatasetUrn(new DataPlatformUrn("platform"), "name", FabricType.PROD))
            .setDescription("something")
            .setName("name")
            .addCustomProperty("prop1", "propVal1")
            .addCustomProperty("prop2", "propVal2")
            .build();
    MetadataChangeProposal proposal2 =
        new MetadataChangeProposal()
            .setEntityType(DATASET_ENTITY_NAME)
            .setAspectName(DATASET_PROPERTIES_ASPECT_NAME)
            .setAspect(GenericRecordUtils.serializeAspect(new DatasetProperties()))
            .setChangeType(ChangeType.UPSERT);

    AspectsBatchImpl testBatch =
        AspectsBatchImpl.builder()
            .mcps(
                ImmutableList.of(proposal1, proposal2),
                AuditStampUtils.createDefaultAuditStamp(),
                retrieverContext)
            .retrieverContext(retrieverContext)
            .build(null);

    assertEquals(
        testBatch
            .toUpsertBatchItems(
                OperationFingerprint.EMPTY,
                new HashMap<>(),
                new HashMap<>(),
                (changeMCP, systemAspect) -> systemAspect)
            .getSecond()
            .size(),
        1,
        "Expected 1 valid mcp to be passed through.");
  }

  private static MetadataChangeProposal statusProposal(String name, String attributedActor) {
    MetadataChangeProposal mcp =
        new MetadataChangeProposal()
            .setEntityUrn(new DatasetUrn(new DataPlatformUrn("platform"), name, FabricType.PROD))
            .setEntityType(DATASET_ENTITY_NAME)
            .setAspectName(STATUS_ASPECT_NAME)
            .setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)))
            .setChangeType(ChangeType.UPSERT);
    if (attributedActor != null) {
      AttributedActorHeaders.stamp(mcp, attributedActor);
    }
    return mcp;
  }

  private static AuditStamp systemAuditStamp() {
    return AuditStampUtils.createAuditStamp(SYSTEM_ACTOR);
  }

  @Test
  public void mixedActorsInOneBatch() {
    AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .mcps(
                List.of(
                    statusProposal("a", "urn:li:corpuser:alice"),
                    statusProposal("b", "urn:li:corpuser:bob"),
                    statusProposal("c", null)),
                systemAuditStamp(),
                retrieverContext,
                false,
                true)
            .build(null);

    List<BatchItem> items = List.copyOf(batch.getItems());
    assertEquals(items.get(0).getAuditStamp().getActor().toString(), "urn:li:corpuser:alice");
    assertEquals(items.get(0).getAuditStamp().getImpersonator().toString(), SYSTEM_ACTOR);
    assertEquals(items.get(1).getAuditStamp().getActor().toString(), "urn:li:corpuser:bob");
    assertEquals(items.get(1).getAuditStamp().getImpersonator().toString(), SYSTEM_ACTOR);
    assertEquals(items.get(2).getAuditStamp().getActor().toString(), SYSTEM_ACTOR);
  }

  @Test
  public void patchItemCarriesAttributedActor() {
    MetadataChangeProposal patch =
        new DatasetPropertiesPatchBuilder()
            .urn(new DatasetUrn(new DataPlatformUrn("platform"), "name", FabricType.PROD))
            .setDescription("something")
            .build();
    AttributedActorHeaders.stamp(patch, "urn:li:corpuser:alice");

    AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .mcps(List.of(patch), systemAuditStamp(), retrieverContext, false, true)
            .build(null);

    BatchItem item = batch.getItems().iterator().next();
    assertEquals(item.getClass(), PatchItemImpl.class);
    assertEquals(item.getAuditStamp().getActor().toString(), "urn:li:corpuser:alice");
  }

  @Test
  public void fourArgOverloadDoesNotTrustHeader() {
    AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .mcps(
                List.of(statusProposal("a", "urn:li:corpuser:alice")),
                systemAuditStamp(),
                retrieverContext,
                false)
            .build(null);

    assertEquals(
        batch.getItems().iterator().next().getAuditStamp().getActor().toString(), SYSTEM_ACTOR);
  }

  private static MetadataChangeProposal datasetStatus(String name) {
    return new MetadataChangeProposal()
        .setEntityUrn(new DatasetUrn(new DataPlatformUrn("platform"), name, FabricType.PROD))
        .setEntityType(DATASET_ENTITY_NAME)
        .setAspectName(STATUS_ASPECT_NAME)
        .setAspect(GenericRecordUtils.serializeAspect(new Status().setRemoved(false)))
        .setChangeType(ChangeType.UPSERT);
  }

  /** Fails every proposal for a dataset named "rejected*" and filters out "filtered*" ones. */
  private void registerNameBasedValidator() {
    AspectPayloadValidator validator =
        new AspectPayloadValidator() {
          @Override
          protected Stream<AspectValidationException> validateProposedAspects(
              @Nonnull OperationFingerprint operationContext,
              @Nonnull Collection<? extends BatchItem> mcpItems,
              @Nonnull com.linkedin.metadata.aspect.RetrieverContext retrieverContext) {
            return mcpItems.stream()
                .flatMap(
                    item -> {
                      String name = item.getUrn().getEntityKey().get(1);
                      if (name.startsWith("rejected")) {
                        return Stream.of(AspectValidationException.forItem(item, "bad"));
                      }
                      if (name.startsWith("filtered")) {
                        return Stream.of(AspectValidationException.forFilter(item, "skip"));
                      }
                      return Stream.empty();
                    });
          }

          @Override
          protected Stream<AspectValidationException> validatePreCommitAspects(
              @Nonnull OperationFingerprint operationContext,
              @Nonnull Collection<ChangeMCP> changeMCPs,
              @Nonnull com.linkedin.metadata.aspect.RetrieverContext retrieverContext) {
            return Stream.empty();
          }

          @Override
          public AspectPluginConfig getConfig() {
            return AspectPluginConfig.builder()
                .className("nameBasedValidator")
                .enabled(true)
                .supportedOperations(List.of("UPSERT"))
                .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                .build();
          }

          @Override
          public AspectPayloadValidator setConfig(@Nonnull AspectPluginConfig config) {
            return this;
          }
        };
    EntityRegistry registry = spy(testRegistry);
    doReturn(List.of(validator)).when(registry).getAllAspectPayloadValidators();
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(registry);
  }

  @Test
  public void mcpsRecordingRejectedKeepsProposalsThatCannotBeBuilt() {
    MetadataChangeProposal valid = datasetStatus("valid");
    MetadataChangeProposal malformedUrn =
        datasetStatus("malformed")
            .setEntityUrn(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,t,invalid)"));
    MetadataChangeProposal unknownAspect = datasetStatus("unknown").setAspectName("INVALID");

    AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .mcpsRecordingRejected(
                List.of(valid, malformedUrn, unknownAspect),
                AuditStampUtils.createDefaultAuditStamp(),
                retrieverContext,
                false,
                false)
            .buildSkippingRejected(null);

    assertEquals(batch.getItems().size(), 1);
    assertEquals(
        batch.getRejectedProposals().stream().map(Pair::getFirst).toList(),
        List.of(malformedUrn, unknownAspect));
  }

  @Test
  public void mcpsRecordsTheProposalsItSkips() {
    MetadataChangeProposal valid = datasetStatus("valid");
    MetadataChangeProposal malformedUrn =
        datasetStatus("malformed")
            .setEntityUrn(
                UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,t,not_a_fabric_type)"));

    AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .mcps(
                List.of(valid, malformedUrn),
                AuditStampUtils.createDefaultAuditStamp(),
                retrieverContext)
            .build(null);

    assertEquals(batch.getItems().size(), 1);
    assertEquals(
        batch.getRejectedProposals().stream().map(Pair::getFirst).toList(), List.of(malformedUrn));
  }

  @Test
  public void mcpsStaysLenientUntilACallerAsksToFail() {
    // Upgrade and bootstrap steps build batches this way and rely on invalid proposals (e.g.
    // legacy rows) being skipped; only API-facing callers opt into throwIfAllRejected.
    MetadataChangeProposal malformedUrn =
        datasetStatus("malformed")
            .setEntityUrn(
                UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,t,not_a_fabric_type)"));

    AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .mcps(
                List.of(malformedUrn), AuditStampUtils.createDefaultAuditStamp(), retrieverContext)
            .build(null);

    assertTrue(batch.getItems().isEmpty());
    assertThrows(IllegalArgumentException.class, batch::throwIfAllRejected);
  }

  @Test
  public void buildSkippingRejectedRejectsFatalProposalsAndDropsFilteredOnes() {
    registerNameBasedValidator();
    MetadataChangeProposal kept = datasetStatus("kept");
    MetadataChangeProposal rejected = datasetStatus("rejected");
    MetadataChangeProposal filtered = datasetStatus("filtered");

    AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .mcpsRecordingRejected(
                List.of(kept, rejected, filtered),
                AuditStampUtils.createDefaultAuditStamp(),
                retrieverContext,
                false,
                false)
            .buildSkippingRejected(null);

    assertEquals(
        batch.getItems().stream()
            .map(item -> ((MCPItem) item).getMetadataChangeProposal())
            .toList(),
        List.of(kept));
    assertEquals(batch.getRejectedProposals().size(), 1);
    assertSame(batch.getRejectedProposals().get(0).getFirst(), rejected);
    assertTrue(batch.getRejectedProposals().get(0).getSecond() instanceof ValidationException);
  }

  @Test
  public void rejectedProposalsJsonNamesEveryOneAndDescriptionIsCapped() throws Exception {
    List<Pair<MetadataChangeProposal, Exception>> rejected = new ArrayList<>();
    for (int i = 0; i < 12; i++) {
      rejected.add(
          Pair.of(datasetStatus("rejected" + i), new IllegalArgumentException("bad " + i + "; x")));
    }
    rejected.add(Pair.of(datasetStatus("long"), new IllegalArgumentException("x".repeat(10_000))));
    AspectsBatchImpl batch =
        AspectsBatchImpl.builder()
            .retrieverContext(retrieverContext)
            .rejectedProposals(rejected)
            .buildWithoutValidation();

    JsonNode json = new ObjectMapper().readTree(batch.rejectedProposalsJson());
    assertEquals(json.size(), 13);
    for (int i = 0; i < 12; i++) {
      assertEquals(
          json.get(i).get("urn").asText(), datasetStatus("rejected" + i).getEntityUrn().toString());
      assertEquals(json.get(i).get("aspectName").asText(), "status");
      assertEquals(json.get(i).get("reason").asText(), "bad " + i + "; x");
    }
    assertTrue(json.get(12).get("reason").asText().length() < 1_000);

    // An error message names only the first ten.
    String described = batch.describeRejectedProposals();
    assertTrue(described.contains("rejected9,PROD) status: bad 9"));
    assertFalse(described.contains("rejected10,"));
    assertTrue(described.endsWith("; and 3 more"));
  }

  @Test(expectedExceptions = ValidationException.class)
  public void buildStillFailsTheWholeBatch() {
    registerNameBasedValidator();

    AspectsBatchImpl.builder()
        .mcps(
            List.of(datasetStatus("kept"), datasetStatus("rejected")),
            AuditStampUtils.createDefaultAuditStamp(),
            retrieverContext)
        .build(null);
  }

  /** Counts the writes to a dataset's properties, as one that builds on the write before it. */
  private static class CountingHook extends MutationHook {
    private final boolean beforeNextWrite;
    private final List<Integer> itemsPerCall = new ArrayList<>();

    private CountingHook(boolean beforeNextWrite) {
      this.beforeNextWrite = beforeNextWrite;
    }

    @Override
    public boolean mutatesBeforeNextWriteInBatch() {
      return beforeNextWrite;
    }

    @Override
    protected Stream<Pair<ChangeMCP, Boolean>> writeMutation(
        @Nonnull OperationFingerprint operationContext,
        @Nonnull Collection<ChangeMCP> changeMCPS,
        @Nonnull com.linkedin.metadata.aspect.RetrieverContext retrieverContext) {
      itemsPerCall.add(changeMCPS.size());
      return changeMCPS.stream()
          .map(
              item -> {
                ChangeMCP previous = item.getPreviousInBatch();
                int count = previous == null ? 0 : writeCount(previous);
                StringMap custom = new StringMap();
                custom.put("writes", String.valueOf(count + 1));
                item.getAspect(DatasetProperties.class).setCustomProperties(custom);
                return Pair.of(item, true);
              });
    }

    @Nonnull
    @Override
    public AspectPluginConfig getConfig() {
      return AspectPluginConfig.builder()
          .className(CountingHook.class.getName())
          .enabled(true)
          .supportedOperations(List.of("UPSERT"))
          .supportedEntityAspectNames(
              List.of(
                  AspectPluginConfig.EntityAspectName.builder()
                      .entityName(DATASET_ENTITY_NAME)
                      .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
                      .build()))
          .build();
    }

    @Override
    public CountingHook setConfig(@Nonnull AspectPluginConfig config) {
      return this;
    }
  }

  private static int writeCount(ChangeMCP item) {
    return Integer.parseInt(
        item.getAspect(DatasetProperties.class).getCustomProperties().get("writes"));
  }

  private List<ChangeMCP> writeInOneBatch(MutationHook hook, BatchItem... items) {
    EntityRegistry registry = spy(testRegistry);
    doReturn(List.of(hook)).when(registry).getAllMutationHooks();
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(registry);
    return AspectsBatchImpl.builder()
        .items(List.of(items))
        .retrieverContext(retrieverContext)
        .build(null)
        .toUpsertBatchItems(
            OperationFingerprint.EMPTY,
            new HashMap<>(),
            new HashMap<>(),
            (changeMCP, systemAspect) -> systemAspect)
        .getSecond();
  }

  private ChangeItemImpl propertiesUpsert(Urn urn, String description) {
    return ChangeItemImpl.builder()
        .urn(urn)
        .changeType(ChangeType.UPSERT)
        .aspectName(DATASET_PROPERTIES_ASPECT_NAME)
        .auditStamp(AuditStampUtils.createDefaultAuditStamp())
        .recordTemplate(new DatasetProperties().setDescription(description))
        .build(mockAspectRetriever);
  }

  private PatchItemImpl namePatch(Urn urn, String name) {
    return PatchItemImpl.builder()
        .build(
            new DatasetPropertiesPatchBuilder().urn(urn).setName(name).build(),
            AuditStampUtils.createDefaultAuditStamp(),
            testRegistry);
  }

  private static final Urn FIRST_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,first,PROD)");
  private static final Urn SECOND_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,second,PROD)");

  @Test
  public void laterWriteInABatchBuildsOnWhatTheHookMadeOfTheEarlierOne() {
    CountingHook hook = new CountingHook(true);

    List<ChangeMCP> written =
        writeInOneBatch(
            hook,
            propertiesUpsert(FIRST_DATASET, "kept"),
            propertiesUpsert(SECOND_DATASET, "alone"),
            namePatch(FIRST_DATASET, "patched"),
            propertiesUpsert(FIRST_DATASET, "last"));

    assertEquals(
        written.stream().map(AspectsBatchImplTest::writeCount).toList(), List.of(1, 1, 2, 3));
    DatasetProperties patched = written.get(2).getAspect(DatasetProperties.class);
    assertEquals(patched.getDescription(), "kept");
    assertEquals(patched.getName(), "patched");
    assertSame(written.get(2).getPreviousInBatch(), written.get(0));
    assertEquals(
        hook.itemsPerCall.stream().mapToInt(Integer::intValue).sum(), 4, "each write once");
  }

  @Test
  public void retryOfABatchRunsTheHookOnTheWriteAsItWasSent() {
    ChangeItemImpl sent = propertiesUpsert(FIRST_DATASET, "sent");

    ChangeMCP written = writeInOneBatch(new CountingHook(true), sent).get(0);

    assertEquals(writeCount(written), 1);
    assertEquals(sent.getRecordTemplate(), new DatasetProperties().setDescription("sent"));
    written.getSystemMetadata().setSchemaVersion(99L);
    assertNotEquals(sent.getSystemMetadata().getSchemaVersion(), 99L);
  }

  @Test
  public void hooksThatDoNotAskForItStillRunOnTheWholeBatch() {
    CountingHook hook = new CountingHook(false);

    List<ChangeMCP> written =
        writeInOneBatch(
            hook, propertiesUpsert(FIRST_DATASET, "a"), propertiesUpsert(FIRST_DATASET, "b"));

    assertEquals(hook.itemsPerCall, List.of(2));
    written.forEach(item -> assertNull(item.getPreviousInBatch()));
  }

  private static final Urn PATCHED_DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,patched,PROD)");
  private static final Urn DOMAIN_A = UrnUtils.getUrn("urn:li:domain:a");
  private static final Urn DOMAIN_B = UrnUtils.getUrn("urn:li:domain:b");

  @Test
  public void patchOnAStoredV1RowAppliesToTheUpgradedValue() {
    BackfillDomainAssociations mutator = registerDomainsMigration();
    TestSystemAspect stored = storedDomains(null);

    ChangeMCP upsert = patchDomains(stored, addDomainB(null));

    assertEquals(associatedDomains(upsert), List.of(DOMAIN_A, DOMAIN_B));
    assertEquals(upsert.getSystemMetadata().getSchemaVersion(), 2L);
    assertEquals(mutator.calls, 1);
    assertFalse(((Domains) stored.getRecordTemplate()).hasDomainAssociations());
    assertFalse(stored.getSystemMetadata().hasSchemaVersion());
  }

  @Test
  public void patchLabelledBelowTheUpgradedVersionIsRelabelled() {
    registerDomainsMigration();

    ChangeMCP upsert =
        patchDomains(storedDomains(null), addDomainB(new SystemMetadata().setSchemaVersion(1L)));

    assertEquals(upsert.getSystemMetadata().getSchemaVersion(), 2L);
  }

  @Test
  public void patchOnACurrentRowIsNotUpgraded() {
    BackfillDomainAssociations mutator = registerDomainsMigration();

    ChangeMCP upsert = patchDomains(storedDomains(2L), addDomainB(null));

    assertEquals(associatedDomains(upsert), List.of(DOMAIN_B));
    assertEquals(mutator.calls, 0);
  }

  @Test
  public void patchWithoutMigrationMutatorsUsesTheStoredValue() {
    useDomainsRegistry(List.of());

    ChangeMCP upsert = patchDomains(storedDomains(null), addDomainB(null));

    assertEquals(associatedDomains(upsert), List.of(DOMAIN_B));
  }

  private BackfillDomainAssociations registerDomainsMigration() {
    BackfillDomainAssociations mutator = new BackfillDomainAssociations();
    AspectMigrationMutatorChain chain = new AspectMigrationMutatorChain(List.of(mutator));
    chain.setConfig(
        AspectPluginConfig.builder()
            .className(AspectMigrationMutatorChain.class.getName())
            .enabled(true)
            .supportedOperations(List.of("*"))
            .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
            .build());
    useDomainsRegistry(List.of(chain));
    return mutator;
  }

  /** The test registry has no {@code domains} aspect on datasets; use the full one. */
  private void useDomainsRegistry(List<MutationHook> mutationHooks) {
    EntityRegistry registry = spy(TestOperationContexts.defaultEntityRegistry());
    doReturn(mutationHooks).when(registry).getAllMutationHooks();
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(registry);
  }

  /** Stored row with {@code domains: [A]} and no associations, as written before v2. */
  private TestSystemAspect storedDomains(Long schemaVersion) {
    SystemMetadata systemMetadata = new SystemMetadata();
    if (schemaVersion != null) {
      systemMetadata.setSchemaVersion(schemaVersion);
    }
    return TestSystemAspect.builder()
        .urn(PATCHED_DATASET)
        .entitySpec(registry().getEntitySpec(DATASET_ENTITY_NAME))
        .aspectSpec(
            registry().getEntitySpec(DATASET_ENTITY_NAME).getAspectSpec(DOMAINS_ASPECT_NAME))
        .recordTemplate(new Domains().setDomains(new UrnArray(DOMAIN_A)))
        .systemMetadata(systemMetadata)
        .build();
  }

  private static MetadataChangeProposal addDomainB(SystemMetadata systemMetadata) {
    MetadataChangeProposal mcp =
        new DomainsPatchBuilder().urn(PATCHED_DATASET).addDomain(DOMAIN_B, null).build();
    return systemMetadata == null ? mcp : mcp.setSystemMetadata(systemMetadata);
  }

  private ChangeMCP patchDomains(TestSystemAspect stored, MetadataChangeProposal patch) {
    PatchItemImpl item =
        PatchItemImpl.builder().build(patch, AuditStampUtils.createDefaultAuditStamp(), registry());
    Map<String, Map<String, SystemAspect>> latest = new HashMap<>();
    latest.put(PATCHED_DATASET.toString(), new HashMap<>(Map.of(DOMAINS_ASPECT_NAME, stored)));
    List<ChangeMCP> upserts =
        AspectsBatchImpl.builder()
            .items(List.of(item))
            .retrieverContext(retrieverContext)
            .build(null)
            .toUpsertBatchItems(
                OperationFingerprint.EMPTY,
                latest,
                new HashMap<>(),
                (changeMCP, systemAspect) -> systemAspect)
            .getSecond();
    assertEquals(upserts.size(), 1);
    return upserts.get(0);
  }

  private EntityRegistry registry() {
    return mockAspectRetriever.getEntityRegistry();
  }

  private static List<Urn> associatedDomains(ChangeMCP upsert) {
    return new Domains(upsert.getRecordTemplate().data())
        .getDomainAssociations().stream().map(DomainAssociation::getDomain).toList();
  }

  /** v1 → v2: fills {@code domainAssociations} from {@code domains}. */
  private static class BackfillDomainAssociations extends AspectMigrationMutator {
    private int calls;

    @Nonnull
    @Override
    public String getAspectName() {
      return DOMAINS_ASPECT_NAME;
    }

    @Override
    public long getSourceVersion() {
      return 1L;
    }

    @Override
    public long getTargetVersion() {
      return 2L;
    }

    @Override
    protected RecordTemplate transform(
        @Nonnull RecordTemplate sourceAspect,
        @Nonnull com.linkedin.metadata.aspect.RetrieverContext context) {
      calls++;
      Domains domains = new Domains(sourceAspect.data());
      DomainAssociationArray associations = new DomainAssociationArray();
      domains.getDomains().forEach(d -> associations.add(new DomainAssociation().setDomain(d)));
      return domains.setDomainAssociations(associations);
    }
  }

  /** Converts unsupported to status aspect */
  @Getter
  @Setter
  @Accessors(chain = true)
  public static class TestMutator extends MutationHook {
    private AspectPluginConfig config;

    @Override
    protected Stream<MCPItem> proposalMutation(
        @Nonnull OperationFingerprint operationContext,
        @Nonnull Collection<MCPItem> mcpItems,
        @Nonnull com.linkedin.metadata.aspect.RetrieverContext retrieverContext) {
      return mcpItems.stream()
          .peek(
              item ->
                  item.getMetadataChangeProposal()
                      .setAspectName(STATUS_ASPECT_NAME)
                      .setAspect(
                          GenericRecordUtils.serializeAspect(new Status().setRemoved(false))));
    }
  }
}
