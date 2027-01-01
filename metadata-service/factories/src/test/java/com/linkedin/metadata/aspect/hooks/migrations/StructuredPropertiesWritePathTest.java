package com.linkedin.metadata.aspect.hooks.migrations;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.testng.Assert.assertEquals;

import com.datahub.util.RecordUtils;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.Status;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutatorChain;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MutationHook;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.entity.EntityServiceAspectRetriever;
import com.linkedin.metadata.entity.EntityServiceImpl;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.entity.ebean.PassThroughScopedTransactionFactory;
import com.linkedin.metadata.entity.ebean.PlainAspectTableResolver;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.storage.PrimaryStorageResolver;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.structuredproperties.hooks.StructuredPropertiesAssignmentMutator;
import com.linkedin.metadata.structuredproperties.hooks.StructuredPropertiesSyncMutator;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.structured.AttributedPropertyValue;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.ebean.Database;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Writes to an asset's structured properties, through the real write path with the migration and
 * the hook that keeps each source's values.
 */
public class StructuredPropertiesWritePathTest {

  private static final Urn DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,migrated,PROD)");
  private static final Urn ACTIVE = UrnUtils.getUrn("urn:li:structuredProperty:active");
  private static final Urn SOFT_DELETED = UrnUtils.getUrn("urn:li:structuredProperty:softDeleted");
  private static final Urn AUTOMATION = UrnUtils.getUrn("urn:li:dataHubAction:automation");

  private Database server;
  private EbeanAspectDao aspectDao;
  private EntityServiceImpl entityService;
  private OperationContext opContext;

  @DataProvider
  public Object[][] migrationEnabled() {
    return new Object[][] {{true}, {false}};
  }

  /** As sent by the migration job. Reads hide the values of a soft-deleted property. */
  @Test(dataProvider = "migrationEnabled")
  public void emptyPatchBackfillsEveryStoredValue(boolean migrationEnabled) {
    setUp(migrationEnabled);
    define(ACTIVE);
    define(SOFT_DELETED);
    ingest(proposal(SOFT_DELETED, STATUS_ASPECT_NAME, new Status().setRemoved(true)));
    MetadataAttribution attribution =
        new MetadataAttribution()
            .setSource(AUTOMATION)
            .setActor(UrnUtils.getUrn("urn:li:corpuser:datahub"))
            .setTime(1L);
    storeUnmigrated(
        new StructuredProperties()
            .setProperties(
                new StructuredPropertyValueAssignmentArray(
                    assignment(ACTIVE, "30 days").setAttribution(attribution),
                    assignment(SOFT_DELETED, "hidden"))));

    ingest(
        new MetadataChangeProposal()
            .setEntityUrn(DATASET)
            .setEntityType(DATASET.getEntityType())
            .setAspectName(STRUCTURED_PROPERTIES_ASPECT_NAME)
            .setChangeType(ChangeType.PATCH)
            .setAspect(GenericRecordUtils.serializePatch(JsonNodeFactory.instance.arrayNode())));

    EntityAspect row = storedRow();
    Map<Urn, StructuredPropertyValueAssignment> stored =
        RecordUtils.toRecordTemplate(StructuredProperties.class, row.getMetadata())
            .getProperties()
            .stream()
            .collect(
                Collectors.toMap(
                    StructuredPropertyValueAssignment::getPropertyUrn, Function.identity()));
    assertEquals(stored.keySet(), Set.of(ACTIVE, SOFT_DELETED));
    assertBackfilled(
        stored.get(ACTIVE),
        new AttributedPropertyValue()
            .setValue(PrimitivePropertyValue.create("30 days"))
            .setAttribution(attribution));
    assertBackfilled(
        stored.get(SOFT_DELETED),
        new AttributedPropertyValue().setValue(PrimitivePropertyValue.create("hidden")));
    assertEquals(
        RecordUtils.toRecordTemplate(SystemMetadata.class, row.getSystemMetadata())
            .getSchemaVersion(),
        3L);
  }

  @Test(dataProvider = "migrationEnabled")
  public void retryKeepsAValueSetInTheUiSinceTheFirstAttempt(boolean migrationEnabled) {
    setUp(migrationEnabled);
    define(ACTIVE);
    AspectsBatchImpl ingestion = batch(properties(assignment(ACTIVE, "90 days")));

    ingest(ingestion);
    ingest(properties(uiAssignment("30 days")));
    ingest(ingestion);

    assertKeepsBothAndShowsTheUiValue();
  }

  @Test(dataProvider = "migrationEnabled")
  public void writeLabelledWithTheOldSchemaVersionKeepsAValueSetInTheUi(boolean migrationEnabled) {
    setUp(migrationEnabled);
    define(ACTIVE);
    ingest(properties(uiAssignment("30 days")));

    ingest(
        properties(assignment(ACTIVE, "90 days"))
            .setSystemMetadata(new SystemMetadata().setSchemaVersion(2L)));

    assertKeepsBothAndShowsTheUiValue();
    assertEquals(
        RecordUtils.toRecordTemplate(SystemMetadata.class, storedRow().getSystemMetadata())
            .getSchemaVersion(),
        migrationEnabled ? 3L : 2L);
  }

  private void assertKeepsBothAndShowsTheUiValue() {
    StructuredPropertyValueAssignment stored =
        RecordUtils.toRecordTemplate(StructuredProperties.class, storedRow().getMetadata())
            .getProperties()
            .get(0);
    assertEquals(stored.getValues(), assignment(ACTIVE, "30 days").getValues());
    assertEquals(
        stored.getAllAttributedValues().stream()
            .map(AttributedPropertyValue::getValue)
            .map(PrimitivePropertyValue::getString)
            .toList(),
        List.of("30 days", "90 days"));
  }

  private static StructuredPropertyValueAssignment uiAssignment(String value) {
    return assignment(ACTIVE, value)
        .setAttribution(
            new MetadataAttribution()
                .setSource(StructuredPropertyUtils.UI_SOURCE_URN)
                .setActor(UrnUtils.getUrn("urn:li:corpuser:datahub"))
                .setTime(1L));
  }

  private static MetadataChangeProposal properties(StructuredPropertyValueAssignment assignment) {
    return proposal(
        DATASET,
        STRUCTURED_PROPERTIES_ASPECT_NAME,
        new StructuredProperties()
            .setProperties(new StructuredPropertyValueAssignmentArray(assignment)));
  }

  private EntityAspect storedRow() {
    return aspectDao.getAspect(opContext, DATASET.toString(), STRUCTURED_PROPERTIES_ASPECT_NAME, 0);
  }

  private void setUp(boolean migrationEnabled) {
    server = EbeanTestUtils.createTestServer(getClass().getSimpleName() + "_" + UUID.randomUUID());
    aspectDao =
        new EbeanAspectDao(
            PrimaryStorageResolver.forSingleEbeanDatabase(server),
            EbeanConfiguration.testDefault,
            null,
            List.of(),
            null,
            new PlainAspectTableResolver(),
            new PassThroughScopedTransactionFactory(server));
    entityService =
        new EntityServiceImpl(
            aspectDao,
            mock(EventProducer.class),
            new PreProcessHooks(),
            new EntityServiceConfiguration(),
            mock(MetricUtils.class));
    entityService.setUpdateIndicesService(mock(UpdateIndicesService.class));

    AspectMigrationMutatorChain chain =
        new AspectMigrationMutatorChain(
            migrationEnabled ? List.of(new StructuredPropertiesMigrationMutator()) : List.of());
    chain.setConfig(
        AspectPluginConfig.builder()
            .className(AspectMigrationMutatorChain.class.getName())
            .enabled(true)
            .supportedOperations(List.of("*"))
            .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
            .build());
    AspectPluginConfig hookConfig =
        AspectPluginConfig.builder()
            .className(MutationHook.class.getName())
            .enabled(true)
            .supportedOperations(List.of("UPSERT", "PATCH"))
            .supportedEntityAspectNames(
                List.of(
                    AspectPluginConfig.EntityAspectName.builder()
                        .entityName("*")
                        .aspectName(STRUCTURED_PROPERTIES_ASPECT_NAME)
                        .build()))
            .build();
    MutationHook assignmentHook =
        new StructuredPropertiesAssignmentMutator()
            .setDropMissingPropertyValuesWithWarning(true)
            .setConfig(hookConfig);
    MutationHook syncHook = new StructuredPropertiesSyncMutator().setConfig(hookConfig);
    EntityRegistry registry = spy(TestOperationContexts.defaultEntityRegistry());
    doReturn(List.of(chain, assignmentHook, syncHook)).when(registry).getAllMutationHooks();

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
  }

  private static void assertBackfilled(
      StructuredPropertyValueAssignment entry, AttributedPropertyValue expected) {
    assertEquals(entry.getAllAttributedValues().size(), 1);
    assertEquals(
        RecordUtils.toJsonString(entry.getAllAttributedValues().get(0)),
        RecordUtils.toJsonString(expected));
  }

  private void define(Urn property) {
    ingest(
        proposal(
            property,
            STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
            new StructuredPropertyDefinition()
                .setQualifiedName(property.getId())
                .setValueType(UrnUtils.getUrn("urn:li:dataType:datahub.string"))
                .setEntityTypes(
                    new UrnArray(UrnUtils.getUrn("urn:li:entityType:datahub.dataset")))));
  }

  /** Writes {@code properties} through the service, then rewrites the row as it was before v2. */
  private void storeUnmigrated(StructuredProperties properties) {
    ingest(proposal(DATASET, STRUCTURED_PROPERTIES_ASPECT_NAME, properties));
    int updated =
        server
            .sqlUpdate(
                "UPDATE metadata_aspect_v2 SET metadata = :metadata, systemmetadata = :sm"
                    + " WHERE urn = :urn AND aspect = :aspect AND version = 0")
            .setParameter("metadata", RecordUtils.toJsonString(properties))
            .setParameter(
                "sm",
                RecordUtils.toJsonString(
                    new SystemMetadata().setRunId("no-run-id-provided").setLastObserved(1L)))
            .setParameter("urn", DATASET.toString())
            .setParameter("aspect", STRUCTURED_PROPERTIES_ASPECT_NAME)
            .execute();
    assertEquals(updated, 1);
  }

  private static StructuredPropertyValueAssignment assignment(Urn property, String value) {
    return new StructuredPropertyValueAssignment()
        .setPropertyUrn(property)
        .setValues(new PrimitivePropertyValueArray(PrimitivePropertyValue.create(value)));
  }

  private static MetadataChangeProposal proposal(
      Urn urn, String aspectName, RecordTemplate aspect) {
    return new MetadataChangeProposal()
        .setEntityUrn(urn)
        .setEntityType(urn.getEntityType())
        .setAspectName(aspectName)
        .setChangeType(ChangeType.UPSERT)
        .setAspect(GenericRecordUtils.serializeAspect(aspect));
  }

  private void ingest(MetadataChangeProposal mcp) {
    ingest(batch(mcp));
  }

  private void ingest(AspectsBatchImpl batch) {
    entityService.ingestProposal(opContext, batch, false);
  }

  private AspectsBatchImpl batch(MetadataChangeProposal mcp) {
    return AspectsBatchImpl.builder()
        .mcps(
            List.of(mcp),
            AuditStampUtils.createDefaultAuditStamp(),
            opContext.getRetrieverContext())
        .build(opContext);
  }
}
