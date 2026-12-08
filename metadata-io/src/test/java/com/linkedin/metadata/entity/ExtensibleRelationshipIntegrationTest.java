package com.linkedin.metadata.entity;

import static com.linkedin.metadata.Constants.DATA_PRODUCTS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.DATA_PRODUCT_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATA_PRODUCT_PROPERTIES_ASPECT_NAME;
import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.schema.annotation.PathSpecBasedSchemaAnnotationVisitor;
import com.linkedin.dataproduct.DataProductAssociation;
import com.linkedin.dataproduct.DataProductAssociationArray;
import com.linkedin.dataproduct.DataProductProperties;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.config.EntityServiceConfiguration;
import com.linkedin.metadata.config.PreProcessHooks;
import com.linkedin.metadata.dataproducts.sideeffects.DataProductAssetsSideEffect;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.entity.ebean.PassThroughScopedTransactionFactory;
import com.linkedin.metadata.entity.ebean.PlainAspectTableResolver;
import com.linkedin.metadata.entity.ebean.batch.MCLItemImpl;
import com.linkedin.metadata.entity.storage.PrimaryStorageTestUtils;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.event.EventProducer;
import com.linkedin.metadata.models.DataSchemaFactory;
import com.linkedin.metadata.models.registry.ConfigEntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistryException;
import com.linkedin.metadata.models.registry.MergedEntityRegistry;
import com.linkedin.metadata.models.registry.PatchEntityRegistry;
import com.linkedin.metadata.service.UpdateIndicesService;
import com.linkedin.metadata.utils.AuditStampUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.mxe.MetadataChangeLog;
import com.linkedin.mxe.MetadataChangeProposal;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.ebean.Database;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.maven.artifact.versioning.ComparableVersion;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Integration tests exercising extensible {@code @Relationship} destination types through a real
 * {@link MergedEntityRegistry}, {@link EntityServiceImpl} backed by H2 Ebean, and {@link
 * DataProductAssetsSideEffect} using a test plugin entity.
 */
public class ExtensibleRelationshipIntegrationTest {

  private static final String PLUGIN_ENTITY = "sampleAsset";
  private static final String UNEXTENDED_PLUGIN_ENTITY = "unextendedAsset";
  private static final Urn DATA_PRODUCT_URN = UrnUtils.getUrn("urn:li:dataProduct:extensible-test");
  private static final Urn PLUGIN_ASSET_URN =
      UrnUtils.getUrn("urn:li:" + PLUGIN_ENTITY + ":item-1");
  private static final Urn UNEXTENDED_ASSET_URN =
      UrnUtils.getUrn("urn:li:" + UNEXTENDED_PLUGIN_ENTITY + ":item-2");
  private static final Urn DATASET_URN =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,example.table,PROD)");

  private MergedEntityRegistry mergedRegistry;
  private EntityServiceImpl entityService;
  private OperationContext opContext;

  @BeforeClass
  public void buildMergedRegistry() throws Exception, EntityRegistryException {
    PathSpecBasedSchemaAnnotationVisitor.class
        .getClassLoader()
        .setClassAssertionStatus(PathSpecBasedSchemaAnnotationVisitor.class.getName(), false);

    ConfigEntityRegistry stockRegistry =
        new ConfigEntityRegistry(
            ExtensibleRelationshipIntegrationTest.class
                .getClassLoader()
                .getResourceAsStream("entity-registry.yml"));

    String pluginYaml =
        ""
            + "id: test-extensible-plugin\n"
            + "entities:\n"
            + "  - name: "
            + PLUGIN_ENTITY
            + "\n"
            + "    keyAspect: dataProductKey\n"
            + "    aspects:\n"
            + "      - dataProducts\n"
            + "    extendsRelationships:\n"
            + "      - entity: dataProduct\n"
            + "        aspect: dataProductProperties\n"
            + "        path: /assets/*/destinationUrn\n"
            + "  - name: "
            + UNEXTENDED_PLUGIN_ENTITY
            + "\n"
            + "    keyAspect: dataProductKey\n"
            + "    aspects:\n"
            + "      - dataProducts\n";

    Path dir = Files.createTempDirectory("extensible-rel-integration");
    Path yamlFile = dir.resolve("entity-registry.yml");
    Files.writeString(yamlFile, pluginYaml);

    PatchEntityRegistry patchRegistry =
        new PatchEntityRegistry(
            DataSchemaFactory.getInstance(),
            List.of(),
            yamlFile,
            "testExtensiblePlugin",
            new ComparableVersion("0.0.1"),
            null);

    mergedRegistry = new MergedEntityRegistry(stockRegistry).sealCoreEntities();
    mergedRegistry.apply(patchRegistry);
  }

  @BeforeMethod
  public void setUp() {
    Database server =
        EbeanTestUtils.createTestServer(
            ExtensibleRelationshipIntegrationTest.class.getSimpleName());
    EbeanAspectDao aspectDao =
        new EbeanAspectDao(
            PrimaryStorageTestUtils.ebeanResolver(server),
            EbeanConfiguration.testDefault,
            null,
            List.of(),
            null,
            new PlainAspectTableResolver(),
            new PassThroughScopedTransactionFactory(server));

    PreProcessHooks preProcessHooks = new PreProcessHooks();
    preProcessHooks.setUiEnabled(true);
    entityService =
        new EntityServiceImpl(
            aspectDao,
            mock(EventProducer.class),
            preProcessHooks,
            new EntityServiceConfiguration().setAlwaysEmitChangeLog(false),
            mock(MetricUtils.class));
    entityService.setUpdateIndicesService(mock(UpdateIndicesService.class));

    opContext =
        TestOperationContexts.systemContext(
            null,
            null,
            null,
            () -> mergedRegistry,
            () ->
                RetrieverContext.builder()
                    .aspectRetriever(
                        EntityServiceAspectRetriever.builder()
                            .entityService(entityService)
                            .entityRegistry(mergedRegistry)
                            .build())
                    .cachingAspectRetriever(
                        TestOperationContexts.emptyActiveUsersAspectRetriever(() -> mergedRegistry))
                    .graphRetriever(GraphRetriever.EMPTY)
                    .searchRetriever(SearchRetriever.EMPTY)
                    .build(),
            null,
            null,
            null);
  }

  @Test
  public void testIngestDataProductWithPluginEntityAssetAndMirrorSideEffect() {
    DataProductProperties properties = buildProperties(PLUGIN_ASSET_URN, DATASET_URN);

    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityType(DATA_PRODUCT_ENTITY_NAME);
    mcp.setEntityUrn(DATA_PRODUCT_URN);
    mcp.setAspectName(DATA_PRODUCT_PROPERTIES_ASPECT_NAME);
    mcp.setAspect(GenericRecordUtils.serializeAspect(properties));
    mcp.setChangeType(ChangeType.UPSERT);

    entityService.ingestProposal(opContext, mcp, AuditStampUtils.createDefaultAuditStamp(), false);

    DataProductProperties stored =
        (DataProductProperties)
            entityService.getAspect(
                opContext, DATA_PRODUCT_URN, DATA_PRODUCT_PROPERTIES_ASPECT_NAME, 0L);
    assertNotNull(stored);
    assertEquals(stored.getAssets().size(), 2);
    assertEquals(stored.getAssets().get(0).getDestinationUrn(), PLUGIN_ASSET_URN);
    assertEquals(stored.getAssets().get(1).getDestinationUrn(), DATASET_URN);

    // Verify DataProductAssetsSideEffect mirrors membership onto the plugin entity's dataProducts
    // aspect.
    DataProductAssetsSideEffect sideEffect = new DataProductAssetsSideEffect();
    sideEffect.setConfig(
        AspectPluginConfig.builder()
            .className(DataProductAssetsSideEffect.class.getName())
            .enabled(true)
            .supportedOperations(List.of("CREATE", "CREATE_ENTITY", "UPSERT", "RESTATE", "DELETE"))
            .supportedEntityAspectNames(
                List.of(
                    AspectPluginConfig.EntityAspectName.builder()
                        .entityName(DATA_PRODUCT_ENTITY_NAME)
                        .aspectName(DATA_PRODUCT_PROPERTIES_ASPECT_NAME)
                        .build()))
            .build());

    MetadataChangeLog mcl = new MetadataChangeLog();
    mcl.setEntityType(DATA_PRODUCT_ENTITY_NAME);
    mcl.setEntityUrn(DATA_PRODUCT_URN);
    mcl.setAspectName(DATA_PRODUCT_PROPERTIES_ASPECT_NAME);
    mcl.setAspect(GenericRecordUtils.serializeAspect(stored));
    mcl.setChangeType(ChangeType.UPSERT);
    mcl.setCreated(AuditStampUtils.createDefaultAuditStamp());

    MCLItemImpl mclItem = MCLItemImpl.builder().build(mcl, opContext.getAspectRetriever());
    List<MCPItem> mirrored =
        sideEffect
            .postApply(
                OperationFingerprint.EMPTY, List.of(mclItem), opContext.getRetrieverContext())
            .toList();

    assertTrue(
        mirrored.stream()
            .anyMatch(
                item ->
                    PLUGIN_ASSET_URN.equals(item.getUrn())
                        && DATA_PRODUCTS_ASPECT_NAME.equals(item.getAspectName())),
        "Expected DataProductAssetsSideEffect to emit a dataProducts update for plugin entity "
            + PLUGIN_ASSET_URN);
  }

  @Test
  public void testIngestDataProductRejectsPluginEntityWithoutExtension() {
    DataProductProperties properties = buildProperties(UNEXTENDED_ASSET_URN);

    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityType(DATA_PRODUCT_ENTITY_NAME);
    mcp.setEntityUrn(DATA_PRODUCT_URN);
    mcp.setAspectName(DATA_PRODUCT_PROPERTIES_ASPECT_NAME);
    mcp.setAspect(GenericRecordUtils.serializeAspect(properties));
    mcp.setChangeType(ChangeType.UPSERT);

    ValidationException thrown =
        expectThrows(
            ValidationException.class,
            () ->
                entityService.ingestProposal(
                    opContext, mcp, AuditStampUtils.createDefaultAuditStamp(), false));
    assertTrue(
        thrown.getMessage().contains("/assets/0/destinationUrn"),
        "Expected destination path in error, got: " + thrown.getMessage());
    assertNull(
        entityService.getAspect(
            opContext, DATA_PRODUCT_URN, DATA_PRODUCT_PROPERTIES_ASPECT_NAME, 0L));
  }

  @Test
  public void testIngestClosedRelationshipRejectsPluginEntity() {
    DataProductProperties properties = new DataProductProperties();
    properties.setName("Closed Relationship Test");
    properties.setParentDataProduct(PLUGIN_ASSET_URN);

    MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityType(DATA_PRODUCT_ENTITY_NAME);
    mcp.setEntityUrn(DATA_PRODUCT_URN);
    mcp.setAspectName(DATA_PRODUCT_PROPERTIES_ASPECT_NAME);
    mcp.setAspect(GenericRecordUtils.serializeAspect(properties));
    mcp.setChangeType(ChangeType.UPSERT);

    ValidationException thrown =
        expectThrows(
            ValidationException.class,
            () ->
                entityService.ingestProposal(
                    opContext, mcp, AuditStampUtils.createDefaultAuditStamp(), false));
    assertTrue(
        thrown.getMessage().contains("parentDataProduct"),
        "Expected parentDataProduct path in error, got: " + thrown.getMessage());
  }

  private static DataProductProperties buildProperties(Urn... assetUrns) {
    DataProductAssociationArray assets = new DataProductAssociationArray();
    for (Urn urn : assetUrns) {
      DataProductAssociation assoc = new DataProductAssociation();
      assoc.setDestinationUrn(urn);
      assets.add(assoc);
    }
    DataProductProperties properties = new DataProductProperties();
    properties.setName("Extensible Test Data Product");
    properties.setAssets(assets);
    return properties;
  }
}
