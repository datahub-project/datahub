package com.linkedin.metadata.models.registry;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.schema.PathSpec;
import com.linkedin.data.schema.StringDataSchema;
import com.linkedin.data.schema.annotation.PathSpecBasedSchemaAnnotationVisitor;
import com.linkedin.dataproduct.DataProductAssociation;
import com.linkedin.dataproduct.DataProductAssociationArray;
import com.linkedin.dataproduct.DataProductProperties;
import com.linkedin.metadata.aspect.patch.template.AspectTemplateEngine;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.ConfigEntitySpec;
import com.linkedin.metadata.models.DataSchemaFactory;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.EventSpec;
import com.linkedin.metadata.models.RelationshipFieldSpec;
import com.linkedin.metadata.models.annotation.AspectAnnotation;
import com.linkedin.metadata.models.annotation.RelationshipAnnotation;
import com.linkedin.metadata.utils.EntityRegistryUrnValidator;
import com.linkedin.metadata.utils.RecordTemplateValidator;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import org.apache.maven.artifact.versioning.ComparableVersion;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Loads the stock entity registry and merges plugin registries that extend relationship fields.
 * Covers the write-path whitelist ({@code entityTypes}) after merge, not a mocked annotation.
 */
public class RelationshipExtensionMergeTest {

  private static final String ASSETS_PATH = "/assets/*/destinationUrn";
  private static final String PARENT_PATH = "/parentDataProduct";
  private static final String DOMAINS_PATH = "/domains/*";
  private static final String LINEAGE_PATH = "/upstreams/*/dataset";

  private ConfigEntityRegistry stockRegistry;
  private List<String> stockAssetTypes;

  @BeforeClass
  public void loadStockRegistry() {
    PathSpecBasedSchemaAnnotationVisitor.class
        .getClassLoader()
        .setClassAssertionStatus(PathSpecBasedSchemaAnnotationVisitor.class.getName(), false);
    stockRegistry =
        new ConfigEntityRegistry(
            RelationshipExtensionMergeTest.class
                .getClassLoader()
                .getResourceAsStream("entity-registry.yml"));
    stockAssetTypes =
        List.copyOf(
            destinationTypes(stockRegistry, "dataProduct", "dataProductProperties", ASSETS_PATH));
  }

  @Test
  public void testDataProductAssetsAreExtensibleAndLineageIsClosed() {
    RelationshipFieldSpec assets =
        requireField(
            stockRegistry.getEntitySpec("dataProduct"), "dataProductProperties", ASSETS_PATH);
    assertTrue(assets.getRelationshipAnnotation().isExtensible());
    assertEquals(assets.getRelationshipAnnotation().getRequiresAspects(), List.of("dataProducts"));
    assertFalse(assets.isLineageRelationship());
    assertTrue(stockAssetTypes.contains("dataset"));
    assertFalse(stockAssetTypes.contains("datasetMetadata"));

    RelationshipFieldSpec parent =
        requireField(
            stockRegistry.getEntitySpec("dataProduct"), "dataProductProperties", PARENT_PATH);
    assertFalse(parent.getRelationshipAnnotation().isExtensible());

    RelationshipFieldSpec lineage =
        requireField(stockRegistry.getEntitySpec("dataset"), "upstreamLineage", LINEAGE_PATH);
    assertTrue(lineage.isLineageRelationship());
    assertFalse(lineage.getRelationshipAnnotation().isExtensible());

    RelationshipFieldSpec domains =
        requireField(stockRegistry.getEntitySpec("dataset"), "domains", DOMAINS_PATH);
    assertFalse(domains.getRelationshipAnnotation().isExtensible());
  }

  @Test
  public void testPluginEntityIsAcceptedOnExtensibleAssetsField()
      throws Exception, EntityRegistryException {
    String datasetMetadata =
        pluginYaml(
            "datasetMetadata", "      - dataProducts\n", "dataProductProperties", ASSETS_PATH);
    PatchEntityRegistry patch = patchRegistry(datasetMetadata);
    assertEquals(patch.getRelationshipExtensions().size(), 1);
    assertEquals(patch.getRelationshipExtensions().get(0).getEntityName(), "datasetMetadata");

    MergedEntityRegistry merged = newMerged();
    merged.apply(patch);

    List<String> assets =
        destinationTypes(merged, "dataProduct", "dataProductProperties", ASSETS_PATH);
    assertTrue(assets.containsAll(stockAssetTypes));
    assertEquals(Collections.frequency(assets, "datasetMetadata"), 1);
    assertTrue(merged.getEntitySpec("datasetMetadata").hasAspect("dataProducts"));
    assertFalse(
        destinationTypes(merged, "dataProduct", "dataProductProperties", PARENT_PATH)
            .contains("datasetMetadata"));
    assertEquals(
        destinationTypes(stockRegistry, "dataProduct", "dataProductProperties", ASSETS_PATH),
        stockAssetTypes);

    merged.apply(configRegistry(datasetMetadata));
    assertEquals(
        Collections.frequency(
            destinationTypes(merged, "dataProduct", "dataProductProperties", ASSETS_PATH),
            "datasetMetadata"),
        1);

    merged.apply(
        configRegistry(
            pluginYaml(
                "reportCollection",
                "      - dataProducts\n",
                "dataProductProperties",
                ASSETS_PATH)));
    List<String> both =
        destinationTypes(merged, "dataProduct", "dataProductProperties", ASSETS_PATH);
    assertTrue(both.contains("datasetMetadata"));
    assertTrue(both.contains("reportCollection"));
    assertTrue(both.containsAll(stockAssetTypes));
  }

  @Test
  public void testWritePathWhitelistFollowsMergedDestinationTypes()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    String pluginUrn = "urn:li:datasetMetadata:example";
    IllegalArgumentException beforeMerge =
        expectThrows(IllegalArgumentException.class, () -> validateAssets(merged, pluginUrn));
    assertTrue(beforeMerge.getMessage().contains("datasetMetadata"));

    merged.apply(
        patchRegistry(
            pluginYaml(
                "datasetMetadata",
                "      - dataProducts\n",
                "dataProductProperties",
                ASSETS_PATH)));

    validateAssets(merged, pluginUrn);
    validateAssets(merged, "urn:li:dataset:(urn:li:dataPlatform:hive,example.table,PROD)");

    IllegalArgumentException rejected =
        expectThrows(
            IllegalArgumentException.class, () -> validateAssets(merged, "urn:li:corpuser:alice"));
    assertTrue(rejected.getMessage().contains("/assets/0/destinationUrn"));
  }

  @Test
  public void testClosedRelationshipRejectsPluginType() throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    RelationshipExtensionException thrown =
        expectThrows(
            RelationshipExtensionException.class,
            () ->
                merged.apply(
                    configRegistry(
                        pluginYaml(
                            "datasetMetadata",
                            "      - dataProducts\n",
                            "domains",
                            DOMAINS_PATH))));
    assertTrue(thrown.getMessage().contains("not extensible"));
    assertTrue(thrown.getMessage().contains(DOMAINS_PATH));
    assertAssetsUnchanged(merged);
  }

  @Test
  public void testLineageRelationshipRejectsPluginType() throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    RelationshipExtensionException thrown =
        expectThrows(
            RelationshipExtensionException.class,
            () ->
                merged.apply(
                    configRegistry(
                        pluginYaml(
                            "datasetMetadata",
                            "      - dataProducts\n",
                            "upstreamLineage",
                            LINEAGE_PATH))));
    assertTrue(thrown.getMessage().contains("Lineage"));
    assertTrue(thrown.getMessage().contains(LINEAGE_PATH));
    assertAssetsUnchanged(merged);
  }

  @Test
  public void testCoreEntityTypeCannotExtendARelationship()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    String yaml =
        ""
            + "entities:\n"
            + "  - name: dataset\n"
            + "    keyAspect: datasetKey\n"
            + "    aspects: []\n"
            + "    extendsRelationships:\n"
            + "      - aspect: dataProductProperties\n"
            + "        path: "
            + ASSETS_PATH
            + "\n";
    RelationshipExtensionException thrown =
        expectThrows(
            RelationshipExtensionException.class, () -> merged.apply(configRegistry(yaml)));
    assertTrue(thrown.getMessage().contains("core entity type"));
    assertTrue(thrown.getMessage().contains("dataset"));
    assertAssetsUnchanged(merged);
  }

  @Test
  public void testMissingCompanionAspectRejectsExtension()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    RelationshipExtensionException thrown =
        expectThrows(
            RelationshipExtensionException.class,
            () ->
                merged.apply(
                    configRegistry(
                        pluginYaml("datasetMetadata", "", "dataProductProperties", ASSETS_PATH))));
    assertTrue(thrown.getMessage().contains("dataProducts"));
    assertTrue(thrown.getMessage().contains("datasetMetadata"));
    assertAssetsUnchanged(merged);
  }

  @Test
  public void testExtensionAppliesToEveryEntityCarryingSharedAspect()
      throws Exception, EntityRegistryException {
    RelationshipFieldSpec sharedField =
        relationshipField("items", "LinksTo", List.of("dataset"), true);
    AspectSpec sharedAspect = aspect("sharedLinks", sharedField);
    EntitySpec holderA =
        new ConfigEntitySpec(
            "holderA", "holderAKey", List.of(keyAspect("holderAKey"), sharedAspect), null);
    EntitySpec holderB =
        new ConfigEntitySpec(
            "holderB", "holderBKey", List.of(keyAspect("holderBKey"), sharedAspect), null);
    EntitySpec widget =
        new ConfigEntitySpec("widget", "widgetKey", List.of(keyAspect("widgetKey")), null);
    DeclaredRelationshipExtension extension =
        new DeclaredRelationshipExtension(
            "widget", "sharedLinks", sharedField.getPath().toString());

    MergedEntityRegistry merged =
        new MergedEntityRegistry(registryOf(List.of(holderA, holderB), List.of()))
            .sealCoreEntities();
    merged.apply(registryOf(List.of(widget), List.of(extension)));

    List<String> onA =
        merged
            .getEntitySpec("holderA")
            .getAspectSpec("sharedLinks")
            .getRelationshipFieldSpecs()
            .get(0)
            .getValidDestinationTypes();
    List<String> onB =
        merged
            .getEntitySpec("holderB")
            .getAspectSpec("sharedLinks")
            .getRelationshipFieldSpecs()
            .get(0)
            .getValidDestinationTypes();
    List<String> global =
        merged
            .getAspectSpecs()
            .get("sharedLinks")
            .getRelationshipFieldSpecs()
            .get(0)
            .getValidDestinationTypes();

    assertEquals(onA, List.of("dataset", "widget"));
    assertEquals(onB, List.of("dataset", "widget"));
    assertEquals(global, List.of("dataset", "widget"));
  }

  @Test
  public void testExtensionRunsEdgeUniquenessCheck() throws Exception, EntityRegistryException {
    RelationshipFieldSpec assets =
        relationshipField("assets", "Contains", List.of("dataset"), true);
    RelationshipFieldSpec other = relationshipField("other", "Contains", List.of("widget"), false);
    EntitySpec holder =
        new ConfigEntitySpec(
            "holder",
            "holderKey",
            List.of(keyAspect("holderKey"), aspect("assets", assets), aspect("other", other)),
            null);
    EntitySpec widget =
        new ConfigEntitySpec("widget", "widgetKey", List.of(keyAspect("widgetKey")), null);
    DeclaredRelationshipExtension extension =
        new DeclaredRelationshipExtension("widget", "assets", assets.getPath().toString());

    MergedEntityRegistry merged =
        new MergedEntityRegistry(registryOf(List.of(holder), List.of())).sealCoreEntities();
    RelationshipEdgeUniquenessException thrown =
        expectThrows(
            RelationshipEdgeUniquenessException.class,
            () -> merged.apply(registryOf(List.of(widget), List.of(extension))));
    assertTrue(thrown.getMessage().contains("Contains"));
    assertTrue(thrown.getMessage().contains("widget"));
    assertEquals(
        merged
            .getEntitySpec("holder")
            .getAspectSpec("assets")
            .getRelationshipFieldSpecs()
            .get(0)
            .getValidDestinationTypes(),
        List.of("dataset"));
    assertTrue(merged.findEntitySpec("widget").isEmpty());
  }

  @Test
  public void testPluginLoaderAlwaysFailsOnExtensionEvenWhenIgnoringFailures()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = mock(MergedEntityRegistry.class);
    when(merged.apply(any(EntityRegistry.class)))
        .thenThrow(new RelationshipExtensionException("assets is not extensible"));

    PluginEntityRegistryLoader loader =
        new PluginEntityRegistryLoader(TestConstants.BASE_DIRECTORY, 60, true, null)
            .withBaseRegistry(merged);
    try {
      loader.start(true);
      fail("Expected plugin load to fail on a relationship extension error");
    } catch (RuntimeException e) {
      assertTrue(
          e.getCause() instanceof RelationshipExtensionException,
          "Expected extension cause, got: " + e.getCause());
    }
  }

  private MergedEntityRegistry newMerged() {
    return new MergedEntityRegistry(stockRegistry).sealCoreEntities();
  }

  private void assertAssetsUnchanged(MergedEntityRegistry merged) {
    assertEquals(
        destinationTypes(merged, "dataProduct", "dataProductProperties", ASSETS_PATH),
        stockAssetTypes);
    assertTrue(merged.findEntitySpec("datasetMetadata").isEmpty());
  }

  private static void validateAssets(EntityRegistry registry, String urn) {
    DataProductProperties properties = new DataProductProperties();
    properties.setName("Example");
    DataProductAssociation association = new DataProductAssociation();
    association.setDestinationUrn(UrnUtils.getUrn(urn));
    DataProductAssociationArray assets = new DataProductAssociationArray();
    assets.add(association);
    properties.setAssets(assets);

    EntityRegistryUrnValidator validator = new EntityRegistryUrnValidator(registry);
    validator.setCurrentEntitySpec(registry.getEntitySpec("dataProduct"));
    RecordTemplateValidator.validateTrim(
        properties,
        result -> {
          throw new IllegalArgumentException(result.getMessages().toString());
        },
        validator);
  }

  private static List<String> destinationTypes(
      EntityRegistry registry, String entity, String aspect, String path) {
    return requireField(registry.getEntitySpec(entity), aspect, path).getValidDestinationTypes();
  }

  private static RelationshipFieldSpec requireField(EntitySpec entity, String aspect, String path) {
    AspectSpec aspectSpec = entity.getAspectSpec(aspect);
    if (aspectSpec == null) {
      fail("Entity " + entity.getName() + " has no aspect " + aspect);
    }
    String expected = DeclaredRelationshipExtension.normalizePath(path);
    for (RelationshipFieldSpec spec : aspectSpec.getRelationshipFieldSpecs()) {
      if (DeclaredRelationshipExtension.normalizePath(spec.getPath().toString()).equals(expected)) {
        return spec;
      }
    }
    fail(
        "No relationship at "
            + expected
            + " on "
            + aspect
            + ". Known: "
            + aspectSpec.getRelationshipFieldSpecs().stream()
                .map(spec -> spec.getPath().toString())
                .toList());
    return null;
  }

  private static String pluginYaml(
      String entityName, String aspectLines, String aspect, String path) {
    return ""
        + "id: plugin\n"
        + "entities:\n"
        + "  - name: "
        + entityName
        + "\n"
        + "    keyAspect: dataProductKey\n"
        + (aspectLines.isEmpty() ? "    aspects: []\n" : "    aspects:\n" + aspectLines)
        + "    extendsRelationships:\n"
        + "      - aspect: "
        + aspect
        + "\n"
        + "        path: "
        + path
        + "\n";
  }

  private static ConfigEntityRegistry configRegistry(String yaml) {
    return new ConfigEntityRegistry(
        new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)));
  }

  private static PatchEntityRegistry patchRegistry(String yaml)
      throws Exception, EntityRegistryException {
    Path dir = Files.createTempDirectory("relationship-extension");
    Path file = dir.resolve("entity-registry.yml");
    Files.writeString(file, yaml);
    return new PatchEntityRegistry(
        DataSchemaFactory.getInstance(),
        List.of(),
        file,
        "testPlugin",
        new ComparableVersion("0.0.1"),
        null);
  }

  private static AspectSpec keyAspect(String name) {
    return aspect(name, null);
  }

  private static AspectSpec aspect(String name, RelationshipFieldSpec field) {
    return new AspectSpec(
        new AspectAnnotation(name, false, false, null, 1L, false),
        List.of(),
        List.of(),
        field == null ? List.of() : List.of(field),
        List.of(),
        List.of(),
        List.of(),
        List.of(),
        null,
        null);
  }

  private static RelationshipFieldSpec relationshipField(
      String path, String relationshipName, List<String> destinations, boolean extensible) {
    return new RelationshipFieldSpec(
        new PathSpec(path),
        new RelationshipAnnotation(
            relationshipName,
            destinations,
            true,
            false,
            null,
            null,
            null,
            null,
            null,
            null,
            false,
            extensible,
            List.of()),
        new StringDataSchema());
  }

  private static EntityRegistry registryOf(
      List<EntitySpec> entities, List<DeclaredRelationshipExtension> extensions) {
    Map<String, EntitySpec> entitySpecs = new HashMap<>();
    Map<String, AspectSpec> aspectSpecs = new HashMap<>();
    for (EntitySpec entitySpec : entities) {
      entitySpecs.put(entitySpec.getName().toLowerCase(), entitySpec);
      for (AspectSpec aspectSpec : entitySpec.getAspectSpecs()) {
        aspectSpecs.put(aspectSpec.getName(), aspectSpec);
      }
    }
    return new EntityRegistry() {
      @Nonnull
      @Override
      public EntitySpec getEntitySpec(@Nonnull String entityName) {
        EntitySpec spec = entitySpecs.get(entityName.toLowerCase());
        if (spec == null) {
          throw new IllegalArgumentException(entityName);
        }
        return spec;
      }

      @Nonnull
      @Override
      public java.util.Optional<EntitySpec> findEntitySpec(@Nonnull String entityName) {
        return java.util.Optional.ofNullable(entitySpecs.get(entityName.toLowerCase()));
      }

      @Nonnull
      @Override
      public EventSpec getEventSpec(@Nonnull String eventName) {
        throw new IllegalArgumentException(eventName);
      }

      @Nonnull
      @Override
      public Map<String, EntitySpec> getEntitySpecs() {
        return entitySpecs;
      }

      @Nonnull
      @Override
      public Map<String, AspectSpec> getAspectSpecs() {
        return aspectSpecs;
      }

      @Nonnull
      @Override
      public Map<String, EventSpec> getEventSpecs() {
        return new HashMap<>();
      }

      @Nonnull
      @Override
      public AspectTemplateEngine getAspectTemplateEngine() {
        return new AspectTemplateEngine();
      }

      @Nonnull
      @Override
      public List<DeclaredRelationshipExtension> getRelationshipExtensions() {
        return extensions;
      }
    };
  }
}
