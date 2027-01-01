package com.linkedin.metadata.models.registry;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;
import static org.testng.Assert.fail;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.PathSpec;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.schema.StringDataSchema;
import com.linkedin.data.schema.annotation.PathSpecBasedSchemaAnnotationVisitor;
import com.linkedin.data.template.DataTemplateUtil;
import com.linkedin.dataproduct.DataProductAssociation;
import com.linkedin.dataproduct.DataProductAssociationArray;
import com.linkedin.dataproduct.DataProductProperties;
import com.linkedin.metadata.aspect.patch.template.AspectTemplateEngine;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.ConfigEntitySpec;
import com.linkedin.metadata.models.DataSchemaFactory;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.EventSpec;
import com.linkedin.metadata.models.PartialEntitySpec;
import com.linkedin.metadata.models.RelationshipFieldSpec;
import com.linkedin.metadata.models.SearchableRefFieldSpec;
import com.linkedin.metadata.models.UrnValidationFieldSpec;
import com.linkedin.metadata.models.annotation.AspectAnnotation;
import com.linkedin.metadata.models.annotation.RelationshipAnnotation;
import com.linkedin.metadata.models.annotation.SearchableAnnotation;
import com.linkedin.metadata.models.annotation.SearchableRefAnnotation;
import com.linkedin.metadata.models.annotation.UrnValidationAnnotation;
import com.linkedin.metadata.models.registry.config.LoadStatus;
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
import java.util.Optional;
import javax.annotation.Nonnull;
import org.apache.maven.artifact.versioning.ComparableVersion;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Loads the stock entity registry and merges registries that declare {@code referenceableFrom}.
 * Checks the merged specs and the write-path validation, not a mocked annotation.
 */
public class UrnFieldReferenceMergeTest {

  private static final String ASSETS_PATH = "/assets/*/destinationUrn";
  private static final String PARENT_PATH = "/parentDataProduct";
  private static final String UPSTREAMS_PATH = "/upstreams/*/dataset";
  private static final String OUTPUT_EDGES_PATH = "/outputDatasetEdges/*/destinationUrn";
  private static final String ASSERTED_ENTITY_PATH = "/customAssertion/entity";
  private static final String CHART_INPUTS_PATH = "/inputs/*";
  private static final String TEST_REGISTRY_ID = "test-registry";

  /** A record with one field per kind of URN field the applier has to tell apart. */
  private static final RecordDataSchema HOLDER_SCHEMA =
      (RecordDataSchema)
          DataTemplateUtil.parseSchema(
              "{\"type\":\"record\",\"name\":\"Holder\",\"namespace\":\"test\",\"fields\":["
                  + "{\"name\":\"items\",\"type\":{\"type\":\"array\",\"items\":{\"type\":\"typeref\","
                  + "\"name\":\"Urn\",\"namespace\":\"com.linkedin.common\",\"ref\":\"string\","
                  + "\"java\":{\"class\":\"com.linkedin.common.urn.Urn\"}}}},"
                  + "{\"name\":\"other\",\"type\":\"com.linkedin.common.Urn\"},"
                  + "{\"name\":\"validated\",\"type\":\"com.linkedin.common.Urn\"},"
                  + "{\"name\":\"plain\",\"type\":\"com.linkedin.common.Urn\"},"
                  + "{\"name\":\"ref\",\"type\":\"com.linkedin.common.Urn\"}]}");

  private ConfigEntityRegistry stockRegistry;
  private List<String> stockAssetTypes;

  @BeforeClass
  public void loadStockRegistry() {
    PathSpecBasedSchemaAnnotationVisitor.class
        .getClassLoader()
        .setClassAssertionStatus(PathSpecBasedSchemaAnnotationVisitor.class.getName(), false);
    stockRegistry =
        new ConfigEntityRegistry(
            UrnFieldReferenceMergeTest.class
                .getClassLoader()
                .getResourceAsStream("entity-registry.yml"));
    stockAssetTypes =
        List.copyOf(
            destinationTypes(stockRegistry, "dataProduct", "dataProductProperties", ASSETS_PATH));
  }

  @Test
  public void testPluginEntityIsAddedToDataProductAssets()
      throws Exception, EntityRegistryException {
    String datasetMetadata = pluginYaml("datasetMetadata", "dataProductProperties", ASSETS_PATH);
    PatchEntityRegistry patch = patchRegistry(datasetMetadata);
    assertEquals(patch.getUrnFieldReferences().size(), 1);
    assertEquals(patch.getUrnFieldReferences().get(0).getEntityName(), "datasetMetadata");

    MergedEntityRegistry merged = newMerged();
    merged.apply(patch);

    List<String> assets =
        destinationTypes(merged, "dataProduct", "dataProductProperties", ASSETS_PATH);
    assertTrue(assets.containsAll(stockAssetTypes));
    assertEquals(Collections.frequency(assets, "datasetMetadata"), 1);
    assertFalse(
        destinationTypes(merged, "dataProduct", "dataProductProperties", PARENT_PATH)
            .contains("datasetMetadata"));
    assertEquals(
        destinationTypes(stockRegistry, "dataProduct", "dataProductProperties", ASSETS_PATH),
        stockAssetTypes);
    assertTrue(
        merged
            .getAspectSpecs()
            .get("dataProductProperties")
            .getRelationshipFieldSpecMap()
            .get(ASSETS_PATH)
            .getValidDestinationTypes()
            .contains("datasetMetadata"));

    merged.apply(configRegistry(datasetMetadata));
    assertEquals(
        Collections.frequency(
            destinationTypes(merged, "dataProduct", "dataProductProperties", ASSETS_PATH),
            "datasetMetadata"),
        1);

    merged.apply(
        configRegistry(pluginYaml("reportCollection", "dataProductProperties", ASSETS_PATH)));
    List<String> both =
        destinationTypes(merged, "dataProduct", "dataProductProperties", ASSETS_PATH);
    assertTrue(both.contains("datasetMetadata"));
    assertTrue(both.contains("reportCollection"));
    assertTrue(both.containsAll(stockAssetTypes));
  }

  @Test
  public void testWritePathAcceptsOnlyReferencedTypes() throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    String pluginUrn = "urn:li:datasetMetadata:example";
    IllegalArgumentException beforeMerge =
        expectThrows(IllegalArgumentException.class, () -> validateAssets(merged, pluginUrn));
    assertTrue(beforeMerge.getMessage().contains("datasetMetadata"));

    merged.apply(
        patchRegistry(pluginYaml("datasetMetadata", "dataProductProperties", ASSETS_PATH)));

    validateAssets(merged, pluginUrn);
    validateAssets(merged, "urn:li:dataset:(urn:li:dataPlatform:hive,example.table,PROD)");
    IllegalArgumentException rejected =
        expectThrows(
            IllegalArgumentException.class, () -> validateAssets(merged, "urn:li:corpuser:alice"));
    assertTrue(rejected.getMessage().contains("/assets/0/destinationUrn"));
  }

  @Test
  public void testTypedUrnFieldIsRefused() throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    UrnFieldReferenceException thrown =
        expectThrows(
            UrnFieldReferenceException.class,
            () ->
                merged.apply(
                    configRegistry(
                        pluginYaml("datasetMetadata", "upstreamLineage", UPSTREAMS_PATH))));
    assertTrue(thrown.getMessage().contains("com.linkedin.common.DatasetUrn"));
    assertTrue(thrown.getMessage().contains("entityType: dataset"));
    assertAssetsUnchanged(merged);
  }

  @Test
  public void testUnionWithoutUrnMemberIsRefused() throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    UrnFieldReferenceException thrown =
        expectThrows(
            UrnFieldReferenceException.class,
            () ->
                merged.apply(
                    configRegistry(pluginYaml("datasetMetadata", "chartInfo", CHART_INPUTS_PATH))));
    assertTrue(thrown.getMessage().contains("union"));
    assertAssetsUnchanged(merged);
  }

  @Test
  public void testFieldSchemaWalksUnionMembers() {
    // A path steps into a union by member key. assertionInfo /customAssertion/entity goes through
    // an optional record instead and is covered by testRelationshipAndUrnValidationAreBothWidened.
    RecordDataSchema schema =
        (RecordDataSchema)
            DataTemplateUtil.parseSchema(
                "{\"type\":\"record\",\"name\":\"Choice\",\"namespace\":\"test\",\"fields\":["
                    + "{\"name\":\"choice\",\"type\":["
                    + "{\"type\":\"record\",\"name\":\"Inner\",\"namespace\":\"test\",\"fields\":["
                    + "{\"name\":\"target\",\"type\":{\"type\":\"typeref\",\"name\":\"Urn\","
                    + "\"namespace\":\"com.linkedin.common\",\"ref\":\"string\","
                    + "\"java\":{\"class\":\"com.linkedin.common.urn.Urn\"}}}]},"
                    + "\"com.linkedin.common.Urn\"]}]}");

    DataSchema throughRecord =
        UrnFieldReferenceApplier.fieldSchema(schema, "/choice/test.Inner/target");
    assertNotNull(throughRecord);
    assertNull(UrnFieldReferenceApplier.urnTypeProblem(throughRecord));

    // Pegasus keys a typeref union member by the type it refers to, so a URN member is "string".
    DataSchema urnMember = UrnFieldReferenceApplier.fieldSchema(schema, "/choice/string");
    assertNotNull(urnMember);
    assertNull(UrnFieldReferenceApplier.urnTypeProblem(urnMember));

    // The union itself is accepted because one member is a URN.
    assertNull(
        UrnFieldReferenceApplier.urnTypeProblem(
            UrnFieldReferenceApplier.fieldSchema(schema, "/choice")));
    assertNull(UrnFieldReferenceApplier.fieldSchema(schema, "/choice/test.Missing/target"));
  }

  @Test
  public void testEdgeLineageIsExtendedLikeAnyRelationship()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    merged.apply(
        configRegistry(pluginYaml("datasetMetadata", "dataJobInputOutput", OUTPUT_EDGES_PATH)));

    RelationshipFieldSpec produces =
        requireField(merged.getEntitySpec("dataJob"), "dataJobInputOutput", OUTPUT_EDGES_PATH);
    assertTrue(produces.isLineageRelationship());
    assertTrue(produces.getValidDestinationTypes().contains("datasetMetadata"));
    assertTrue(produces.getValidDestinationTypes().contains("dataset"));

    LineageRegistry lineage = new LineageRegistry(merged);
    assertTrue(
        lineage.getLineageSpec("datasetMetadata").getUpstreamEdges().stream()
            .anyMatch(edge -> "Produces".equals(edge.getType())));
  }

  @Test
  public void testRelationshipAndUrnValidationAreBothWidened()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    merged.apply(
        configRegistry(pluginYaml("datasetMetadata", "assertionInfo", ASSERTED_ENTITY_PATH)));

    AspectSpec assertionInfo = merged.getEntitySpec("assertion").getAspectSpec("assertionInfo");
    assertTrue(
        assertionInfo
            .getRelationshipFieldSpecMap()
            .get(ASSERTED_ENTITY_PATH)
            .getValidDestinationTypes()
            .contains("datasetMetadata"));
    assertTrue(
        assertionInfo
            .getUrnValidationFieldSpecMap()
            .get(ASSERTED_ENTITY_PATH)
            .getUrnValidationAnnotation()
            .getEntityTypes()
            .contains("datasetMetadata"));
    assertSame(merged.getAspectSpecs().get("assertionInfo"), assertionInfo);
  }

  @Test
  public void testUrnValidationOnlyFieldIsWidened() throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = mergedWithHolder();
    merged.apply(registryOf(List.of(widget()), List.of(reference("holder", "/validated"))));

    UrnValidationFieldSpec validated =
        merged
            .getEntitySpec("holderA")
            .getAspectSpec("holder")
            .getUrnValidationFieldSpecMap()
            .get("/validated");
    assertEquals(
        validated.getUrnValidationAnnotation().getEntityTypes(), List.of("dataset", "widget"));
  }

  @Test
  public void testSearchableRefFieldIsRefused() throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = mergedWithHolder();
    UrnFieldReferenceException thrown =
        expectThrows(
            UrnFieldReferenceException.class,
            () ->
                merged.apply(registryOf(List.of(widget()), List.of(reference("holder", "/ref")))));
    assertTrue(thrown.getMessage().contains("@SearchableRef"));
    assertTrue(merged.findEntitySpec("widget").isEmpty());
  }

  @Test
  public void testFieldWithoutUrnAnnotationIsRefused() throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = mergedWithHolder();
    UrnFieldReferenceException thrown =
        expectThrows(
            UrnFieldReferenceException.class,
            () ->
                merged.apply(
                    registryOf(List.of(widget()), List.of(reference("holder", "/plain")))));
    assertTrue(thrown.getMessage().contains("no @Relationship or @UrnValidation"));
    assertTrue(thrown.getMessage().contains("/items/*"));
  }

  @Test
  public void testUnknownPathIsRefused() throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    UrnFieldReferenceException thrown =
        expectThrows(
            UrnFieldReferenceException.class,
            () ->
                merged.apply(
                    configRegistry(
                        pluginYaml("datasetMetadata", "dataProductProperties", "/assets/*/urn"))));
    assertTrue(thrown.getMessage().contains("has no field at /assets/*/urn"));
    assertTrue(thrown.getMessage().contains(ASSETS_PATH));
    assertAssetsUnchanged(merged);
  }

  @Test
  public void testCoreEntityTypeCannotDeclareReferences()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    String yaml =
        ""
            + "entities:\n"
            + "  - name: dataset\n"
            + "    keyAspect: datasetKey\n"
            + "    aspects: []\n"
            + "    referenceableFrom:\n"
            + "      - aspect: dataProductProperties\n"
            + "        path: "
            + ASSETS_PATH
            + "\n";
    UrnFieldReferenceException thrown =
        expectThrows(UrnFieldReferenceException.class, () -> merged.apply(configRegistry(yaml)));
    assertTrue(thrown.getMessage().contains("core entity type"));
    assertAssetsUnchanged(merged);
  }

  @Test
  public void testReferenceAppliesToEveryEntityCarryingTheAspect()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = mergedWithHolder();
    merged.apply(registryOf(List.of(widget()), List.of(reference("holder", "/items/*"))));

    assertEquals(
        itemsTypes(merged.getEntitySpec("holderA").getAspectSpec("holder")),
        List.of("dataset", "widget"));
    assertEquals(
        itemsTypes(merged.getEntitySpec("holderB").getAspectSpec("holder")),
        List.of("dataset", "widget"));
    assertEquals(itemsTypes(merged.getAspectSpecs().get("holder")), List.of("dataset", "widget"));
  }

  @Test
  public void testLaterRegistryCarryingTheAspectKeepsTheReference()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    merged.apply(
        configRegistry(pluginYaml("datasetMetadata", "dataProductProperties", ASSETS_PATH)));

    String later =
        ""
            + "entities:\n"
            + "  - name: reportBundle\n"
            + "    keyAspect: dataProductKey\n"
            + "    aspects:\n"
            + "      - dataProductProperties\n";
    merged.apply(configRegistry(later));

    assertTrue(
        destinationTypes(merged, "reportBundle", "dataProductProperties", ASSETS_PATH)
            .contains("datasetMetadata"));
    assertTrue(
        destinationTypes(merged, "dataProduct", "dataProductProperties", ASSETS_PATH)
            .contains("datasetMetadata"));
    assertTrue(
        merged
            .getAspectSpecs()
            .get("dataProductProperties")
            .getRelationshipFieldSpecMap()
            .get(ASSETS_PATH)
            .getValidDestinationTypes()
            .contains("datasetMetadata"));
  }

  @Test
  public void testSecondVersionOfAPluginEntityMergesOntoTheFirst()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    merged.apply(
        patchRegistry(pluginYaml("datasetMetadata", "dataProductProperties", ASSETS_PATH)));
    assertTrue(merged.getEntitySpec("datasetMetadata") instanceof PartialEntitySpec);

    String v2 =
        pluginYaml("datasetMetadata", "dataProductProperties", ASSETS_PATH)
            .replace("      - dataProducts\n", "      - dataProducts\n      - domains\n");
    merged.apply(patchRegistry(v2, "0.0.2"));

    EntitySpec datasetMetadata = merged.getEntitySpec("datasetMetadata");
    assertTrue(datasetMetadata instanceof PartialEntitySpec);
    assertTrue(datasetMetadata.hasAspect("dataProducts"));
    assertTrue(datasetMetadata.hasAspect("domains"));
    assertEquals(
        Collections.frequency(
            destinationTypes(merged, "dataProduct", "dataProductProperties", ASSETS_PATH),
            "datasetMetadata"),
        1);
  }

  @Test
  public void testLaterVersionSpellingTheEntityDifferentlyAddsTheFirstName()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    merged.apply(
        patchRegistry(pluginYaml("datasetMetadata", "dataProductProperties", ASSETS_PATH)));
    // The merged spec keeps the first version's name, and writes compare URN types exactly.
    merged.apply(
        patchRegistry(
            pluginYaml("DatasetMetadata", "dataJobInputOutput", OUTPUT_EDGES_PATH), "0.0.2"));

    assertEquals(merged.getEntitySpec("datasetMetadata").getName(), "datasetMetadata");
    List<String> outputs =
        requireField(merged.getEntitySpec("dataJob"), "dataJobInputOutput", OUTPUT_EDGES_PATH)
            .getValidDestinationTypes();
    assertTrue(outputs.contains("datasetMetadata"));
    assertFalse(outputs.contains("DatasetMetadata"));
  }

  @Test
  public void testMalformedEntryFailsTheLoad() {
    String missingPath =
        ""
            + "entities:\n"
            + "  - name: datasetMetadata\n"
            + "    keyAspect: dataProductKey\n"
            + "    aspects: []\n"
            + "    referenceableFrom:\n"
            + "      - aspect: dataProductProperties\n";
    expectThrows(UrnFieldReferenceException.class, () -> patchRegistry(missingPath));
  }

  @Test
  public void testLaterRegistryConflictingWithAnEarlierReferenceIsNamed()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = mergedWithHolder();
    merged.apply(registryOf(List.of(widget()), List.of(reference("holder", "/items/*"))));

    // A later plugin brings its own copy of the aspect with no annotation at the referenced path.
    EntitySpec gadget =
        new ConfigEntitySpec(
            "gadget",
            "gadgetKey",
            List.of(
                keyAspect("gadgetKey"), holderAspect("holder", List.of(), List.of(), List.of())),
            null);
    UrnFieldReferenceException thrown =
        expectThrows(
            UrnFieldReferenceException.class,
            () -> merged.apply(registryOf(List.of(gadget), List.of())));
    assertTrue(thrown.getMessage().contains(TEST_REGISTRY_ID), thrown.getMessage());
    assertTrue(merged.findEntitySpec("gadget").isEmpty());
    assertTrue(
        itemsTypes(merged.getEntitySpec("holderA").getAspectSpec("holder")).contains("widget"));
  }

  @Test
  public void testNoReferencesKeepsTheSameSpecs() throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = newMerged();
    AspectSpec before = merged.getEntitySpec("dataProduct").getAspectSpec("dataProductProperties");
    merged.apply(
        configRegistry(
            ""
                + "entities:\n"
                + "  - name: datasetMetadata\n"
                + "    keyAspect: dataProductKey\n"
                + "    aspects: []\n"));
    assertSame(merged.getEntitySpec("dataProduct").getAspectSpec("dataProductProperties"), before);
  }

  @Test
  public void testReferenceRunsEdgeUniquenessCheck() throws Exception, EntityRegistryException {
    RelationshipFieldSpec items = relationshipField("/items/*", "Contains", List.of("dataset"));
    RelationshipFieldSpec other = relationshipField("/other", "Contains", List.of("widget"));
    EntitySpec holder =
        new ConfigEntitySpec(
            "holder",
            "holderKey",
            List.of(
                keyAspect("holderKey"),
                holderAspect("holder", List.of(items), List.of(), List.of()),
                // Edge uniqueness is checked across aspects; one aspect may repeat an edge.
                holderAspect("otherHolder", List.of(other), List.of(), List.of())),
            null);
    MergedEntityRegistry merged =
        new MergedEntityRegistry(registryOf(List.of(holder), List.of())).sealCoreEntities();

    UrnFieldReferenceException thrown =
        expectThrows(
            UrnFieldReferenceException.class,
            () ->
                merged.apply(
                    registryOf(List.of(widget()), List.of(reference("holder", "/items/*")))));
    assertTrue(thrown.getMessage().contains("Contains"));
    assertEquals(
        itemsTypes(merged.getEntitySpec("holder").getAspectSpec("holder")), List.of("dataset"));
    assertTrue(merged.findEntitySpec("widget").isEmpty());
  }

  @Test
  public void testPluginLoaderSkipsPluginOnReferenceErrorWhenIgnoringFailures()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = mock(MergedEntityRegistry.class);
    when(merged.apply(any(EntityRegistry.class)))
        .thenThrow(new UrnFieldReferenceException("upstreamLineage is typed DatasetUrn"));

    PluginEntityRegistryLoader loader =
        new PluginEntityRegistryLoader(
                TestConstants.BASE_DIRECTORY, 60, true, null, RetiredNameConflictListener.NONE)
            .withBaseRegistry(merged);
    loader.start(true);

    assertAllLoadsFailed(loader);
  }

  @Test
  public void testPluginLoaderFailsOnReferenceErrorWhenNotIgnoringFailures()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged = mock(MergedEntityRegistry.class);
    when(merged.apply(any(EntityRegistry.class)))
        .thenThrow(new UrnFieldReferenceException("upstreamLineage is typed DatasetUrn"));

    PluginEntityRegistryLoader loader =
        new PluginEntityRegistryLoader(
                TestConstants.BASE_DIRECTORY, 60, false, null, RetiredNameConflictListener.NONE)
            .withBaseRegistry(merged);
    try {
      loader.start(true);
      fail("Expected plugin load to fail on a referenceableFrom error");
    } catch (RuntimeException e) {
      assertTrue(
          e.getCause() instanceof UrnFieldReferenceException,
          "Expected referenceableFrom cause, got: " + e.getCause());
    }
    // Recorded even though the error is rethrown, so a hot-loaded plugin counts toward the retry
    // cap instead of being rebuilt on every scan.
    assertAllLoadsFailed(loader);
  }

  static void assertAllLoadsFailed(@Nonnull final PluginEntityRegistryLoader loader) {
    assertFalse(loader.getPatchRegistries().isEmpty());
    loader.getPatchRegistries().values().stream()
        .flatMap(versions -> versions.values().stream())
        .forEach(
            loaded ->
                assertEquals(
                    loaded.getSecond().getLoadResult(),
                    LoadStatus.FAILURE,
                    "Expected the plugin to be recorded as failed"));
  }

  private MergedEntityRegistry newMerged() {
    return new MergedEntityRegistry(stockRegistry).sealCoreEntities();
  }

  /** Two core entities sharing the synthetic {@code holder} aspect. */
  private static MergedEntityRegistry mergedWithHolder() throws EntityRegistryException {
    AspectSpec holder =
        holderAspect(
            "holder",
            List.of(relationshipField("/items/*", "LinksTo", List.of("dataset"))),
            List.of(
                new UrnValidationFieldSpec(
                    new PathSpec("validated"),
                    new UrnValidationAnnotation(false, true, List.of("dataset")),
                    new StringDataSchema())),
            List.of(
                new SearchableRefFieldSpec(
                    new PathSpec("ref"),
                    new SearchableRefAnnotation(
                        "ref",
                        SearchableAnnotation.FieldType.URN,
                        false,
                        1.0,
                        1,
                        "dataset",
                        List.of()),
                    new StringDataSchema())));
    EntitySpec holderA =
        new ConfigEntitySpec(
            "holderA", "holderAKey", List.of(keyAspect("holderAKey"), holder), null);
    EntitySpec holderB =
        new ConfigEntitySpec(
            "holderB", "holderBKey", List.of(keyAspect("holderBKey"), holder), null);
    return new MergedEntityRegistry(registryOf(List.of(holderA, holderB), List.of()))
        .sealCoreEntities();
  }

  private static EntitySpec widget() {
    return new ConfigEntitySpec("widget", "widgetKey", List.of(keyAspect("widgetKey")), null);
  }

  private static DeclaredUrnFieldReference reference(String aspect, String path) {
    return new DeclaredUrnFieldReference("widget", aspect, path);
  }

  private static List<String> itemsTypes(AspectSpec aspectSpec) {
    return aspectSpec.getRelationshipFieldSpecMap().get("/items/*").getValidDestinationTypes();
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
    RelationshipFieldSpec spec = aspectSpec.getRelationshipFieldSpecMap().get(path);
    if (spec == null) {
      fail(
          "No relationship at "
              + path
              + " on "
              + aspect
              + ". Known: "
              + aspectSpec.getRelationshipFieldSpecMap().keySet());
    }
    return spec;
  }

  private static String pluginYaml(String entityName, String aspect, String path) {
    return ""
        + "id: plugin\n"
        + "entities:\n"
        + "  - name: "
        + entityName
        + "\n"
        + "    keyAspect: dataProductKey\n"
        + "    aspects:\n"
        + "      - dataProducts\n"
        + "    referenceableFrom:\n"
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
    return patchRegistry(yaml, "0.0.1");
  }

  private static PatchEntityRegistry patchRegistry(String yaml, String version)
      throws Exception, EntityRegistryException {
    Path dir = Files.createTempDirectory("urn-field-reference");
    Path file = dir.resolve("entity-registry.yml");
    Files.writeString(file, yaml);
    return new PatchEntityRegistry(
        DataSchemaFactory.getInstance(),
        List.of(),
        file,
        "testPlugin",
        new ComparableVersion(version),
        null);
  }

  private static AspectSpec keyAspect(String name) {
    return new AspectSpec(
        new AspectAnnotation(name, false, false, null, 1L, false),
        List.of(),
        List.of(),
        List.of(),
        List.of(),
        List.of(),
        List.of(),
        List.of(),
        null,
        null);
  }

  private static AspectSpec holderAspect(
      String name,
      List<RelationshipFieldSpec> relationships,
      List<UrnValidationFieldSpec> urnValidations,
      List<SearchableRefFieldSpec> searchableRefs) {
    return new AspectSpec(
        new AspectAnnotation(name, false, false, null, 1L, false),
        List.of(),
        List.of(),
        relationships,
        List.of(),
        List.of(),
        searchableRefs,
        urnValidations,
        HOLDER_SCHEMA,
        null);
  }

  private static RelationshipFieldSpec relationshipField(
      String path, String relationshipName, List<String> destinations) {
    return new RelationshipFieldSpec(
        new PathSpec(path.substring(1).split("/")),
        new RelationshipAnnotation(
            relationshipName, destinations, true, false, null, null, null, null, null, null, false),
        new StringDataSchema());
  }

  private static EntityRegistry registryOf(
      List<EntitySpec> entities, List<DeclaredUrnFieldReference> references) {
    Map<String, EntitySpec> entitySpecs = new HashMap<>();
    Map<String, AspectSpec> aspectSpecs = new HashMap<>();
    for (EntitySpec entitySpec : entities) {
      entitySpecs.put(entitySpec.getName().toLowerCase(), entitySpec);
      for (AspectSpec aspectSpec : entitySpec.getAspectSpecs()) {
        aspectSpecs.put(aspectSpec.getName(), aspectSpec);
      }
    }
    return new EntityRegistry() {
      @Override
      public String getIdentifier() {
        return TEST_REGISTRY_ID;
      }

      @Nonnull
      @Override
      public RetiredNames getRetiredNames() {
        return RetiredNames.EMPTY;
      }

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
      public Optional<EntitySpec> findEntitySpec(@Nonnull String entityName) {
        return Optional.ofNullable(entitySpecs.get(entityName.toLowerCase()));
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
      public List<DeclaredUrnFieldReference> getUrnFieldReferences() {
        return references;
      }
    };
  }
}
