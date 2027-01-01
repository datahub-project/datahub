package com.linkedin.metadata.models.registry;

import static com.linkedin.metadata.models.registry.RelationshipEdgeUniquenessMergeTest.aspectWithRelationship;
import static com.linkedin.metadata.models.registry.RelationshipEdgeUniquenessMergeTest.keyAspect;
import static com.linkedin.metadata.models.registry.RelationshipEdgeUniquenessMergeTest.registryOf;
import static org.testng.Assert.*;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.linkedin.data.schema.annotation.PathSpecBasedSchemaAnnotationVisitor;
import com.linkedin.metadata.models.ConfigEntitySpec;
import com.linkedin.metadata.models.DataSchemaFactory;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.config.Entities;
import com.linkedin.metadata.models.registry.config.Retired;
import com.linkedin.metadata.models.registry.config.RetiredAspect;
import com.linkedin.metadata.models.registry.config.RetiredEntity;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import org.apache.maven.artifact.versioning.ComparableVersion;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** Reading the {@code retired} section from registry files, and merging it across registries. */
public class RetiredNamesRegistryTest {

  private static final String CORE_YAML =
      """
      id: core
      entities:
        - name: dataset
          keyAspect: datasetKey
          aspects:
            - status
      retired:
        entities:
          - constraint
          - {name: oldThing, cascade: true}
        aspects:
          - entity: dataset
            name: oldAspect
            searchFields: [oldField]
            relationships: [OldRel]
      """;

  private static final String PLUGIN_ROOT = "src/test/resources/retired_plugin_registries";
  private static final Path PLUGIN_A =
      Paths.get(PLUGIN_ROOT, "plugin-a", "0.0.1", "entity-registry.yaml");
  private static final TombstoneOrigin PLUGIN_A_ORIGIN =
      new TombstoneOrigin.Plugin("plugin-a", new ComparableVersion("0.0.1"));

  private static final ObjectMapper LENIENT_READER =
      new ObjectMapper(new YAMLFactory())
          .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

  @BeforeClass
  public void disableAssert() {
    // Building the snapshot registry's specs trips an assert in Pegasus' annotation visitor.
    PathSpecBasedSchemaAnnotationVisitor.class
        .getClassLoader()
        .setClassAssertionStatus(PathSpecBasedSchemaAnnotationVisitor.class.getName(), false);
  }

  @Test
  public void testCoreFileReadsBothEntityFormsAndAspects() {
    RetiredNames retired = config(CORE_YAML).getRetiredNames();

    assertEquals(
        retired.getEntities(),
        List.of(new RetiredEntity("constraint", false), new RetiredEntity("oldThing", true)));
    assertEquals(
        retired.getAspects(),
        List.of(new RetiredAspect("dataset", "oldAspect", List.of("oldField"), List.of("OldRel"))));
    assertEquals(retired.getEntityOrigins("oldThing"), List.of(TombstoneOrigin.CORE));
    assertEquals(retired.getAspectOrigins("dataset", "oldAspect"), List.of(TombstoneOrigin.CORE));
  }

  @Test
  public void testFileWithoutRetiredHasNoTombstones() {
    String yaml =
        """
        id: core
        entities:
          - name: dataset
            keyAspect: datasetKey
            aspects:
              - status
        """;

    assertTrue(config(yaml).getRetiredNames().isEmpty());
  }

  @DataProvider
  public Object[][] misspelledKeys() {
    return new Object[][] {
      {"retired:\n  entity:\n    - constraint\n"},
      {"retired:\n  entities:\n    - {name: constraint, cascde: true}\n"},
      {"retired:\n  aspects:\n    - {entity: dataset, name: oldAspect, searchField: [oldField]}\n"},
    };
  }

  @Test(dataProvider = "misspelledKeys")
  public void testMisspelledKeyUnderRetiredFailsTheLoad(String retiredYaml) {
    String yaml = "id: core\nentities: []\n" + retiredYaml;

    assertThrows(IllegalArgumentException.class, () -> config(yaml));
    // Refused even by a reader that ignores unknown keys elsewhere.
    assertThrows(JsonMappingException.class, () -> LENIENT_READER.readValue(yaml, Entities.class));
  }

  @Test
  public void testPluginFileIsRead() throws Exception, EntityRegistryException {
    RetiredNames retired = plugin(PLUGIN_A, "plugin-a").getRetiredNames();

    assertTrue(retired.isRetired("pluginAThing"));
    assertTrue(retired.isRetired("dataset", "pluginAAspect"));
    assertFalse(retired.isRetired("chart", "pluginAAspect"));
    assertEquals(retired.getEntityOrigins("pluginAThing"), List.of(PLUGIN_A_ORIGIN));
    assertEquals(retired.getAspectOrigins("dataset", "pluginAAspect"), List.of(PLUGIN_A_ORIGIN));
  }

  @Test
  public void testMergedRegistryHasCoreAndPluginTombstones()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry merged =
        new MergedEntityRegistry(config(CORE_YAML)).apply(plugin(PLUGIN_A, "plugin-a"));

    RetiredNames retired = merged.getRetiredNames();
    assertTrue(retired.isRetired("constraint"));
    assertTrue(retired.isRetired("pluginAThing"));
    assertTrue(retired.isRetired("dataset", "oldAspect"));
    assertTrue(retired.isRetired("dataset", "pluginAAspect"));
    assertEquals(retired.getEntityOrigins("constraint"), List.of(TombstoneOrigin.CORE));
    assertEquals(retired.getAspectOrigins("dataset", "oldAspect"), List.of(TombstoneOrigin.CORE));
    assertEquals(retired.getEntityOrigins("pluginAThing"), List.of(PLUGIN_A_ORIGIN));
    assertEquals(retired.getAspectOrigins("dataset", "pluginAAspect"), List.of(PLUGIN_A_ORIGIN));
  }

  @Test
  public void testGmsRegistryShapeHasCoreTombstones() throws EntityRegistryException {
    // GMS merges the core file into a registry built on the snapshot registry, so core tombstones
    // arrive through apply(), not the merged registry's constructor.
    MergedEntityRegistry merged =
        new MergedEntityRegistry(new SnapshotEntityRegistry()).apply(config(CORE_YAML));

    assertTrue(merged.getRetiredNames().isRetired("constraint"));
    assertTrue(merged.getRetiredNames().isRetired("dataset", "oldAspect"));
    assertEquals(
        merged.getRetiredNames().getEntityOrigins("constraint"), List.of(TombstoneOrigin.CORE));
  }

  @Test
  public void testPluginLoaderMergesEveryPluginsTombstones() throws Exception {
    MergedEntityRegistry merged = new MergedEntityRegistry(config(CORE_YAML));

    new PluginEntityRegistryLoader(PLUGIN_ROOT, 60, false, null, RetiredNameConflictListener.NONE)
        .withBaseRegistry(merged)
        .start(true);

    RetiredNames retired = merged.getRetiredNames();
    assertTrue(retired.isRetired("constraint"));
    assertTrue(retired.isRetired("dataset", "oldAspect"));
    assertTrue(retired.isRetired("pluginAThing"));
    assertTrue(retired.isRetired("dataset", "pluginAAspect"));
    assertTrue(retired.isRetired("chart", "pluginBAspect"));
    assertFalse(retired.isRetired("dataset", "pluginBAspect"));
    // Named after the plugin's folders, as the loader knows it.
    assertEquals(retired.getEntityOrigins("pluginAThing"), List.of(PLUGIN_A_ORIGIN));
    assertEquals(
        retired.getAspectOrigins("chart", "pluginBAspect"),
        List.of(new TombstoneOrigin.Plugin("plugin-b", new ComparableVersion("0.0.1"))));
  }

  @Test
  public void testPluginFileWithoutEntitiesKeyStillMergesItsTombstones() throws Exception {
    MergedEntityRegistry merged = new MergedEntityRegistry(config(CORE_YAML));

    // Soft-ignore, the production default, would hide a failed load of the plugin.
    new PluginEntityRegistryLoader(
            "src/test/resources/retired_only_plugin_registries",
            60,
            true,
            null,
            RetiredNameConflictListener.NONE)
        .withBaseRegistry(merged)
        .start(true);

    RetiredNames retired = merged.getRetiredNames();
    assertTrue(retired.isRetired("pluginCThing"));
    assertTrue(retired.isRetired("chart", "pluginCAspect"));
    assertEquals(
        retired.getEntityOrigins("pluginCThing"),
        List.of(new TombstoneOrigin.Plugin("plugin-c", new ComparableVersion("0.0.1"))));
  }

  @Test
  public void testFailedApplyLeavesTombstonesUnchanged() throws EntityRegistryException {
    EntitySpec base =
        new ConfigEntitySpec(
            "dataset",
            "datasetKey",
            List.of(keyAspect(), aspectWithRelationship("aspectA", "OwnedBy", List.of("corpuser"))),
            "primary");
    // Passes the schema checks and fails edge uniqueness, which runs after them.
    EntitySpec conflicting =
        new ConfigEntitySpec(
            "dataset",
            "datasetKey",
            List.of(aspectWithRelationship("aspectB", "OwnedBy", List.of("corpuser"))),
            "primary");
    MergedEntityRegistry merged =
        new MergedEntityRegistry(registryOf(base, retiring("constraint")));
    RetiredNames before = merged.getRetiredNames();

    assertThrows(
        RelationshipEdgeUniquenessException.class,
        () -> merged.apply(registryOf(conflicting, retiring("conflictingPluginThing"))));

    assertEquals(merged.getRetiredNames(), before);
    assertFalse(merged.getRetiredNames().isRetired("conflictingPluginThing"));
  }

  private static RetiredNames retiring(String entityType) {
    return RetiredNames.of(
        new Retired(List.of(RetiredEntity.fromName(entityType)), null), TombstoneOrigin.CORE);
  }

  private static ConfigEntityRegistry config(String yaml) {
    return new ConfigEntityRegistry(
        new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)));
  }

  private static PatchEntityRegistry plugin(Path registryFile, String registryName)
      throws Exception, EntityRegistryException {
    return new PatchEntityRegistry(
        DataSchemaFactory.getInstance(),
        List.of(),
        registryFile,
        registryName,
        new ComparableVersion("0.0.1"),
        null);
  }
}
