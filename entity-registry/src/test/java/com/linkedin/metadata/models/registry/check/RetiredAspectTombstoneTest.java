package com.linkedin.metadata.models.registry.check;

import static com.linkedin.metadata.models.AspectIndexNamesTest.RETIRABLE_ASPECT_PDL;
import static com.linkedin.metadata.models.AspectIndexNamesTest.aspectSpec;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.linkedin.data.schema.annotation.PathSpecBasedSchemaAnnotationVisitor;
import com.linkedin.metadata.models.AspectIndexNames;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.ConfigEntitySpec;
import com.linkedin.metadata.models.registry.ConfigEntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.check.RetiredAspectTombstone.NoEntryException;
import com.linkedin.metadata.models.registry.config.Entities;
import com.linkedin.metadata.models.registry.config.RetiredAspect;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class RetiredAspectTombstoneTest {

  /** Core aspects from metadata-models, so the task's path is tested with real annotations. */
  private static final String REGISTRY =
      """
      id: core
      entities:
        - name: dataset
          keyAspect: datasetKey
          aspects:
            - status
            - globalTags
      """;

  private static final ObjectMapper YAML_MAPPER = new ObjectMapper(new YAMLFactory());

  private final ByteArrayOutputStream out = new ByteArrayOutputStream();
  private final ByteArrayOutputStream err = new ByteArrayOutputStream();

  @BeforeClass
  public void disableAssert() {
    // Building the registry's specs trips an assert in Pegasus' annotation visitor.
    PathSpecBasedSchemaAnnotationVisitor.class
        .getClassLoader()
        .setClassAssertionStatus(PathSpecBasedSchemaAnnotationVisitor.class.getName(), false);
  }

  @BeforeMethod
  public void clearOutput() {
    out.reset();
    err.reset();
  }

  @Test
  public void testEntryListsEveryNameAndParsesBackIntoTheSameTombstone() throws Exception {
    AspectSpec aspect = aspectSpec(RETIRABLE_ASPECT_PDL);

    String entry =
        RetiredAspectTombstone.entry(registryWith(aspect), "retirableEntity", "retirableAspect");

    assertEquals(
        entry,
        "- {entity: retirableEntity, name: retirableAspect, searchFields: [description,"
            + " descriptionSystemModifiedAt, hasDescription, labels, labelsChangedAt, noteText,"
            + " numLabels, source, usageScore], relationships: [Contains, OwnedBy]}");
    AspectIndexNames names = AspectIndexNames.of(aspect);
    assertEquals(
        parseEntry(entry),
        new RetiredAspect(
            "retirableEntity", "retirableAspect", names.searchFields(), names.relationships()));
  }

  @Test
  public void testTaskPrintsAnEntryTheRegistryLoadsAsTheAspectsTombstone() throws Exception {
    Path registryFile = Files.createTempFile("entity-registry", ".yml");
    Files.writeString(registryFile, REGISTRY);
    ConfigEntityRegistry before = registry(REGISTRY);
    AspectIndexNames names =
        AspectIndexNames.of(before.getEntitySpec("dataset").getAspectSpec("globalTags"));
    assertFalse(names.searchFields().isEmpty());
    assertFalse(names.relationships().isEmpty());

    // Any case finds the aspect; the entry spells it as the registry does.
    int exitCode = run(registryFile.toString(), "DataSet", "GLOBALTAGS");

    assertEquals(exitCode, 0, err.toString(StandardCharsets.UTF_8));
    String entry = out.toString(StandardCharsets.UTF_8).strip();
    assertTrue(entry.startsWith("- {entity: dataset, name: globalTags, "), entry);
    // Retire it: drop it from the entity type and add the printed entry under retired.aspects.
    String after =
        REGISTRY.replace("      - globalTags\n", "") + "retired:\n  aspects:\n    " + entry + "\n";
    assertEquals(
        registry(after).getRetiredNames().getAspects(),
        List.of(
            new RetiredAspect(
                "dataset", "globalTags", names.searchFields(), names.relationships())));
  }

  @Test
  public void testUnknownEntityTypeOrAspectHasNoEntry() {
    EntityRegistry registry = registryWith(aspectSpec(RETIRABLE_ASPECT_PDL));

    NoEntryException noEntityType =
        expectThrows(
            NoEntryException.class,
            () -> RetiredAspectTombstone.entry(registry, "missingEntity", "retirableAspect"));
    assertTrue(noEntityType.getMessage().contains("'missingEntity'"));
    NoEntryException noAspect =
        expectThrows(
            NoEntryException.class,
            () -> RetiredAspectTombstone.entry(registry, "retirableEntity", "missingAspect"));
    assertTrue(noAspect.getMessage().contains("'missingAspect'"));
  }

  @Test
  public void testUnknownAspectFailsTheTaskWithItsReason() throws Exception {
    Path registryFile = Files.createTempFile("entity-registry", ".yml");
    Files.writeString(registryFile, REGISTRY);

    assertEquals(run(registryFile.toString(), "dataset", "missingAspect"), 1);
    assertEquals(out.size(), 0);
    assertTrue(err.toString(StandardCharsets.UTF_8).contains("'missingAspect'"));
  }

  @DataProvider
  public Object[][] protectedAspects() {
    return new Object[][] {{"status"}, {"datasetKey"}};
  }

  @Test(dataProvider = "protectedAspects")
  public void testProtectedAspectHasNoEntry(String aspect) {
    ConfigEntityRegistry registry = registry(REGISTRY);

    NoEntryException e =
        expectThrows(
            NoEntryException.class,
            () -> RetiredAspectTombstone.entry(registry, "dataset", aspect));
    assertTrue(e.getMessage().contains("protected"), e.getMessage());
  }

  @DataProvider
  public Object[][] cantRun() {
    return new Object[][] {
      {new String[] {"entity-registry.yml", "dataset"}},
      {new String[] {"entity-registry.yml", "dataset", " "}},
      {new String[] {"entity-registry.yml", "", "globalTags"}},
      {new String[] {"no/such/entity-registry.yml", "dataset", "globalTags"}},
    };
  }

  @Test(dataProvider = "cantRun")
  public void testMissingArgumentOrRegistryCantRun(String[] args) {
    assertEquals(RetiredAspectTombstone.run(args, printStream(out), printStream(err)), 2);
    assertEquals(out.size(), 0);
    assertFalse(err.toString(StandardCharsets.UTF_8).isBlank());
  }

  @DataProvider
  public Object[][] yamlNames() {
    return new Object[][] {
      {"fieldPaths", "fieldPaths"},
      {"_entityName", "_entityName"},
      {"structuredProperties.x_1", "structuredProperties.x_1"},
      {"on", "\"on\""},
      {"Null", "\"Null\""},
      {"has space", "\"has space\""},
      {"a,b", "\"a,b\""},
      {"key: value", "\"key: value\""},
      {"1st", "\"1st\""},
      {"say \"hi\"", "\"say \\\"hi\\\"\""},
    };
  }

  @Test(dataProvider = "yamlNames")
  public void testNameIsQuotedOnlyWhenYamlWouldReadItAsSomethingElse(String name, String yaml)
      throws Exception {
    assertEquals(RetiredAspectTombstone.yamlName(name), yaml);
    RetiredAspect parsed =
        parseEntry(
            String.format(
                "- {entity: dataset, name: oldAspect, searchFields: [%s], relationships: [%s]}",
                yaml, yaml));
    assertEquals(parsed.getSearchFields(), List.of(name));
    assertEquals(parsed.getRelationships(), List.of(name));
  }

  private int run(String... args) {
    return RetiredAspectTombstone.run(args, printStream(out), printStream(err));
  }

  private static PrintStream printStream(ByteArrayOutputStream bytes) {
    return new PrintStream(bytes, true, StandardCharsets.UTF_8);
  }

  private static EntityRegistry registryWith(AspectSpec aspect) {
    EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.findEntitySpec("retirableEntity"))
        .thenReturn(
            Optional.of(
                new ConfigEntitySpec(
                    "retirableEntity", "retirableEntityKey", List.of(aspect), null)));
    return registry;
  }

  private static ConfigEntityRegistry registry(String yaml) {
    return new ConfigEntityRegistry(
        new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)));
  }

  /** The entry, read as the registry reads its file, with the same model and YAML mapper. */
  private static RetiredAspect parseEntry(String entry) throws Exception {
    Entities entities =
        YAML_MAPPER.readValue(
            "entities: []\nretired:\n  aspects:\n    " + entry + "\n", Entities.class);
    assertEquals(entities.getRetired().getAspects().size(), 1);
    return entities.getRetired().getAspects().get(0);
  }
}
