package com.linkedin.metadata.entity.versioning.policy;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.versionset.EntitySnapshotPolicy;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.springframework.core.io.support.ResourcePatternResolver;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class VersionSnapshotPolicyDefaultsTest {

  private static final EntityRegistry REGISTRY = TestOperationContexts.defaultEntityRegistry();
  private static final String BAD_PLUGIN =
      "entities:\n"
          + "  api:\n    urnKeyField: id\n    forceOverwrite: true\n"
          + "  datset:\n    urnKeyField: name\n"
          + "  mlModel:\n    urnKeyField: noSuchField\n"
          + "  glossaryTerm:\n    urnKeyField: name\n";

  private static VersionSnapshotPolicyDefaults load(String pluginPath) {
    return new VersionSnapshotPolicyDefaults(
        new PathMatchingResourcePatternResolver(), pluginPath, REGISTRY);
  }

  /** A resolver that serves {@code yaml} in place of the classpath file at {@code location}. */
  private static ResourcePatternResolver replacing(String location, String yaml) {
    return new PathMatchingResourcePatternResolver() {
      @Override
      public Resource getResource(String requested) {
        return location.equals(requested)
            ? new ByteArrayResource(yaml.getBytes(UTF_8), location)
            : super.getResource(requested);
      }
    };
  }

  @Test
  public void testShippedDefaultsLoadWithTheRightUnionMember() {
    VersionSnapshotPolicyDefaults defaults = load("");

    assertTrue(defaults.get("global").get().getPolicy().isGlobalSnapshotPolicy());
    EntitySnapshotPolicy dataset =
        defaults.get("dataset").get().getPolicy().getEntitySnapshotPolicy();
    assertEquals(dataset.getUrnKeyField(), "name");
    assertTrue(
        dataset
            .getExcludedAspects()
            .containsAll(
                List.of(
                    "aliases",
                    "datasetDeprecation",
                    "deprecation",
                    "icebergCatalogInfo",
                    "incidentsSummary",
                    "siblings")));
    assertTrue(
        dataset
            .getColumns()
            .getExcludedAspects()
            .containsAll(List.of("deprecation", "forms", "incidentsSummary", "testResults")));
    assertFalse(defaults.get("chart").isPresent());
  }

  @Test
  public void testShippedDefaultsFitTheEntityRegistry() {
    load("")
        .all()
        .forEach(
            (id, info) ->
                assertEquals(VersionSnapshotPolicyChecks.check(id, info, REGISTRY), List.of(), id));
  }

  @Test
  public void testPluginFilesReplaceEntriesById() throws Exception {
    Path plugins = Files.createTempDirectory("snapshot-policies");
    Files.createDirectories(plugins.resolve("nested"));
    Files.writeString(
        plugins.resolve("nested/api.yaml"),
        "entities:\n  api:\n    urnKeyField: id\n    writableAspects: [globalTags]\n");

    VersionSnapshotPolicyDefaults defaults = load(plugins.toString());

    EntitySnapshotPolicy api = defaults.get("api").get().getPolicy().getEntitySnapshotPolicy();
    assertEquals(api.getWritableAspects(), List.of("globalTags"));
    assertTrue(api.getExcludedAspects().isEmpty(), "the entry is replaced, not merged");
    assertTrue(defaults.get("dataset").isPresent(), "other entries are kept");
  }

  @Test
  public void testPluginFilesThatAreNotYamlAreIgnored() throws Exception {
    Path plugins = Files.createTempDirectory("snapshot-policies");
    Files.writeString(plugins.resolve("README.md"), "Snapshot policies: [unclosed");
    Files.writeString(
        plugins.resolve("api.json"), "{\"entities\": {\"api\": {\"urnKeyField\": \"id\"}}}");

    VersionSnapshotPolicyDefaults defaults = load(plugins.toString());

    assertEquals(
        defaults.get("api").get().getPolicy().getEntitySnapshotPolicy().getExcludedAspects(),
        List.of("dataProducts", "semanticContent"));
  }

  @Test
  public void testPluginFilesApplyInPathOrderWhateverTheirExtension() throws Exception {
    Path plugins = Files.createTempDirectory("snapshot-policies");
    Files.writeString(
        plugins.resolve("a.yml"),
        "entities:\n  api:\n    urnKeyField: id\n    writableAspects: [globalTags]\n");
    Files.writeString(plugins.resolve("b.yaml"), "entities:\n  api:\n    urnKeyField: id\n");

    VersionSnapshotPolicyDefaults defaults = load(plugins.toString());

    assertTrue(
        defaults
            .get("api")
            .get()
            .getPolicy()
            .getEntitySnapshotPolicy()
            .getWritableAspects()
            .isEmpty(),
        "b.yaml sorts after a.yml, so its entry wins");
  }

  @Test
  public void testYmlPluginFilesAreRead() throws Exception {
    Path plugins = Files.createTempDirectory("snapshot-policies");
    Files.writeString(plugins.resolve("api.yml"), "entities:\n  api:\n    urnKeyField: id\n");

    VersionSnapshotPolicyDefaults defaults = load(plugins.toString());

    assertTrue(
        defaults
            .get("api")
            .get()
            .getPolicy()
            .getEntitySnapshotPolicy()
            .getExcludedAspects()
            .isEmpty());
  }

  @Test
  public void testRejectedPluginFileIsRememberedForTheTypesItNames() throws Exception {
    Path plugins = Files.createTempDirectory("snapshot-policies");
    Files.writeString(plugins.resolve("bad.yaml"), BAD_PLUGIN);

    VersionSnapshotPolicyDefaults defaults = load(plugins.toString());

    assertTrue(defaults.rejectedPolicyFile("glossaryTerm").get().contains("bad.yaml"));
    assertTrue(defaults.rejectedPolicyFile("api").isPresent());
    assertFalse(defaults.rejectedPolicyFile("dataset").isPresent(), "not named in the file");
  }

  @Test
  public void testUnreadablePluginFileIsRememberedForEveryType() throws Exception {
    Path plugins = Files.createTempDirectory("snapshot-policies");
    Files.writeString(plugins.resolve("broken.yml"), "entities: [unclosed");

    VersionSnapshotPolicyDefaults defaults = load(plugins.toString());

    assertTrue(defaults.rejectedPolicyFile("dataset").get().contains("broken.yml"));
  }

  @Test
  public void testDuplicateKeyRejectsPluginFile() throws Exception {
    Path plugins = Files.createTempDirectory("snapshot-policies");
    Files.writeString(
        plugins.resolve("dup.yaml"),
        "entities:\n  api:\n    urnKeyField: id\n    urnKeyField: id\n");

    VersionSnapshotPolicyDefaults defaults = load(plugins.toString());

    assertTrue(defaults.rejectedPolicyFile("api").get().contains("dup.yaml"));
  }

  @Test
  public void testMissingPluginPathRejectsEveryType() throws Exception {
    Path missing = Files.createTempDirectory("snapshot-policies").resolve("absent");

    VersionSnapshotPolicyDefaults defaults = load(missing.toString());

    assertTrue(defaults.rejectedPolicyFile("dataset").isPresent());
  }

  @Test
  public void testRejectedGlobalEntryFailsOnlyTheTypesItsFileNames() throws Exception {
    Path plugins = Files.createTempDirectory("snapshot-policies");
    Files.writeString(
        plugins.resolve("bad.yaml"),
        "global:\n  notAField: true\nentities:\n  api:\n    urnKeyField: id\n");

    VersionSnapshotPolicyDefaults defaults = load(plugins.toString());

    assertTrue(defaults.rejectedPolicyFile("api").get().contains("bad.yaml"));
    assertFalse(defaults.rejectedPolicyFile("dataset").isPresent(), "not named in the file");
  }

  @Test
  public void testTypeAValidPluginFileDefinesIsNotRejected() throws Exception {
    Path plugins = Files.createTempDirectory("snapshot-policies");
    Files.writeString(plugins.resolve("a-bad.yaml"), BAD_PLUGIN);
    Files.writeString(plugins.resolve("z-good.yaml"), "entities:\n  api:\n    urnKeyField: id\n");
    Files.writeString(plugins.resolve("broken.yml"), "entities: [unclosed");

    VersionSnapshotPolicyDefaults defaults = load(plugins.toString());

    assertFalse(defaults.rejectedPolicyFile("api").isPresent());
    assertTrue(defaults.rejectedPolicyFile("glossaryTerm").isPresent());
  }

  @Test
  public void testBadPluginFileIsDroppedWholeWhileAGoodOneLoads() throws Exception {
    Path plugins = Files.createTempDirectory("snapshot-policies");
    Files.writeString(plugins.resolve("bad.yaml"), BAD_PLUGIN);
    Files.writeString(
        plugins.resolve("good.yaml"), "entities:\n  dataProduct:\n    urnKeyField: id\n");

    VersionSnapshotPolicyDefaults defaults = load(plugins.toString());

    assertEquals(
        defaults
            .get("glossaryTerm")
            .get()
            .getPolicy()
            .getEntitySnapshotPolicy()
            .getExcludedAspects(),
        List.of("deprecation", "forms", "testResults"),
        "the valid entry of the bad file is not loaded either");
    assertEquals(
        defaults.get("api").get().getPolicy().getEntitySnapshotPolicy().getExcludedAspects(),
        List.of("dataProducts", "semanticContent"));
    assertTrue(
        defaults
            .get("dataProduct")
            .get()
            .getPolicy()
            .getEntitySnapshotPolicy()
            .getExcludedAspects()
            .isEmpty(),
        "the good file loads");
  }

  @Test
  public void testEveryProblemOfAFileIsCollected() throws Exception {
    Path bad = Files.createTempFile("snapshot-policies", ".yaml");
    Files.writeString(bad, BAD_PLUGIN);

    VersionSnapshotPolicyDefaults.PolicyFile file =
        VersionSnapshotPolicyDefaults.read(new FileSystemResource(bad), REGISTRY);

    String problems = String.join("\n", file.problems());
    assertTrue(problems.contains("entities.api:"), "schema mismatch: " + problems);
    assertTrue(problems.contains("entities.datset:"), "unknown entity type: " + problems);
    assertTrue(problems.contains("entities.mlModel:"), "registry mismatch: " + problems);
    assertFalse(problems.contains("entities.glossaryTerm"), problems);
  }

  @DataProvider
  public Object[][] invalidBundledFiles() {
    String overlay = VersionSnapshotPolicyDefaults.OVERLAY_RESOURCE;
    String shipped = VersionSnapshotPolicyDefaults.DEFAULT_RESOURCE;
    return new Object[][] {
      {overlay, "entities:\n  - name: api\n    urnKeyField: id\n", "entities:"},
      {overlay, "entities:\n  api:\n    urnKeyField: id\n    forceOverwrite: true\n", "api"},
      {overlay, "entities:\n  datset:\n    urnKeyField: name\n", "datset"},
      {overlay, "entities:\n  dataset:\n    urnKeyField: noSuchField\n", "dataset"},
      {overlay, "global:\n  settings:\n    unknown: x\n", "global"},
      {shipped, "entites:\n  dataset:\n    urnKeyField: name\n", "entites"},
    };
  }

  @Test(dataProvider = "invalidBundledFiles")
  public void testInvalidBundledFileFailsStartup(String location, String yaml, String entry) {
    IllegalArgumentException e =
        expectThrows(
            IllegalArgumentException.class,
            () -> new VersionSnapshotPolicyDefaults(replacing(location, yaml), "", REGISTRY));

    assertTrue(e.getMessage().contains(entry), e.getMessage());
  }

  @Test
  public void testEveryProblemOfABundledFileIsReported() {
    IllegalArgumentException e =
        expectThrows(
            IllegalArgumentException.class,
            () ->
                new VersionSnapshotPolicyDefaults(
                    replacing(VersionSnapshotPolicyDefaults.OVERLAY_RESOURCE, BAD_PLUGIN),
                    "",
                    REGISTRY));

    assertTrue(e.getMessage().contains("entities.api:"), e.getMessage());
    assertTrue(e.getMessage().contains("entities.datset:"), e.getMessage());
    assertTrue(e.getMessage().contains("entities.mlModel:"), e.getMessage());
  }
}
