package com.linkedin.metadata.entity.versioning.policy;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.versionset.EntitySnapshotPolicy;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.testng.annotations.Test;

public class VersionSnapshotPolicyDefaultsTest {

  private static final EntityRegistry REGISTRY = TestOperationContexts.defaultEntityRegistry();

  private static VersionSnapshotPolicyDefaults load(String pluginPath) {
    return new VersionSnapshotPolicyDefaults(new PathMatchingResourcePatternResolver(), pluginPath);
  }

  @Test
  public void testShippedDefaultsLoadWithTheRightUnionMember() {
    VersionSnapshotPolicyDefaults defaults = load("");

    assertTrue(defaults.get("global").get().getPolicy().isGlobalSnapshotPolicy());
    EntitySnapshotPolicy dataset =
        defaults.get("dataset").get().getPolicy().getEntitySnapshotPolicy();
    assertEquals(dataset.getUrnKeyField(), "name");
    assertTrue(dataset.getExcludedAspects().contains("siblings"));
    assertEquals(dataset.getColumns().getExcludedAspects(), List.of("forms", "testResults"));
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
        plugins.resolve("nested/api.yml"),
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
  public void testEntryThatDoesNotMatchTheModelIsSkipped() throws Exception {
    Path plugins = Files.createTempDirectory("snapshot-policies");
    Files.writeString(
        plugins.resolve("bad.yaml"),
        "entities:\n"
            + "  api:\n    urnKeyField: id\n    forceOverwrite: true\n"
            + "  mlModel:\n    urnKeyField: name\n");

    VersionSnapshotPolicyDefaults defaults = load(plugins.toString());

    assertEquals(
        defaults.get("api").get().getPolicy().getEntitySnapshotPolicy().getExcludedAspects(),
        List.of("dataProducts", "semanticContent"),
        "the bad entry is skipped, so the shipped api default stays");
    assertTrue(
        defaults
            .get("mlModel")
            .get()
            .getPolicy()
            .getEntitySnapshotPolicy()
            .getExcludedAspects()
            .isEmpty());
  }

  @Test
  public void testListShapedSectionFailsTheLoad() throws Exception {
    Path plugins = Files.createTempDirectory("snapshot-policies");
    Files.writeString(
        plugins.resolve("list.yaml"), "entities:\n  - name: api\n    urnKeyField: id\n");

    assertThrows(IllegalArgumentException.class, () -> load(plugins.toString()));
  }
}
