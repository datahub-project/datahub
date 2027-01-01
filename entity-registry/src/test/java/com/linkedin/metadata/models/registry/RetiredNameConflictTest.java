package com.linkedin.metadata.models.registry;

import static org.testng.Assert.*;

import com.linkedin.metadata.models.DataSchemaFactory;
import com.linkedin.metadata.models.registry.config.EntityRegistryLoadResult;
import com.linkedin.metadata.models.registry.config.LoadStatus;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;
import org.apache.maven.artifact.versioning.ComparableVersion;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The conflict checks between registered names and tombstones: one test per row of the design's
 * "Conflicts fail loudly" summary, plus protected names. Every loader runs with {@code
 * ignoreFailureWhenLoadingRegistry=true}, so each refusal shows the check is fatal regardless.
 *
 * <p>The loader builds each plugin folder on a classpath scan of its own, which takes seconds, so
 * only one test loads a plugin through it. Rows between two plugins apply built versions to the
 * registry instead: the same check, run where the registry adds a source.
 */
public class RetiredNameConflictTest {

  /** Core before its tombstones apply, like the Snapshot registry in GMS. */
  private static final String BASE_YAML =
      """
      id: base
      entities:
        - name: dataset
          keyAspect: datasetKey
          aspects:
            - status
        - name: chart
          keyAspect: chartKey
          aspects:
            - status
      """;

  private static final String CORE_YAML =
      """
      id: core
      entities:
        - name: dataset
          keyAspect: datasetKey
          aspects:
            - status
        - name: chart
          keyAspect: chartKey
          aspects:
            - status
      retired:
        entities:
          - dataHubView
        aspects:
          - entity: dataset
            name: oldCoreAspect
      """;

  private static final String ATTACHES_DATASET_PROPERTIES =
      """
      entities:
        - name: dataset
          aspects:
            - datasetProperties
      """;

  private static final String RETIRES_DATASET_PROPERTIES =
      """
      entities: []
      retired:
        aspects:
          - entity: dataset
            name: datasetProperties
      """;

  private Path scratch;
  private Path pluginRoot;

  @BeforeMethod
  public void createPluginRoot() throws IOException {
    scratch = Files.createTempDirectory("retired-name-conflicts");
    pluginRoot = Files.createDirectory(scratch.resolve("plugins"));
  }

  @AfterMethod(alwaysRun = true)
  public void deletePluginRoot() throws IOException {
    try (Stream<Path> paths = Files.walk(scratch)) {
      for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
        Files.deleteIfExists(path);
      }
    }
  }

  @Test
  public void testCoreRetiresItsEntityType() throws Exception, EntityRegistryException {
    MergedEntityRegistry registry = core();

    assertTrue(registry.getRetiredNames().isRetired("dataHubView"));
    assertTrue(registry.getRetiredNames().isRetired("dataset", "oldCoreAspect"));
  }

  @Test
  public void testCoreRetiresATypeAnotherCoreRegistryStillRegisters() {
    String baseWithConstraint =
        BASE_YAML
            + """
              - name: dataHubView
                keyAspect: dataHubViewKey
                aspects:
                  - dataHubViewInfo
            """;
    MergedEntityRegistry registry = new MergedEntityRegistry(config(baseWithConstraint));

    RetiredNameConflictException conflict =
        expectThrows(RetiredNameConflictException.class, () -> registry.apply(config(CORE_YAML)));

    assertConflict(conflict, "dataHubView", "ConfigEntityRegistry");
    assertFalse(registry.getRetiredNames().isRetired("dataHubView"));
  }

  @Test
  public void testPluginRetiresItsOwnNamesWithOlderFoldersRemoved()
      throws Exception, EntityRegistryException {
    // Retires datasetProperties, which own-model 0.0.2 registers in the tests below: a running
    // loader refuses that while 0.0.2 is loaded, and with 0.0.2's folder removed a restart loads
    // it.
    plugin(
        "own-model",
        "0.0.3",
        """
        entities:
          - name: dataset
            aspects:
              - editableDatasetProperties
        retired:
          entities:
            - ownOldThing
          aspects:
            - entity: dataset
              name: datasetProperties
        """);
    MergedEntityRegistry registry = core();

    PluginEntityRegistryLoader loader = startLoader(registry, 60, RetiredNameConflictListener.NONE);

    assertEquals(loadResult(loader, "own-model", "0.0.3").getLoadResult(), LoadStatus.SUCCESS);
    assertTrue(registry.getRetiredNames().isRetired("ownOldThing"));
    assertTrue(registry.getRetiredNames().isRetired("dataset", "datasetProperties"));
    assertTrue(registry.getEntitySpec("dataset").hasAspect("editableDatasetProperties"));
  }

  @Test
  public void testPluginRetiresItsOwnNameWhileAnOlderVersionStillRegistersIt()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry registry =
        core().apply(builtPlugin("own-model", "0.0.2", ATTACHES_DATASET_PROPERTIES));
    PatchEntityRegistry retiring = builtPlugin("own-model", "0.0.3", RETIRES_DATASET_PROPERTIES);

    RetiredNameConflictException conflict =
        expectThrows(RetiredNameConflictException.class, () -> registry.apply(retiring));

    assertConflict(conflict, "own-model 0.0.3", "datasetProperties", "own-model 0.0.2");
  }

  @Test
  public void testPluginStillRegistersCoresRetiredEntityType()
      throws Exception, EntityRegistryException {
    // acmeConstraintNotes has no schema: the check must fail first, or the missing schema would be
    // swallowed and the process would start without the plugin.
    plugin(
        "acme-governance",
        "1.0.0",
        """
        entities:
          - name: dataHubView
            aspects:
              - acmeConstraintNotes
        """);

    RetiredNameConflictException conflict = assertRefusedAtStartup(core());

    assertConflict(conflict, "acme-governance 1.0.0", "'dataHubView'", "core");
  }

  @Test
  public void testPluginEntityTypeListsAnAspectCoreRetiredFromIt()
      throws Exception, EntityRegistryException {
    plugin(
        "acme-model",
        "1.0.0",
        """
        entities:
          - name: dataset
            aspects:
              - oldCoreAspect
        """);

    RetiredNameConflictException conflict = assertRefusedAtStartup(core());

    assertConflict(conflict, "acme-model 1.0.0", "oldCoreAspect", "core");
  }

  @Test
  public void testPluginRetiresCoresDataset() throws Exception, EntityRegistryException {
    plugin(
        "acme-model",
        "1.0.0",
        """
        entities: []
        retired:
          entities:
            - dataset
        """);

    RetiredNameConflictException conflict = assertRefusedAtStartup(core());

    assertConflict(conflict, "acme-model 1.0.0", "'dataset'", "core");
  }

  @DataProvider
  public Object[][] retiringPluginFirst() {
    return new Object[][] {{false}, {true}};
  }

  @Test(dataProvider = "retiringPluginFirst")
  public void testPluginRetiresAnAspectAnotherPluginStillRegisters(boolean retiringPluginFirst)
      throws Exception, EntityRegistryException {
    String first = retiringPluginFirst ? RETIRES_DATASET_PROPERTIES : ATTACHES_DATASET_PROPERTIES;
    String second = retiringPluginFirst ? ATTACHES_DATASET_PROPERTIES : RETIRES_DATASET_PROPERTIES;
    MergedEntityRegistry registry = core().apply(builtPlugin("a-model", "1.0.0", first));
    PatchEntityRegistry secondPlugin = builtPlugin("b-model", "1.0.0", second);

    RetiredNameConflictException conflict =
        expectThrows(RetiredNameConflictException.class, () -> registry.apply(secondPlugin));

    assertConflict(conflict, "a-model 1.0.0", "b-model 1.0.0", "datasetProperties");
  }

  @Test
  public void testPluginRetiresANameCoreRetires() throws Exception, EntityRegistryException {
    plugin(
        "acme-model",
        "1.0.0",
        """
        entities: []
        retired:
          entities:
            - dataHubView
        """);

    RetiredNameConflictException conflict = assertRefusedAtStartup(core());

    assertConflict(conflict, "acme-model 1.0.0", "'dataHubView'", "core");
  }

  @Test
  public void testPluginAspectTombstoneOnAnEntityTypeCoreRetiresIsCoresToo()
      throws Exception, EntityRegistryException {
    plugin(
        "acme-model",
        "1.0.0",
        """
        entities: []
        retired:
          aspects:
            - entity: dataHubView
              name: acmeConstraintNotes
        """);

    RetiredNameConflictException conflict = assertRefusedAtStartup(core());

    assertConflict(conflict, "acme-model 1.0.0", "acmeConstraintNotes", "core");
  }

  @Test
  public void testPluginRetiresAnAspectOfARemovedPlugin()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry registry =
        core()
            .apply(
                builtPlugin(
                    "cleanup-model",
                    "1.0.0",
                    """
                    entities: []
                    retired:
                      aspects:
                        - entity: dataset
                          name: removedPluginAspect
                    """));

    assertTrue(registry.getRetiredNames().isRetired("dataset", "removedPluginAspect"));
  }

  @Test
  public void testConflictAddedWhileRunningIsRefusedAndCounted()
      throws Exception, EntityRegistryException {
    // Stands in for own-model 0.0.2 loaded at startup.
    MergedEntityRegistry registry =
        core().apply(builtPlugin("own-model", "0.0.2", ATTACHES_DATASET_PROPERTIES));
    List<String> refusals = new CopyOnWriteArrayList<>();
    PluginEntityRegistryLoader loader =
        startLoader(
            registry,
            1,
            (registryName, registryVersion, conflict) ->
                refusals.add(registryName + " " + registryVersion));

    // The plugin retires its own aspect, but the older version stays loaded while running.
    plugin("own-model", "0.0.3", RETIRES_DATASET_PROPERTIES);
    awaitTrue(() -> refusals.size() == 5);

    assertEquals(refusals.get(0), "own-model 0.0.3");
    EntityRegistryLoadResult refused = loadResult(loader, "own-model", "0.0.3");
    assertEquals(refused.getLoadResult(), LoadStatus.FAILURE);
    assertEquals(refused.getFailureCount(), 5);
    assertFalse(registry.getRetiredNames().isRetired("dataset", "datasetProperties"));
    assertTrue(registry.getEntitySpec("dataset").hasAspect("datasetProperties"));
    // After five failed loads the loader stops retrying the version.
    Thread.sleep(1500);
    assertEquals(refusals.size(), 5);
  }

  @Test
  public void testRefusedAtStartupNotifiesTheListener() throws Exception, EntityRegistryException {
    plugin("acme-model", "1.0.0", "entities: []\nretired:\n  entities:\n    - dataHubView\n");
    List<String> refusals = new CopyOnWriteArrayList<>();

    expectThrows(
        RuntimeException.class,
        () ->
            startLoader(
                core(),
                60,
                (registryName, registryVersion, conflict) ->
                    refusals.add(registryName + " " + registryVersion)));

    assertEquals(refusals, List.of("acme-model 1.0.0"));
  }

  @Test
  public void testFailingListenerDoesNotHideTheConflict()
      throws Exception, EntityRegistryException {
    plugin("acme-model", "1.0.0", "entities: []\nretired:\n  entities:\n    - dataHubView\n");
    IllegalStateException listenerFailure = new IllegalStateException("metrics unavailable");

    RuntimeException thrown =
        expectThrows(
            RuntimeException.class,
            () ->
                startLoader(
                    core(),
                    60,
                    (registryName, registryVersion, conflict) -> {
                      throw listenerFailure;
                    }));

    assertTrue(
        thrown.getCause() instanceof RetiredNameConflictException, "cause: " + thrown.getCause());
    assertEquals(List.of(thrown.getCause().getSuppressed()), List.of(listenerFailure));
  }

  @Test
  public void testFailedStartStopsRescanning() throws Exception, EntityRegistryException {
    plugin("acme-model", "1.0.0", "entities: []\nretired:\n  entities:\n    - dataHubView\n");
    List<String> refusals = new CopyOnWriteArrayList<>();

    expectThrows(
        RuntimeException.class,
        () ->
            startLoader(
                core(),
                1,
                (registryName, registryVersion, conflict) ->
                    refusals.add(registryName + " " + registryVersion)));
    // A scan thread still running would retry the refused version every second.
    Thread.sleep(1500);

    assertEquals(refusals, List.of("acme-model 1.0.0"));
  }

  @Test
  public void testCoreCannotRetireProtectedNames() {
    String retiresProtected =
        BASE_YAML
            + """
            retired:
              entities:
                - form
              aspects:
                - entity: glossaryTerm
                  name: status
            """;
    MergedEntityRegistry registry = new MergedEntityRegistry(config(BASE_YAML));

    RetiredNameConflictException conflict =
        expectThrows(
            RetiredNameConflictException.class, () -> registry.apply(config(retiresProtected)));

    assertConflict(conflict, "'form'", "protected");
    assertConflict(conflict, "'status'", "glossaryTerm", "protected");
    assertEquals(conflict.getConflicts().size(), 2);
  }

  @Test
  public void testKeyAspectCannotBeRetired() throws Exception, EntityRegistryException {
    plugin(
        "acme-model",
        "1.0.0",
        """
        entities: []
        retired:
          aspects:
            - entity: chart
              name: chartKey
        """);

    RetiredNameConflictException conflict = assertRefusedAtStartup(core());

    assertConflict(conflict, "chartKey", "key aspect");
  }

  @Test
  public void testRefusedApplyLeavesTheRegistryUnchanged()
      throws Exception, EntityRegistryException {
    MergedEntityRegistry registry = core();
    PatchEntityRegistry retiresDataset =
        builtPlugin("acme-model", "1.0.0", "entities: []\nretired:\n  entities:\n    - dataset\n");

    expectThrows(RetiredNameConflictException.class, () -> registry.apply(retiresDataset));

    assertFalse(registry.getRetiredNames().isRetired("dataset"));
    // The refused source isn't remembered: a later plugin that registers dataset still loads.
    registry.apply(builtPlugin("other-model", "1.0.0", ATTACHES_DATASET_PROPERTIES));
    assertTrue(registry.getEntitySpec("dataset").hasAspect("datasetProperties"));
  }

  /** Core as GMS builds it: the base registry, then core's file with its tombstones. */
  private static MergedEntityRegistry core() throws EntityRegistryException {
    return new MergedEntityRegistry(config(BASE_YAML)).apply(config(CORE_YAML));
  }

  private static ConfigEntityRegistry config(String yaml) {
    return new ConfigEntityRegistry(
        new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)));
  }

  /**
   * Writes a plugin version folder, then moves it into place, so a running loader's rescan never
   * sees the folder without its file.
   */
  private void plugin(String name, String version, String yaml) throws IOException {
    // Staged beside the plugin root, not in it: the loader would read anything two levels down.
    Path staged = Files.createTempDirectory(scratch, "staging");
    Files.writeString(staged.resolve("entity-registry.yaml"), "id: " + name + "\n" + yaml);
    Path folder = pluginRoot.resolve(name).resolve(version);
    Files.createDirectories(folder.getParent());
    Files.move(staged, folder, StandardCopyOption.ATOMIC_MOVE);
  }

  /**
   * A plugin version built on the shared schema factory, for a test to apply to the registry
   * itself. Its file sits outside the plugin root, so a running loader never sees it.
   */
  private PatchEntityRegistry builtPlugin(String name, String version, String yaml)
      throws Exception, EntityRegistryException {
    Path file = Files.createTempFile(scratch, name, ".yaml");
    Files.writeString(file, "id: " + name + "\n" + yaml);
    return new PatchEntityRegistry(
        DataSchemaFactory.getInstance(),
        List.of(),
        file,
        name,
        new ComparableVersion(version),
        null);
  }

  private PluginEntityRegistryLoader startLoader(
      MergedEntityRegistry registry, int loadDelaySeconds, RetiredNameConflictListener listener)
      throws InterruptedException {
    return new PluginEntityRegistryLoader(
            pluginRoot.toString(), loadDelaySeconds, true, null, listener)
        .withBaseRegistry(registry)
        .start(true);
  }

  private RetiredNameConflictException assertRefusedAtStartup(MergedEntityRegistry registry) {
    RuntimeException thrown =
        expectThrows(
            RuntimeException.class,
            () -> startLoader(registry, 60, RetiredNameConflictListener.NONE));
    assertTrue(
        thrown.getCause() instanceof RetiredNameConflictException, "cause: " + thrown.getCause());
    return (RetiredNameConflictException) thrown.getCause();
  }

  private static EntityRegistryLoadResult loadResult(
      PluginEntityRegistryLoader loader, String name, String version) {
    return loader.getPatchRegistries().get(name).get(new ComparableVersion(version)).getSecond();
  }

  /** One conflict names everything given: the source, the name and the other source. */
  private static void assertConflict(RetiredNameConflictException conflict, String... parts) {
    assertTrue(
        conflict.getConflicts().stream()
            .anyMatch(line -> Stream.of(parts).allMatch(line::contains)),
        "no conflict names " + List.of(parts) + " in " + conflict.getConflicts());
  }

  private static void awaitTrue(BooleanSupplier condition) throws InterruptedException {
    long deadline = System.currentTimeMillis() + 20_000;
    while (!condition.getAsBoolean()) {
      assertTrue(System.currentTimeMillis() < deadline, "timed out");
      Thread.sleep(100);
    }
  }
}
