package com.linkedin.metadata.models.registry;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;

import com.linkedin.metadata.models.registry.config.Retired;
import com.linkedin.metadata.models.registry.config.RetiredAspect;
import com.linkedin.metadata.models.registry.config.RetiredEntity;
import java.util.Collections;
import java.util.List;
import org.apache.maven.artifact.versioning.ComparableVersion;
import org.testng.annotations.Test;

public class RetiredNamesTest {

  private static final TombstoneOrigin PLUGIN_A =
      new TombstoneOrigin.Plugin("plugin-a", new ComparableVersion("0.0.1"));
  private static final TombstoneOrigin PLUGIN_B =
      new TombstoneOrigin.Plugin("plugin-b", new ComparableVersion("0.0.1"));

  private static final RetiredNames CORE =
      RetiredNames.of(
          new Retired(
              List.of(RetiredEntity.fromName("constraint")),
              List.of(new RetiredAspect("dataset", "oldAspect", null, null))),
          TombstoneOrigin.CORE);

  @Test
  public void testNamesMatchWithoutRegardToCase() {
    assertTrue(CORE.isRetired("Constraint"));
    assertTrue(CORE.isRetired("DataSet", "oldAspect"));
    assertTrue(CORE.isRetired("dataset", "oldaspect"));
  }

  @Test
  public void testAspectIsRetiredOnlyFromItsEntityType() {
    assertTrue(CORE.isRetired("dataset", "oldAspect"));
    assertFalse(CORE.isRetired("dataset"));
    assertFalse(CORE.isRetired("chart", "oldAspect"));
    assertFalse(CORE.isRetired("dataset", "status"));
  }

  @Test
  public void testEveryAspectOfARetiredEntityTypeIsRetired() {
    assertTrue(CORE.isRetired("constraint", "constraintInfo"));
  }

  @Test
  public void testEachTombstoneOfAFileHasTheFilesOrigin() {
    assertEquals(CORE.getEntityOrigins("Constraint"), List.of(TombstoneOrigin.CORE));
    assertEquals(CORE.getAspectOrigins("DataSet", "oldaspect"), List.of(TombstoneOrigin.CORE));
    assertEquals(CORE.getEntityOrigins("dataset"), List.of());
    // Retired with its entity type, not by a tombstone of its own.
    assertEquals(CORE.getAspectOrigins("constraint", "constraintInfo"), List.of());
  }

  @Test
  public void testRegistryWithoutAListRetiresNothing() {
    // A mocked registry returns null from getRetiredNames().
    EntityRegistry registry = mock(EntityRegistry.class);
    assertSame(RetiredNames.ofRegistry(registry), RetiredNames.EMPTY);

    when(registry.getRetiredNames()).thenReturn(CORE);
    assertSame(RetiredNames.ofRegistry(registry), CORE);
  }

  @Test
  public void testMergeIsTheUnionInMergeOrder() {
    RetiredNames plugin =
        RetiredNames.of(
            new Retired(
                List.of(RetiredEntity.fromName("pluginThing")),
                List.of(new RetiredAspect("chart", "oldAspect", null, null))),
            PLUGIN_A);

    RetiredNames merged = CORE.merge(plugin);

    assertTrue(merged.isRetired("constraint"));
    assertTrue(merged.isRetired("pluginThing"));
    assertTrue(merged.isRetired("dataset", "oldAspect"));
    assertTrue(merged.isRetired("chart", "oldAspect"));
    assertEquals(
        merged.getEntities(),
        List.of(RetiredEntity.fromName("constraint"), RetiredEntity.fromName("pluginThing")));
    assertEquals(merged.getEntityOrigins("constraint"), List.of(TombstoneOrigin.CORE));
    assertEquals(merged.getEntityOrigins("pluginThing"), List.of(PLUGIN_A));
    assertEquals(merged.getAspectOrigins("chart", "oldAspect"), List.of(PLUGIN_A));
    assertFalse(CORE.isRetired("pluginThing"));
  }

  @Test
  public void testSameNameFromTwoPluginsKeepsBothOriginsAndTheLaterEntry() {
    RetiredNames pluginA =
        RetiredNames.of(
            new Retired(
                List.of(RetiredEntity.fromName("sharedThing")),
                List.of(new RetiredAspect("chart", "sharedAspect", List.of("fieldA"), null))),
            PLUGIN_A);
    RetiredNames pluginB =
        RetiredNames.of(
            new Retired(
                List.of(new RetiredEntity("SharedThing", true)),
                List.of(new RetiredAspect("Chart", "SharedAspect", List.of("fieldB"), null))),
            PLUGIN_B);

    RetiredNames merged = pluginA.merge(pluginB);

    assertEquals(merged.getEntities(), List.of(new RetiredEntity("SharedThing", true)));
    assertEquals(merged.getEntityOrigins("sharedThing"), List.of(PLUGIN_A, PLUGIN_B));
    assertEquals(
        merged.getAspects(),
        List.of(new RetiredAspect("Chart", "SharedAspect", List.of("fieldB"), null)));
    assertEquals(merged.getAspectOrigins("chart", "sharedAspect"), List.of(PLUGIN_A, PLUGIN_B));
  }

  @Test
  public void testOriginsFollowMergeOrderEachOnce() {
    Retired shared = new Retired(List.of(RetiredEntity.fromName("sharedThing")), null);
    RetiredNames pluginA = RetiredNames.of(shared, PLUGIN_A);
    RetiredNames pluginB = RetiredNames.of(shared, PLUGIN_B);

    assertEquals(
        pluginB.merge(pluginA).getEntityOrigins("sharedThing"), List.of(PLUGIN_B, PLUGIN_A));
    assertEquals(
        pluginA.merge(pluginB).merge(pluginA).getEntityOrigins("sharedThing"),
        List.of(PLUGIN_A, PLUGIN_B));
    RetiredNames listedTwice =
        RetiredNames.of(
            new Retired(
                List.of(
                    RetiredEntity.fromName("sharedThing"), RetiredEntity.fromName("SharedThing")),
                null),
            PLUGIN_A);
    assertEquals(listedTwice.getEntityOrigins("sharedThing"), List.of(PLUGIN_A));
  }

  @Test
  public void testNoTombstonesIsEmpty() {
    assertTrue(RetiredNames.of(null, TombstoneOrigin.CORE).isEmpty());
    assertTrue(RetiredNames.of(new Retired(null, null), TombstoneOrigin.CORE).isEmpty());
    assertFalse(RetiredNames.EMPTY.isRetired("constraint"));
    assertFalse(RetiredNames.EMPTY.isRetired("dataset", "oldAspect"));
    assertEquals(CORE.merge(RetiredNames.EMPTY), CORE);
    assertEquals(RetiredNames.EMPTY.merge(CORE), CORE);
  }

  @Test
  public void testEmptyEntryIsRejected() {
    assertThrows(
        IllegalArgumentException.class, () -> new Retired(Collections.singletonList(null), null));
    assertThrows(
        IllegalArgumentException.class, () -> new Retired(null, Collections.singletonList(null)));
    assertThrows(
        IllegalArgumentException.class,
        () -> new RetiredAspect("dataset", "oldAspect", Collections.singletonList(null), null));
    assertThrows(
        IllegalArgumentException.class,
        () -> new RetiredAspect("dataset", "oldAspect", null, Collections.singletonList(null)));
  }

  @Test
  public void testBlankOrPaddedNameIsRejected() {
    assertThrows(
        IllegalArgumentException.class,
        () -> new RetiredAspect("dataset", "oldAspect", List.of(" "), null));
    assertThrows(
        IllegalArgumentException.class,
        () -> new RetiredAspect("dataset", "oldAspect", null, List.of("")));
    assertThrows(IllegalArgumentException.class, () -> new RetiredEntity(" oldType", false));
    assertThrows(
        IllegalArgumentException.class,
        () -> new RetiredAspect("dataset ", "oldAspect", null, null));
  }
}
