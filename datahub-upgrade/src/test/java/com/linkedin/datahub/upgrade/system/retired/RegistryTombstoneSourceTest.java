package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.models.registry.TombstoneOrigin;
import com.linkedin.metadata.models.registry.config.Retired;
import com.linkedin.metadata.models.registry.config.RetiredAspect;
import com.linkedin.metadata.models.registry.config.RetiredEntity;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import org.apache.maven.artifact.versioning.ComparableVersion;
import org.testng.annotations.Test;

public class RegistryTombstoneSourceTest {

  @Test
  public void testEntityTypesBySortedNameThenAspectsBySortedKey() {
    RetiredNames names =
        RetiredNames.of(
            new Retired(
                List.of(new RetiredEntity("zebra", true), RetiredEntity.fromName("apple")),
                List.of(
                    new RetiredAspect(
                        "dataset", "oldAspect", List.of("oldField"), List.of("OldRelationship")),
                    new RetiredAspect("chart", "zAspect", null, null),
                    new RetiredAspect("chart", "aAspect", List.of("aField"), null))),
            TombstoneOrigin.CORE);

    List<RetiredTombstone> tombstones = new RegistryTombstoneSource().tombstones(context(names));

    List<String> core = List.of("core");
    assertEquals(
        tombstones,
        List.of(
            RetiredTombstone.ofEntityType("apple", false).withOrigins(core),
            RetiredTombstone.ofEntityType("zebra", true).withOrigins(core),
            RetiredTombstone.ofAspect("chart", "aAspect", List.of("aField"), List.of())
                .withOrigins(core),
            RetiredTombstone.ofAspect("chart", "zAspect", List.of(), List.of()).withOrigins(core),
            RetiredTombstone.ofAspect(
                    "dataset", "oldAspect", List.of("oldField"), List.of("OldRelationship"))
                .withOrigins(core)));
  }

  @Test
  public void testListsEveryRegistryFileThatRetiresTheName() {
    TombstoneOrigin plugin = new TombstoneOrigin.Plugin("acme", new ComparableVersion("1.2.0"));
    Retired retired =
        new Retired(
            List.of(RetiredEntity.fromName("oldThing")),
            List.of(new RetiredAspect("dataset", "oldAspect", null, null)));
    RetiredNames names =
        RetiredNames.of(retired, TombstoneOrigin.CORE).merge(RetiredNames.of(retired, plugin));

    List<RetiredTombstone> tombstones = new RegistryTombstoneSource().tombstones(context(names));

    List<String> both = List.of("core", "plugin acme 1.2.0");
    assertEquals(
        tombstones,
        List.of(
            RetiredTombstone.ofEntityType("oldThing", false).withOrigins(both),
            RetiredTombstone.ofAspect("dataset", "oldAspect", List.of(), List.of())
                .withOrigins(both)));
  }

  @Test
  public void testLeavesOutAnAspectOfARetiredEntityType() {
    RetiredNames names =
        RetiredNames.of(
            new Retired(
                List.of(RetiredEntity.fromName("oldThing")),
                List.of(
                    new RetiredAspect("OldThing", "oldThingInfo", List.of("name"), null),
                    new RetiredAspect("dataset", "oldAspect", null, null))),
            TombstoneOrigin.CORE);
    RegistryTombstoneSource source = new RegistryTombstoneSource();

    List<RetiredTombstone> first = source.tombstones(context(names));
    List<RetiredTombstone> second = source.tombstones(context(names));

    List<RetiredTombstone> expected =
        List.of(
            RetiredTombstone.ofEntityType("oldThing", false).withOrigins(List.of("core")),
            RetiredTombstone.ofAspect("dataset", "oldAspect", List.of(), List.of())
                .withOrigins(List.of("core")));
    assertEquals(first, expected);
    assertEquals(second, expected);
  }

  @Test
  public void testNoTombstonesWhenTheRegistryRetiresNothing() {
    assertTrue(new RegistryTombstoneSource().tombstones(context(RetiredNames.EMPTY)).isEmpty());
  }

  private static OperationContext context(RetiredNames names) {
    EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.getRetiredNames()).thenReturn(names);
    OperationContext opContext = mock(OperationContext.class);
    when(opContext.getEntityRegistry()).thenReturn(registry);
    return opContext;
  }
}
