package com.linkedin.metadata.aspect.hooks.migrations;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;

import com.linkedin.metadata.aspect.hooks.AspectMigrationMutator;
import com.linkedin.metadata.models.AspectSpec;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.Collection;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.testng.annotations.Test;

/**
 * Every write stamps a row with the aspect's schema version, and a mutator only runs on rows at its
 * exact source version. A mutator added below a schema version that is already in use therefore
 * misses every row stored at it, without an error. This test fails when that could happen.
 */
public class MigrationMutatorVersionsTest {

  /**
   * Aspects whose schema version was raised without a mutator, because stored data needed no
   * conversion: aspect → "last mutator target / schema version".
   */
  private static final Map<String, String> RAISED_WITHOUT_MUTATOR =
      new TreeMap<>(
          Map.of(
              "dataHubViewInfo", "2 / 4",
              "dataProductProperties", "2 / 5",
              "searchTemplateProperties", "6 / 8"));

  @Test
  public void testLastMutatorTargetsTheSchemaVersion() {
    Map<String, AspectSpec> aspectSpecs =
        TestOperationContexts.constructNewEntityRegistry().getAspectSpecs();
    Map<String, Long> lastTargets =
        mutators().stream()
            .collect(
                Collectors.toMap(
                    AspectMigrationMutator::getAspectName,
                    AspectMigrationMutator::getTargetVersion,
                    Math::max));
    Map<String, String> gaps = new TreeMap<>();
    lastTargets.forEach(
        (aspect, target) -> {
          long schemaVersion = aspectSpecs.get(aspect).getSchemaVersion();
          if (target != schemaVersion) {
            gaps.put(aspect, target + " / " + schemaVersion);
          }
        });

    assertEquals(
        gaps,
        RAISED_WITHOUT_MUTATOR,
        "The last mutator's target and the schema version changed relation for an aspect."
            + " If you added a mutator: it must start at the schema version already in use and"
            + " raise schemaVersion in the PDL by one (8 in use: add 8 -> 9 and set schemaVersion"
            + " to 9), then remove the aspect from RAISED_WITHOUT_MUTATOR. A mutator that ends at"
            + " or below the version in use never runs on rows already stored at it."
            + " If you only raised schemaVersion and stored data needs no conversion: update"
            + " RAISED_WITHOUT_MUTATOR.");
  }

  @Test
  public void testEachMutatorMovesOneVersion() {
    // Rows between the source and the target of a longer jump would match no mutator.
    for (AspectMigrationMutator mutator : mutators()) {
      assertEquals(
          mutator.getTargetVersion(),
          mutator.getSourceVersion() + 1,
          mutator.getClass().getSimpleName());
    }
  }

  private static Collection<AspectMigrationMutator> mutators() {
    // The package GMS and system-update scan for mutators.
    try (AnnotationConfigApplicationContext context =
        new AnnotationConfigApplicationContext("com.linkedin.metadata.aspect.hooks.migrations")) {
      Collection<AspectMigrationMutator> mutators =
          context.getBeansOfType(AspectMigrationMutator.class).values();
      assertFalse(mutators.isEmpty());
      return mutators;
    }
  }
}
