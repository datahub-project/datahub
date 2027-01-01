package com.linkedin.metadata.models.registry.check;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.models.registry.check.RegistryRemovalCheck.Failure;
import com.linkedin.metadata.models.registry.check.RegistryRemovalCheck.SourceFile;
import java.io.IOException;
import java.util.List;
import org.testng.annotations.Test;

/**
 * One test per failing rule of the registry removal check, one where every removal passes, and two
 * for names that differ only in case.
 */
public class RegistryRemovalCheckTest {

  private static final String BASE =
      """
      entities:
        - name: dataset
          keyAspect: datasetKey
          aspects:
            - status
            - datasetProperties
            - sharedNotes
        - name: chart
          keyAspect: chartKey
          aspects:
            - status
            - chartInfo
            - sharedNotes
            - oldChartAspect
        - name: constraint
          keyAspect: constraintKey
          aspects:
            - constraintInfo
      retired:
        entities:
          - legacyThing
        aspects:
          - entity: dataset
            name: legacyAspect
      """;

  /**
   * Removes {@code constraint} and two aspects of {@code chart}, each with a tombstone, and keeps
   * the base's tombstones. {@code sharedNotes} stays on {@code dataset}.
   */
  private static final String RETIRES_WITH_TOMBSTONES =
      """
      entities:
        - name: dataset
          keyAspect: datasetKey
          aspects:
            - status
            - datasetProperties
            - sharedNotes
        - name: chart
          keyAspect: chartKey
          aspects:
            - status
            - chartInfo
      retired:
        entities:
          - legacyThing
          - {name: constraint, cascade: true}
        aspects:
          - entity: dataset
            name: legacyAspect
          - entity: chart
            name: oldChartAspect
            searchFields: [oldField]
          - entity: chart
            name: sharedNotes
      """;

  @Test
  public void removalsWithTombstonesPass() throws IOException {
    SourceFile template =
        new SourceFile(
            "bootstrap_mcps/ok.yaml",
            """
            - entityUrn: urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)
              entityType: dataset
              aspectName: sharedNotes
              changeType: UPSERT
              aspect:
                created: {{&auditStamp}}
            - entityUrn: "urn:li:{{retiredType}}:x"
              entityType: "{{retiredType}}"
              aspectName: oldChartAspect
            """);
    SourceFile graphql =
        new SourceFile(
            "schema.graphql",
            """
            type Chart {
              info: ChartInfo @aspectMapping(aspects: ["chartInfo", "sharedNotes"])
            }
            """);

    assertEquals(
        check(BASE, RETIRES_WITH_TOMBSTONES, List.of(template), List.of(graphql)), List.of());
  }

  @Test
  public void tombstoneAddedOnAReleaseBranchFails() throws IOException {
    // The base's tombstones are kept, so only the three new ones are reported.
    List<Failure> failures =
        RegistryRemovalCheck.check(
            RegistryFile.parse(BASE),
            RegistryFile.parse(RETIRES_WITH_TOMBSTONES),
            true,
            List.of(),
            List.of());

    assertEquals(
        kindsAndNames(failures),
        List.of(
            "TOMBSTONE_ADDED_ON_RELEASE_BRANCH constraint",
            "TOMBSTONE_ADDED_ON_RELEASE_BRANCH oldChartAspect",
            "TOMBSTONE_ADDED_ON_RELEASE_BRANCH sharedNotes"));
  }

  @Test
  public void keptTombstonesPassOnAReleaseBranch() throws IOException {
    assertEquals(
        RegistryRemovalCheck.check(
            RegistryFile.parse(RETIRES_WITH_TOMBSTONES),
            RegistryFile.parse(RETIRES_WITH_TOMBSTONES),
            true,
            List.of(),
            List.of()),
        List.of());
  }

  @Test
  public void entityTypeRemovedWithoutTombstoneFails() throws IOException {
    String pr = BASE.replace("  - name: constraint\n", "  - name: constraintGone\n");

    // Only the entity type is reported, not each of its aspects; the added type is fine.
    assertEquals(
        kindsAndNames(check(BASE, pr, List.of(), List.of())), List.of("ENTITY_REMOVED constraint"));
  }

  @Test
  public void aspectRemovedWithoutTombstoneFails() throws IOException {
    // A tombstone for the same aspect of another entity type doesn't cover chart's.
    String pr =
        BASE.replace("      - chartInfo\n", "")
            + """
                - entity: dataset
                  name: chartInfo
            """;

    List<Failure> failures = check(BASE, pr, List.of(), List.of());

    assertEquals(kindsAndNames(failures), List.of("ASPECT_REMOVED chartInfo"));
    // The fix names the task that prints the tombstone entry, ready to run.
    assertTrue(
        failures
            .get(0)
            .message()
            .contains(
                "./gradlew :entity-registry:retiredAspectTombstone -Pentity=chart"
                    + " -Paspect=chartInfo"));
  }

  @Test
  public void removedTombstoneFails() throws IOException {
    String pr = BASE.substring(0, BASE.indexOf("retired:"));

    assertEquals(
        kindsAndNames(check(BASE, pr, List.of(), List.of())),
        List.of("TOMBSTONE_REMOVED legacyThing", "TOMBSTONE_REMOVED legacyAspect"));
  }

  @Test
  public void protectedNameRetiredFails() throws IOException {
    String pr =
        """
        entities:
          - name: chart
            keyAspect: chartKey
            aspects:
              - chartInfo
              - sharedNotes
              - oldChartAspect
          - name: constraint
            keyAspect: constraintKey
            aspects:
              - constraintInfo
        retired:
          entities:
            - legacyThing
            - DataSet
          aspects:
            - entity: dataset
              name: legacyAspect
            - entity: chart
              name: status
            - entity: chart
              name: chartKey
        """;

    assertEquals(
        kindsAndNames(check(BASE, pr, List.of(), List.of())),
        List.of(
            "PROTECTED_NAME_RETIRED DataSet",
            "PROTECTED_NAME_RETIRED status",
            "PROTECTED_NAME_RETIRED chartKey"));
  }

  @Test
  public void bootstrapTemplateNamingRetiredNameFails() throws IOException {
    SourceFile mcps =
        new SourceFile(
            "a/src/main/resources/bootstrap_mcps/mcps.yaml",
            """
            # constraint is retired: both of these MCPs fail.
            - entityUrn: urn:li:constraint:c1
              entityType: constraint
              aspectName: constraintInfo
              changeType: UPSERT
              aspect:
                created: {{&auditStamp}}
            - entityUrn: urn:li:constraint:c2
              aspectName: constraintInfo
            # oldChartAspect is retired from chart, not from dataset.
            - entityUrn: urn:li:chart:c1
              entityType: chart
              aspectName: oldChartAspect
            - entityUrn: urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)
              entityType: dataset
              aspectName: oldChartAspect
            """);
    SourceFile agent =
        new SourceFile(
            "b/src/main/resources/bootstrap_mcps/agent.yaml",
            """
            name: default-agent
            mcps:
            - entityUrn: urn:li:searchTemplate:t
              entityType: searchTemplate
              aspectName: searchTemplateProperties
              aspect:
                boosts:
                  - entityType: constraint
                    weight: 2.0
            """);

    assertEquals(
        kindsAndNames(check(BASE, RETIRES_WITH_TOMBSTONES, List.of(mcps, agent), List.of())),
        List.of(
            "TEMPLATE_NAMES_RETIRED constraint",
            "TEMPLATE_NAMES_RETIRED constraint",
            "TEMPLATE_NAMES_RETIRED oldChartAspect",
            "TEMPLATE_NAMES_RETIRED constraint"));
  }

  @Test
  public void bootstrapTemplateSectionsAndCommentsAreRead() throws IOException {
    SourceFile sections =
        new SourceFile(
            "c/src/main/resources/bootstrap_mcps/sections.yaml",
            """
            {{#withConstraints}}
            - entityUrn: urn:li:constraint:c3
              aspectName: constraintInfo
            {{/withConstraints}}
            {{! c4 is written only
                when inlined is set }}
            {{#inlined}}- {entityUrn: "urn:li:constraint:c4", aspectName: constraintInfo}{{/inlined}}
            - entityUrn: urn:li:dataset:(urn:li:dataPlatform:hive,db.t,PROD)
              entityType: {{type}}{{^type}}dataset{{/type}}
              aspectName: datasetProperties
            """);

    // An MCP inside a section is checked whether the section's tags stand on their own lines or
    // not; the default after a value tag isn't a plain name, so it isn't read as one.
    List<Failure> failures = check(BASE, RETIRES_WITH_TOMBSTONES, List.of(sections), List.of());
    assertEquals(
        kindsAndNames(failures),
        List.of("TEMPLATE_NAMES_RETIRED constraint", "TEMPLATE_NAMES_RETIRED constraint"));
    assertTrue(failures.get(0).message().contains("urn:li:constraint:c3"));
    assertTrue(failures.get(1).message().contains("urn:li:constraint:c4"));
  }

  @Test
  public void unreadableTemplateFails() throws IOException {
    SourceFile broken = new SourceFile("bootstrap_mcps/broken.yaml", "- entityUrn: [x\n");

    assertEquals(
        kindsAndNames(check(BASE, BASE, List.of(broken), List.of())),
        List.of("UNREADABLE_FILE bootstrap_mcps/broken.yaml"));
  }

  @Test
  public void aspectMappingNamingRetiredAspectFails() throws IOException {
    SourceFile graphql =
        new SourceFile(
            "x/src/main/resources/entity.graphql",
            """
            directive @aspectMapping(aspects: [String!]!) on FIELD_DEFINITION

            type Chart {
              old: String @aspectMapping(aspects: ["oldChartAspect"])
              notes: String @aspectMapping(aspects: ["sharedNotes"])
            }

            type Constraint {
              info: String
                @aspectMapping(aspects: [
                  "constraintKey",
                  "constraintInfo"
                ])
            }

            # Not a directive: @aspectMapping(aspects: ["constraintInfo"])
            \"""
            Nor this, after an escaped \\\""": @aspectMapping(aspects: ["oldChartAspect"])
            \"""
            type Note {
              tag: String @deprecated(reason: "# not a comment") @aspectMapping(aspects: ["oldChartAspect"])
            }
            """);

    // oldChartAspect has an aspect tombstone and no entity type has it; constraint's aspects were
    // only on the retired constraint; sharedNotes is retired from chart but still on dataset.
    // A comment and a description quoting a directive aren't read.
    List<Failure> failures = check(BASE, RETIRES_WITH_TOMBSTONES, List.of(), List.of(graphql));
    assertEquals(
        kindsAndNames(failures),
        List.of(
            "ASPECT_MAPPING_NAMES_RETIRED oldChartAspect",
            "ASPECT_MAPPING_NAMES_RETIRED constraintKey",
            "ASPECT_MAPPING_NAMES_RETIRED constraintInfo",
            "ASPECT_MAPPING_NAMES_RETIRED oldChartAspect"));
    assertTrue(failures.get(0).message().startsWith("x/src/main/resources/entity.graphql:4:"));
    assertTrue(failures.get(3).message().startsWith("x/src/main/resources/entity.graphql:21:"));
  }

  @Test
  public void aspectNamesMatchInAnyCase() throws IOException {
    String pr =
        BASE.replace("      - oldChartAspect\n", "")
                .replace("name: legacyAspect", "name: LegacyAspect")
            + """
                - entity: chart
                  name: OldChartAspect
            """;
    SourceFile graphql =
        new SourceFile(
            "schema.graphql",
            """
            type Chart {
              old: String @aspectMapping(aspects: ["oldChartAspect"])
            }
            """);

    // As at runtime: the OldChartAspect tombstone covers oldChartAspect, so the removal passes and
    // the mapping names a retired aspect; the re-cased legacyAspect tombstone is the same one.
    assertEquals(
        kindsAndNames(check(BASE, pr, List.of(), List.of(graphql))),
        List.of("ASPECT_MAPPING_NAMES_RETIRED oldChartAspect"));
  }

  @Test
  public void reCasedAspectFailsEvenWithATombstone() throws IOException {
    // GMS refuses a chartInfo tombstone while ChartInfo is attached, so the tombstone is no fix.
    String pr =
        BASE.replace("      - chartInfo\n", "      - ChartInfo\n")
            + """
                - entity: chart
                  name: chartInfo
            """;

    List<Failure> failures = check(BASE, pr, List.of(), List.of());
    assertEquals(kindsAndNames(failures), List.of("ASPECT_REMOVED chartInfo"));
    assertTrue(failures.get(0).message().contains("'ChartInfo'"));
  }

  @Test
  public void reusingARetiredNameFails() throws IOException {
    // The change registers the retired legacyThing again and attaches the retired legacyAspect.
    String pr =
        BASE.replace(
                "      - sharedNotes\n  - name: chart",
                "      - sharedNotes\n      - legacyAspect\n  - name: chart")
            .replace(
                "retired:\n",
                "  - name: legacyThing\n    keyAspect: legacyThingKey\n    aspects: []\nretired:\n");

    assertEquals(
        kindsAndNames(check(BASE, pr, List.of(), List.of())),
        List.of("RETIRED_NAME_REUSED legacyAspect", "RETIRED_NAME_REUSED legacyThing"));
  }

  @Test
  public void escapedQuotesInAStringArentReadAsAspectNames() throws IOException {
    SourceFile graphql =
        new SourceFile(
            "x/src/main/resources/entity.graphql",
            """
            type Chart {
              old: String @deprecated(reason: "see @aspectMapping(aspects: [\\"oldChartAspect\\"])")
            }
            """);

    assertEquals(
        kindsAndNames(check(BASE, RETIRES_WITH_TOMBSTONES, List.of(), List.of(graphql))),
        List.of());
  }

  @Test
  public void entityTypeWithoutKeyAspectOrAspectsListIsUnreadable() {
    assertThrows(
        IOException.class,
        () -> RegistryFile.parse("entities:\n  - name: dataset\n    aspects: []\n"));
    assertThrows(
        IOException.class,
        () -> RegistryFile.parse("entities:\n  - name: dataset\n    keyAspect: datasetKey\n"));
  }

  private static List<Failure> check(
      String base, String pr, List<SourceFile> templates, List<SourceFile> graphqlFiles)
      throws IOException {
    return RegistryRemovalCheck.check(
        RegistryFile.parse(base), RegistryFile.parse(pr), false, templates, graphqlFiles);
  }

  private static List<String> kindsAndNames(List<Failure> failures) {
    return failures.stream().map(failure -> failure.kind() + " " + failure.name()).toList();
  }
}
