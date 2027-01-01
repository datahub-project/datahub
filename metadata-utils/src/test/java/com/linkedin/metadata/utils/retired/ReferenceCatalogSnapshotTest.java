package com.linkedin.metadata.utils.retired;

import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Keeps the rules file in step with the schemas. A new field that can hold a reference fails the
 * build until someone writes its rule; a row for a field that no longer exists fails too. The
 * expected file, with existing rules kept and new fields marked UNCLASSIFIED, is written to {@code
 * build/reference-catalog.expected.tsv} for copying over the resource once every rule is set.
 */
public class ReferenceCatalogSnapshotTest {

  private static final Path EXPECTED = Path.of("build", "reference-catalog.expected.tsv");

  /**
   * Aspects the cleanup never edits: a reference there decides what a record grants, matches,
   * scopes or triggers, so removing it can widen the record.
   */
  private static final Set<String> NEVER_EDITED =
      Set.of(
          "dataHubPolicyInfo",
          "dataHubViewInfo",
          "formInfo",
          "dynamicFormAssignment",
          "testInfo",
          "searchTemplateProperties");

  private EntityRegistry entityRegistry;
  private List<ReferenceField> scanned;
  private List<ReferenceField> rows;

  @BeforeClass
  public void setUp() throws IOException {
    entityRegistry = TestOperationContexts.defaultEntityRegistry();
    scanned = ReferenceFieldScanner.scan(entityRegistry);
    rows = ReferenceCatalog.readRules();
    writeExpected();
  }

  @Test
  public void everyReferenceFieldHasARule() {
    final Map<String, ReferenceField> rowsByKey = byKey(rows);
    final List<String> missing = new ArrayList<>();
    final List<String> changed = new ArrayList<>();
    for (ReferenceField field : scanned) {
      final ReferenceField row = rowsByKey.get(key(field));
      if (row == null) {
        missing.add(ReferenceCatalog.format(field));
      } else if (!field.withRule(row.rule(), row.fix()).equals(row)) {
        changed.add(ReferenceCatalog.format(field.withRule(row.rule(), row.fix())));
      }
    }
    if (!missing.isEmpty() || !changed.isEmpty()) {
      fail(
          String.format(
              "%s is out of date. Set a rule for each new field and update each changed one,"
                  + " then copy %s over it.%nNew fields:%n%s%nChanged fields:%n%s",
              ReferenceCatalog.RULES_RESOURCE,
              EXPECTED.toAbsolutePath(),
              String.join("\n", missing),
              String.join("\n", changed)));
    }
  }

  @Test
  public void everyRowNamesAStringField() {
    final Map<String, ReferenceField> scannedByKey = byKey(scanned);
    final Map<String, AspectSpec> aspects = new HashMap<>();
    ReferenceFieldScanner.uniqueAspects(entityRegistry)
        .forEach(spec -> aspects.put(spec.getName(), spec));
    final List<String> stale = new ArrayList<>();
    for (ReferenceField row : rows) {
      if (scannedByKey.containsKey(key(row))) {
        continue;
      }
      final ReferenceField described = ReferenceCatalog.describe(entityRegistry, aspects, row);
      if (described == null || !described.equals(row)) {
        stale.add(ReferenceCatalog.format(row));
      }
    }
    assertTrue(
        stale.isEmpty(),
        "Rows for fields that don't exist, or whose shape or lookup changed:\n"
            + String.join("\n", stale));
  }

  @Test
  public void rowsAreSortedUniqueAndClassified() {
    final List<String> keys = rows.stream().map(ReferenceCatalogSnapshotTest::key).toList();
    assertTrue(
        keys.equals(keys.stream().sorted().distinct().toList()),
        "Rows must be sorted by aspect and path, with no duplicates");
    final List<String> unclassified =
        rows.stream()
            .filter(row -> row.rule() == ReferenceRule.UNCLASSIFIED)
            .map(ReferenceCatalog::format)
            .toList();
    assertTrue(unclassified.isEmpty(), "UNCLASSIFIED rows:\n" + String.join("\n", unclassified));
  }

  @Test
  public void rulesFollowTheReferenceLevels() {
    final Set<String> timeseries =
        ReferenceFieldScanner.uniqueAspects(entityRegistry).stream()
            .filter(AspectSpec::isTimeseries)
            .map(AspectSpec::getName)
            .collect(Collectors.toSet());
    final List<String> wrong = new ArrayList<>();
    for (ReferenceField row : rows) {
      final String problem = levelProblem(row, timeseries.contains(row.aspect()));
      if (problem != null) {
        wrong.add(problem + ": " + ReferenceCatalog.format(row));
      }
    }
    assertTrue(
        wrong.isEmpty(), "Rules that break the reference levels:\n" + String.join("\n", wrong));
  }

  private static String levelProblem(final ReferenceField row, final boolean timeseries) {
    final ReferenceRule rule = row.rule();
    if ((rule == ReferenceRule.STOP) != (row.fix() != null)) {
      return "a STOP row names the UI page that deletes the record, and no other row does";
    }
    if (timeseries) {
      // Timeseries rows are written once and removed by retention; they never block.
      return rule == ReferenceRule.EXPIRE || rule == ReferenceRule.NOT_A_REFERENCE
          ? null
          : "timeseries field must be EXPIRE";
    }
    if (rule == ReferenceRule.EXPIRE) {
      return "only timeseries fields expire";
    }
    if (NEVER_EDITED.contains(row.aspect())
        && (rule == ReferenceRule.STRIP || rule == ReferenceRule.CASCADE)) {
      return "the cleanup never edits this aspect";
    }
    final boolean whole = row.shape() == FieldShape.KEY || row.shape() == FieldShape.REQUIRED;
    if (rule == ReferenceRule.CASCADE && !whole) {
      return "only a required field or key cascades";
    }
    if ((rule == ReferenceRule.STRIP || rule == ReferenceRule.STRIP_IF_OTHERS_REMAIN) && whole) {
      return "a required field or key can't be stripped";
    }
    if (rule == ReferenceRule.STRIP_IF_OTHERS_REMAIN && row.shape() != FieldShape.LIST) {
      return "only a list entry can be stripped while others remain";
    }
    return null;
  }

  private void writeExpected() throws IOException {
    final Map<String, ReferenceField> expected = new LinkedHashMap<>();
    final Map<String, ReferenceField> rowsByKey = byKey(rows);
    for (ReferenceField field : scanned) {
      final ReferenceField row = rowsByKey.get(key(field));
      expected.put(
          key(field),
          row == null
              ? field.withRule(ReferenceRule.UNCLASSIFIED, null)
              : field.withRule(row.rule(), row.fix()));
    }
    final Map<String, AspectSpec> aspects = new HashMap<>();
    ReferenceFieldScanner.uniqueAspects(entityRegistry)
        .forEach(spec -> aspects.put(spec.getName(), spec));
    for (ReferenceField row : rows) {
      final ReferenceField described = ReferenceCatalog.describe(entityRegistry, aspects, row);
      expected.putIfAbsent(key(row), described == null ? row : described);
    }
    final List<String> lines = new ArrayList<>(header());
    expected.values().stream()
        .sorted((a, b) -> key(a).compareTo(key(b)))
        .map(ReferenceCatalog::format)
        .forEach(lines::add);
    Files.createDirectories(EXPECTED.getParent());
    Files.write(EXPECTED, lines, StandardCharsets.UTF_8);
  }

  private static List<String> header() throws IOException {
    try (var in = ReferenceCatalog.class.getResourceAsStream(ReferenceCatalog.RULES_RESOURCE)) {
      final String text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
      return text.lines().takeWhile(line -> line.startsWith("#")).toList();
    }
  }

  private static Map<String, ReferenceField> byKey(final List<ReferenceField> fields) {
    return fields.stream()
        .collect(
            Collectors.toMap(
                ReferenceCatalogSnapshotTest::key, f -> f, (a, b) -> a, LinkedHashMap::new));
  }

  private static String key(final ReferenceField field) {
    return field.aspect() + "\t" + field.path();
  }
}
