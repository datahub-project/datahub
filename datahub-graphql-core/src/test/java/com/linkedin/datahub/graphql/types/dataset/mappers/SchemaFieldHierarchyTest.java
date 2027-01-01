package com.linkedin.datahub.graphql.types.dataset.mappers;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

import com.linkedin.datahub.graphql.types.dataset.mappers.SchemaFieldHierarchy.Entry;
import com.linkedin.datahub.graphql.types.dataset.mappers.SchemaFieldHierarchy.Result;
import java.util.ArrayList;
import java.util.List;
import org.testng.annotations.Test;

/**
 * Cases mirror datahub-web-react/src/app/entityV2/dataset/profile/schema/utils/__tests__/
 * utils.test.ts (getParentPath, groupByFieldPath, countTopLevelFields) so the API and the UI agree.
 */
public class SchemaFieldHierarchyTest {

  private static final String V2 = "[version=2.0].[type=struct].";
  private static final String TOTALS = V2 + "[type=struct].totals";
  private static final String VISITS = TOTALS + ".[type=long].visits";

  @Test
  public void testParentOfNestedFieldIsItsStruct() {
    assertEquals(SchemaFieldHierarchy.getParentPath(VISITS), TOTALS);
  }

  @Test
  public void testTopLevelFieldHasNoParent() {
    assertNull(SchemaFieldHierarchy.getParentPath(TOTALS));
  }

  @Test
  public void testUnionParentDropsTheVariantLabel() {
    assertEquals(
        SchemaFieldHierarchy.getParentPath("payload.[type=union].VariantA.inner"),
        "payload.[type=union].inner");
    assertEquals(
        SchemaFieldHierarchy.getParentPath(
            "[version=2.0].[type=struct].payload.[type=union].VariantA.inner"),
        "[version=2.0].[type=struct].payload.[type=union].inner");
  }

  @Test
  public void testAttachedBracketSuffixStaysOnItsName() {
    assertEquals(SchemaFieldHierarchy.getParentPath("arr[0].item"), "arr[0]");
    assertEquals(SchemaFieldHierarchy.getParentPath("foo.arr[0].item"), "foo.arr[0]");
  }

  @Test
  public void testArrayAndMapChildren() {
    String hits = TOTALS + ".[type=array].[type=struct].hits";
    String page = hits + ".[type=struct].page";
    String cd = TOTALS + ".[type=map].[type=struct].cd";
    String idx = cd + ".[type=int].idx";
    Result result = SchemaFieldHierarchy.compute(List.of(TOTALS, hits, page, cd, idx));

    assertEquals(result.entries().get(page), new Entry(hits, 2, "page"));
    assertEquals(result.entries().get(idx), new Entry(cd, 2, "idx"));
    assertEquals(result.topLevelFieldCount(), 1);
  }

  @Test
  public void testChildrenAreListedInSchemaOrder() {
    String hits = TOTALS + ".[type=array].[type=struct].hits";
    String page = hits + ".[type=struct].page";
    String cd = TOTALS + ".[type=map].[type=struct].cd";
    Result result = SchemaFieldHierarchy.compute(List.of(TOTALS, hits, page, cd));

    assertEquals(result.childFieldPaths(TOTALS), List.of(hits, cd));
    assertEquals(result.childFieldPaths(hits), List.of(page));
    assertEquals(result.childFieldPaths(page), List.of());
  }

  @Test
  public void testCountsTopLevelColumnsLikeTheSchemaTable() {
    String hits = V2 + "[type=array].[type=struct].hits";
    String page = hits + ".[type=struct].page";
    Result result =
        SchemaFieldHierarchy.compute(
            List.of(
                V2 + "[type=long].visitid",
                TOTALS,
                VISITS,
                hits,
                page,
                page + ".[type=string].path"));

    assertEquals(result.topLevelFieldCount(), 3);
    assertEquals(result.entries().get(TOTALS), new Entry(null, 0, "totals"));
    assertEquals(result.entries().get(VISITS), new Entry(TOTALS, 1, "visits"));
  }

  @Test
  public void testTwentyFourLevelChain() {
    List<String> paths = new ArrayList<>();
    String path = V2 + "[type=struct].deep";
    paths.add(path);
    for (int level = 23; level >= 0; level--) {
      path = path + ".[type=struct].l" + level;
      paths.add(path);
    }
    Result result = SchemaFieldHierarchy.compute(paths);

    Entry deepest = result.entries().get(path);
    assertEquals(deepest.depth(), 24);
    assertEquals(deepest.name(), "l0");
    assertEquals(result.topLevelFieldCount(), 1);
  }

  @Test
  public void testFieldWhoseParentWasNotIngestedIsTopLevel() {
    String orphan = V2 + "[type=struct].a.[type=long].b";
    Result result = SchemaFieldHierarchy.compute(List.of(orphan));

    assertEquals(result.entries().get(orphan), new Entry(null, 0, "b"));
    assertEquals(result.topLevelFieldCount(), 1);
  }

  @Test
  public void testChildListedBeforeItsParentIsTopLevel() {
    Result result = SchemaFieldHierarchy.compute(List.of(VISITS, TOTALS));

    assertEquals(result.entries().get(VISITS), new Entry(null, 0, "visits"));
    assertEquals(result.topLevelFieldCount(), 2);
  }

  @Test
  public void testSimplePaths() {
    Result result = SchemaFieldHierarchy.compute(List.of("a", "a.b", "c"));

    assertEquals(result.entries().get("a.b"), new Entry("a", 1, "b"));
    assertEquals(result.topLevelFieldCount(), 2);
  }

  @Test
  public void testKeySchemaIsLeftOutOfTheCountWhenThereIsAValueSchema() {
    String keyId = "[version=2.0].[key=True].[type=struct].[type=string].id";
    Result result =
        SchemaFieldHierarchy.compute(
            List.of(keyId, V2 + "[type=string].id", V2 + "[type=long].ts"));

    assertEquals(result.topLevelFieldCount(), 2);
    assertEquals(result.entries().get(keyId), new Entry(null, 0, "id"));
  }

  @Test
  public void testKeySchemaIsCountedWhenThereIsNoValueSchema() {
    Result result =
        SchemaFieldHierarchy.compute(
            List.of("[version=2.0].[key=True].[type=struct].[type=string].id"));

    assertEquals(result.topLevelFieldCount(), 1);
  }

  @Test
  public void testLargeSchema() {
    List<String> paths = new ArrayList<>();
    for (int i = 0; i < 500; i++) {
      String parent = V2 + "[type=struct].s" + i;
      paths.add(parent);
      for (int j = 0; j < 19; j++) {
        paths.add(parent + ".[type=long].c" + j);
      }
      paths.add(V2 + "[type=long].flat" + i);
    }
    Result result = SchemaFieldHierarchy.compute(paths);

    assertEquals(result.topLevelFieldCount(), 1000);
    assertEquals(result.entries().get(V2 + "[type=struct].s499.[type=long].c18").depth(), 1);
  }

  @Test
  public void testDottedMemberNamesNestUnderTheirStruct() {
    // Member names can contain dots (Hive/Spark `a.b`); the naive parent `s.[type=int].a` is
    // absent.
    String s = V2 + "[type=struct].s";
    String ab = s + ".[type=int].a.b";
    String dotted = V2 + "[type=struct].dotted.struct";
    String hi = dotted + ".[type=string].h.i";
    Result result = SchemaFieldHierarchy.compute(List.of(s, ab, dotted, hi));

    assertEquals(result.entries().get(ab), new Entry(s, 1, "a.b"));
    assertEquals(result.entries().get(dotted), new Entry(null, 0, "dotted.struct"));
    assertEquals(result.entries().get(hi), new Entry(dotted, 1, "h.i"));
    assertEquals(result.topLevelFieldCount(), 2);
  }

  @Test
  public void testDottedMemberIsNotNestedUnderSiblingWithItsPrefix() {
    String s = V2 + "[type=struct].s";
    String a = s + ".[type=int].a";
    String ab = s + ".[type=int].a.b";
    Result result = SchemaFieldHierarchy.compute(List.of(s, a, ab));

    assertEquals(result.entries().get(ab), new Entry(s, 1, "a.b"));
  }
}
