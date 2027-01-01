package com.linkedin.metadata.utils.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.models.registry.EntityRegistry;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.io.StringReader;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

public class ReferenceCatalogTest {

  private EntityRegistry entityRegistry;
  private ReferenceCatalog catalog;
  private Map<String, ReferenceField> scanned;

  @BeforeClass
  public void setUp() {
    entityRegistry = TestOperationContexts.defaultEntityRegistry();
    catalog = ReferenceCatalog.load(entityRegistry);
    scanned =
        ReferenceFieldScanner.scan(entityRegistry).stream()
            .collect(Collectors.toMap(f -> f.aspect() + f.path(), Function.identity()));
  }

  @Test
  public void scanFindsEachShape() {
    assertField("datasetKey/platform", FieldShape.KEY);
    assertField("ownership/lastModified/actor", FieldShape.REQUIRED);
    assertField("deprecation/replacement", FieldShape.OPTIONAL);
    assertField("ownership/owners/*/owner", FieldShape.LIST);
    // An optional field inside a list element is removed on its own, not with the element.
    assertField("ownership/owners/*/typeUrn", FieldShape.OPTIONAL);
  }

  @Test
  public void scanTakesTypesOnlyFromTypedUrns() {
    final ReferenceField owner = scanned.get("ownership/owners/*/owner");
    assertEquals(owner.lookup(), ReferenceLookup.EDGE);
    // Its @Relationship names corpuser, corpGroup and aiAgent, but nothing enforces that.
    assertEquals(owner.holds(), Set.of(ReferenceField.ANY_TYPE));
    assertTrue(owner.canHold("dataset"));

    // GlossaryTermUrn holds only glossaryTerm, by the entity's own name, not the registry key.
    final ReferenceField term = scanned.get("glossaryTerms/terms/*/urn");
    assertEquals(term.holds(), Set.of("glossaryTerm"));
    assertFalse(term.canHold("dataset"));
    assertEquals(scanned.get("datasetKey/platform").lookup(), ReferenceLookup.SEARCH);
  }

  @Test
  public void scanFindsTypeNamesAndFilterCriteria() {
    final ReferenceField viewTypes = scanned.get("dataHubViewInfo/definition/entityTypes/*");
    assertEquals(viewTypes.kind(), ReferenceKind.TYPE_NAME);
    final ReferenceField criterion =
        scanned.get("dataHubPolicyInfo/resources/filter/criteria/*/values/*");
    assertNotNull(criterion);
    assertEquals(criterion.kind(), ReferenceKind.TYPE_NAME);
    assertEquals(criterion.shape(), FieldShape.LIST);
  }

  @Test
  public void scanFindsMapKeysAndTypeNamedStrings() {
    // ownership.ownerTypes is keyed by ownership type urns.
    final ReferenceField ownerTypeKeys =
        scanned.get("ownership/ownerTypes/" + ReferenceFieldScanner.MAP_KEY);
    assertNotNull(ownerTypeKeys);
    assertEquals(ownerTypeKeys.shape(), FieldShape.LIST);
    // Named like a type, not like a urn or entity type.
    assertEquals(scanned.get("dataHubPolicyInfo/resources/type").kind(), ReferenceKind.TYPE_NAME);
  }

  @Test
  public void catalogHasEveryRuleOfTheFile() {
    assertEquals(catalog.rule("deprecation", "/replacement"), ReferenceRule.STRIP);
    assertEquals(catalog.rule("incidentInfo", "/entities/*"), ReferenceRule.DELETE_RECORD);
    assertEquals(catalog.rule("dataJobKey", "/flow"), ReferenceRule.CASCADE);
    assertEquals(catalog.rule("dataHubPolicyInfo", "/actors/roles/*"), ReferenceRule.STOP);
    assertEquals(
        catalog.rule("propertyDefinition", "/allowedPlatforms/*"),
        ReferenceRule.STRIP_IF_OTHERS_REMAIN);
    assertEquals(catalog.rule("operation", "/actor"), ReferenceRule.EXPIRE);
    assertEquals(catalog.rule("ownership", "/owners/*/typeUrn"), ReferenceRule.SUPPORT);
    assertEquals(
        catalog.rule("datasetUsageStatistics", "/userCounts/*/user"), ReferenceRule.EXPIRE);
    assertEquals(catalog.rule("dataHubPolicyInfo", "/resources/type"), ReferenceRule.STOP);
    assertEquals(
        catalog.field("dataHubPolicyInfo", "/resources/type").orElseThrow().fix(),
        ReferenceFix.POLICIES);
    assertEquals(catalog.rule("dataHubAccessTokenInfo", "/actorUrn"), ReferenceRule.SUPPORT);
    // A hand-written row for a field the scan doesn't produce.
    assertEquals(catalog.rule("testInfo", "/definition/json"), ReferenceRule.STOP);
    assertEquals(catalog.rule("deprecation", "/noSuchField"), ReferenceRule.UNCLASSIFIED);
    assertEquals(
        catalog.rule("ownership", "/ownerTypes/" + ReferenceFieldScanner.MAP_KEY),
        ReferenceRule.STRIP);
    assertEquals(catalog.rule("entityTypeInfo", "/qualifiedName"), ReferenceRule.DELETE_RECORD);
    assertEquals(
        catalog.rule("schemaMetadata", "/fields/*/nativeDataType"), ReferenceRule.NOT_A_REFERENCE);
    // The retired type's own entityType record goes with it.
    assertEquals(catalog.rule("entityTypeKey", "/id"), ReferenceRule.DELETE_RECORD);
    assertTrue(
        catalog.fields().stream().noneMatch(f -> f.rule() == ReferenceRule.UNCLASSIFIED),
        "Every field has a rule");
  }

  @Test
  public void fieldsOfListsOneAspect() {
    final List<ReferenceField> ownership = catalog.fieldsOf("ownership");
    assertTrue(contains(ownership, "ownership", "/owners/*/owner"));
    assertTrue(ownership.stream().allMatch(f -> f.aspect().equals("ownership")));
    assertEquals(
        catalog.field("ownership", "/owners/*/owner").map(ReferenceField::rule),
        Optional.of(ReferenceRule.STRIP));
    assertTrue(catalog.fieldsOf("noSuchAspect").isEmpty());
  }

  @Test
  public void buildLeavesFieldsWithoutRowsUnclassifiedAndSkipsUnknownRows() {
    final ReferenceField unknown =
        new ReferenceField(
            "deprecation",
            "/noSuchField",
            ReferenceKind.URN,
            Set.of("*"),
            FieldShape.OPTIONAL,
            ReferenceLookup.SCAN,
            ReferenceRule.SUPPORT,
            null);
    final ReferenceField unknownAspect =
        new ReferenceField(
            "noSuchAspect",
            "/x",
            ReferenceKind.URN,
            Set.of("*"),
            FieldShape.OPTIONAL,
            ReferenceLookup.SCAN,
            ReferenceRule.SUPPORT,
            null);
    final ReferenceCatalog partial =
        ReferenceCatalog.build(entityRegistry, List.of(unknown, unknownAspect));
    assertEquals(partial.rule("deprecation", "/replacement"), ReferenceRule.UNCLASSIFIED);
    assertEquals(partial.rule("deprecation", "/noSuchField"), ReferenceRule.UNCLASSIFIED);
    assertEquals(partial.fields().size(), scanned.size());
  }

  @Test
  public void parseRoundTripsAndSkipsComments() throws IOException {
    final ReferenceField field =
        scanned.get("ownership/owners/*/owner").withRule(ReferenceRule.STRIP, null);
    final String text = "# comment\n\n" + ReferenceCatalog.format(field) + "\n";
    assertEquals(ReferenceCatalog.parse(new StringReader(text)), List.of(field));
  }

  @Test
  public void parseRejectsBadRows() {
    assertThrows(
        IllegalArgumentException.class,
        () -> ReferenceCatalog.parse(new StringReader("a\t/b\tURN\n")));
    assertThrows(
        IllegalArgumentException.class,
        () -> ReferenceCatalog.parse(new StringReader("a\t/b\tURN\t*\tLIST\tSCAN\tMAYBE\n")));
  }

  private void assertField(final String key, final FieldShape shape) {
    final ReferenceField field = scanned.get(key);
    assertNotNull(field, key);
    assertEquals(field.shape(), shape, key);
  }

  private static boolean contains(
      final List<ReferenceField> fields, final String aspect, final String path) {
    return fields.stream().anyMatch(f -> f.aspect().equals(aspect) && f.path().equals(path));
  }
}
