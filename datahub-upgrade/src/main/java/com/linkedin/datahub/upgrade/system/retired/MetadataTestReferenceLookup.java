package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.TEST_ENTITY_NAME;
import static com.linkedin.metadata.Constants.TEST_INFO_ASPECT_NAME;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.utils.retired.ReferenceFix;
import com.linkedin.test.TestDefinition;
import com.linkedin.test.TestInfo;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Finds the metadata tests whose definition names a retired entity type. The definition is JSON:
 * {@code on.types} lists the entity types the test runs on, and the predicates under {@code on} and
 * {@code rules} select and judge the assets.
 *
 * <p>It reads:
 *
 * <ul>
 *   <li>{@code on.types}: each entry that is the type's name or a urn of it;
 *   <li>each predicate under {@code on} and {@code rules}, under {@code not} too: on an entity-type
 *       property ({@code entityType}, {@code _entityType}), a value that is the type's name; on any
 *       property, a value that is a urn of the type;
 *   <li>any other value under {@code on} and {@code rules} that is a urn of the type.
 * </ul>
 *
 * <p>The actions a test runs aren't read: they don't decide which assets the test applies to. A
 * definition that isn't valid JSON counts as failed.
 */
public class MetadataTestReferenceLookup extends StoredFilterReferenceLookup<TestInfo>
    implements AdminDeletesInUi {

  static final String ID = "metadataTests";

  private static final String DEFINITION = TEST_INFO_ASPECT_NAME + ".definition";
  private static final String JSON = DEFINITION + ".json";
  private static final String ON = "on";
  private static final String TYPES = "types";
  private static final String RULES = "rules";
  private static final List<String> PROPERTY_FIELDS = List.of("property", "query");
  private static final List<String> OPERATOR_FIELDS = List.of("operator", "operation");
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  public MetadataTestReferenceLookup(@Nonnull final AspectDao aspectDao) {
    super(aspectDao, TEST_ENTITY_NAME, TEST_INFO_ASPECT_NAME, TestInfo.class);
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Nonnull
  @Override
  public String place() {
    return "metadata tests: target types, selection conditions and rules";
  }

  /** No: only the entity types and urns a definition names are looked for. */
  @Override
  public boolean looksUpAspects() {
    return false;
  }

  /**
   * @throws IllegalArgumentException if the definition isn't valid JSON
   */
  @Nonnull
  @Override
  List<String> placesNaming(
      @Nonnull final TestInfo aspect, @Nonnull final StoredFilterMatching.Target target) {
    final List<String> places = new ArrayList<>();
    final TestDefinition definition = aspect.getDefinition();
    if (!definition.hasJson()) {
      return places;
    }
    final JsonNode root;
    try {
      root = OBJECT_MAPPER.readTree(definition.getJson());
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("The test definition isn't valid JSON", e);
    }
    final JsonNode on = root.get(ON);
    if (on != null && on.isObject()) {
      final Iterator<Map.Entry<String, JsonNode>> fields = on.fields();
      while (fields.hasNext()) {
        final Map.Entry<String, JsonNode> field = fields.next();
        final String path = JSON + "." + ON + "." + field.getKey();
        if (TYPES.equals(field.getKey())) {
          StoredFilterMatching.addPlace(
              places, path, StoredFilterMatching.namesOf(textValues(field.getValue()), target));
        } else {
          addPredicatePlaces(places, path, field.getValue(), target);
        }
      }
    }
    final JsonNode rules = root.get(RULES);
    if (rules != null) {
      addPredicatePlaces(places, JSON + "." + RULES, rules, target);
    }
    return places;
  }

  /**
   * Walks a predicate tree ({@code and}, {@code or}, {@code not} and lists of predicates). A
   * predicate, an object with a {@code property}, is one place when any of its values names the
   * type; the walk doesn't go below it.
   */
  private static void addPredicatePlaces(
      @Nonnull final List<String> places,
      @Nonnull final String path,
      @Nonnull final JsonNode node,
      @Nonnull final StoredFilterMatching.Target target) {
    if (node.isObject()) {
      final String property = firstText(node, PROPERTY_FIELDS);
      if (property != null) {
        addPredicatePlace(places, path, node, property, target);
        return;
      }
      final Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
      while (fields.hasNext()) {
        final Map.Entry<String, JsonNode> field = fields.next();
        addPredicatePlaces(places, path + "." + field.getKey(), field.getValue(), target);
      }
    } else if (node.isArray()) {
      for (int i = 0; i < node.size(); i++) {
        addPredicatePlaces(places, path + "[" + i + "]", node.get(i), target);
      }
    } else if (node.isTextual() && target.isUrn(node.asText())) {
      places.add(path + ": " + node.asText());
    }
  }

  private static void addPredicatePlace(
      @Nonnull final List<String> places,
      @Nonnull final String path,
      @Nonnull final JsonNode predicate,
      @Nonnull final String property,
      @Nonnull final StoredFilterMatching.Target target) {
    final boolean typeProperty = StoredFilterMatching.isTypeField(property);
    final List<String> naming = new ArrayList<>();
    final Iterator<Map.Entry<String, JsonNode>> fields = predicate.fields();
    while (fields.hasNext()) {
      final Map.Entry<String, JsonNode> field = fields.next();
      if (PROPERTY_FIELDS.contains(field.getKey()) || OPERATOR_FIELDS.contains(field.getKey())) {
        continue;
      }
      for (String value : textValues(field.getValue())) {
        if ((typeProperty && target.isTypeName(value)) || target.isUrn(value)) {
          naming.add(value);
        }
      }
    }
    if (!naming.isEmpty()) {
      final String operator = firstText(predicate, OPERATOR_FIELDS);
      places.add(
          path
              + ": "
              + property
              + (operator != null ? " " + operator : "")
              + " "
              + String.join(",", naming));
    }
  }

  /** Every text value at or below {@code node}. */
  @Nonnull
  private static List<String> textValues(@Nonnull final JsonNode node) {
    final List<String> values = new ArrayList<>();
    addTextValues(values, node);
    return values;
  }

  private static void addTextValues(
      @Nonnull final List<String> values, @Nonnull final JsonNode node) {
    if (node.isTextual()) {
      values.add(node.asText());
    } else if (node.isContainerNode()) {
      node.forEach(child -> addTextValues(values, child));
    }
  }

  @Nullable
  private static String firstText(@Nonnull final JsonNode node, @Nonnull final List<String> names) {
    for (String name : names) {
      final JsonNode value = node.get(name);
      if (value != null && value.isTextual()) {
        return value.asText();
      }
    }
    return null;
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(CoveredField.field("testInfo", "/definition"));
  }

  @Override
  @Nonnull
  public ReferenceFix fix() {
    return ReferenceFix.TESTS;
  }
}
