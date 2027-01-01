package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.DATAHUB_PAGE_MODULE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DATAHUB_PAGE_MODULE_PROPERTIES_ASPECT_NAME;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.utils.retired.ReferenceFix;
import com.linkedin.module.DataHubPageModuleParams;
import com.linkedin.module.DataHubPageModuleProperties;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Finds the home page modules whose stored asset filter names a retired entity type, or a search
 * field of a retired aspect: an asset collection's {@code dynamicFilterJson} and a hierarchy view's
 * {@code relatedEntitiesFilterJson}. Each holds the logical predicate the UI builds, as JSON, and
 * the UI turns it into the search filter that picks the module's assets, so removing a value can
 * widen what the module shows.
 *
 * <p>Each property predicate ({@code {"type":"property","property":<field>,"operator":<op>,
 * "values":[...]}}), at any depth under {@code and}, {@code or} and {@code not}, is read as one
 * criterion on its property and matched as {@link StoredFilterMatching} matches a stored filter. A
 * filter that isn't valid JSON counts as failed.
 */
public class PageModuleFilterReferenceLookup
    extends StoredFilterReferenceLookup<DataHubPageModuleProperties> implements AdminDeletesInUi {

  static final String ID = "pageModuleFilters";

  static final String ASSET_COLLECTION_FILTER =
      DATAHUB_PAGE_MODULE_PROPERTIES_ASPECT_NAME
          + ".params.assetCollectionParams.dynamicFilterJson";
  static final String HIERARCHY_FILTER =
      DATAHUB_PAGE_MODULE_PROPERTIES_ASPECT_NAME
          + ".params.hierarchyViewParams.relatedEntitiesFilterJson";

  private static final String PROPERTY = "property";
  private static final String OPERATOR = "operator";
  private static final String OPERANDS = "operands";
  private static final String VALUES = "values";
  private static final String NOT = "not";
  private static final String NOT_EXISTS = "not_exists";
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  /**
   * The UI's predicate operators, normalized as it normalizes them (lower case, no {@code _} or
   * spaces), and the conditions it sends them as. Only the sample shows the condition.
   */
  private static final Map<String, Condition> CONDITIONS =
      Map.ofEntries(
          Map.entry("equals", Condition.EQUAL),
          Map.entry("equal", Condition.EQUAL),
          Map.entry("istrue", Condition.EQUAL),
          Map.entry("isfalse", Condition.EQUAL),
          Map.entry("startswith", Condition.START_WITH),
          Map.entry("contains", Condition.CONTAIN),
          Map.entry("containsstr", Condition.CONTAIN),
          Map.entry("regexmatch", Condition.CONTAIN),
          Map.entry("containsany", Condition.IN),
          Map.entry("in", Condition.IN),
          Map.entry("exists", Condition.EXISTS),
          Map.entry("greaterthan", Condition.GREATER_THAN),
          Map.entry("lessthan", Condition.LESS_THAN),
          Map.entry("greaterthanorequalto", Condition.GREATER_THAN_OR_EQUAL_TO),
          Map.entry("lessthanorequalto", Condition.LESS_THAN_OR_EQUAL_TO),
          Map.entry("within", Condition.DESCENDANTS_INCL),
          Map.entry("descendantsincl", Condition.DESCENDANTS_INCL));

  public PageModuleFilterReferenceLookup(@Nonnull final AspectDao aspectDao) {
    super(
        aspectDao,
        DATAHUB_PAGE_MODULE_ENTITY_NAME,
        DATAHUB_PAGE_MODULE_PROPERTIES_ASPECT_NAME,
        DataHubPageModuleProperties.class);
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Nonnull
  @Override
  public String place() {
    return "home page modules: asset collection and hierarchy view filters";
  }

  /** Yes: the filter is a search filter, so it can name a retired aspect's search field. */
  @Override
  public boolean looksUpAspects() {
    return true;
  }

  /**
   * @throws IllegalArgumentException if a filter isn't valid JSON
   */
  @Nonnull
  @Override
  List<String> placesNaming(
      @Nonnull final DataHubPageModuleProperties aspect,
      @Nonnull final StoredFilterMatching.Target target) {
    final List<String> places = new ArrayList<>();
    final DataHubPageModuleParams params = aspect.getParams();
    if (params.hasAssetCollectionParams()) {
      addPlaces(
          places,
          ASSET_COLLECTION_FILTER,
          params.getAssetCollectionParams().getDynamicFilterJson(),
          target);
    }
    if (params.hasHierarchyViewParams()) {
      addPlaces(
          places,
          HIERARCHY_FILTER,
          params.getHierarchyViewParams().getRelatedEntitiesFilterJson(),
          target);
    }
    return places;
  }

  private static void addPlaces(
      @Nonnull final List<String> places,
      @Nonnull final String path,
      @Nullable final String json,
      @Nonnull final StoredFilterMatching.Target target) {
    if (json == null || json.isBlank()) {
      return;
    }
    StoredFilterMatching.addFilterPlaces(places, path, filter(json), target);
  }

  /** One criterion per property predicate of {@code json}, in the order they appear. */
  @Nonnull
  static Filter filter(@Nonnull final String json) {
    final JsonNode root;
    try {
      root = OBJECT_MAPPER.readTree(json);
    } catch (JsonProcessingException e) {
      throw new IllegalArgumentException("The module's filter isn't valid JSON", e);
    }
    final CriterionArray criteria = new CriterionArray();
    addCriteria(criteria, root, false);
    return new Filter().setCriteria(criteria);
  }

  private static void addCriteria(
      @Nonnull final CriterionArray criteria, @Nonnull final JsonNode node, final boolean negated) {
    if (node.isArray()) {
      node.forEach(child -> addCriteria(criteria, child, negated));
      return;
    }
    if (!node.isObject()) {
      return;
    }
    final String operator = text(node.get(OPERATOR));
    final JsonNode property = node.get(PROPERTY);
    if (property != null) {
      if (property.isTextual() && !property.asText().isEmpty()) {
        criteria.add(criterion(property.asText(), operator, node.get(VALUES), negated));
      }
      return;
    }
    final JsonNode operands = node.get(OPERANDS);
    if (operands != null) {
      addCriteria(criteria, operands, negated != NOT.equalsIgnoreCase(operator));
    }
  }

  @Nonnull
  private static Criterion criterion(
      @Nonnull final String field,
      @Nullable final String operator,
      @Nullable final JsonNode values,
      final boolean negated) {
    final boolean absence = NOT_EXISTS.equals(operator);
    final StringArray strings = new StringArray();
    if (values != null && values.isArray()) {
      values.forEach(
          value -> {
            if (value.isTextual()) {
              strings.add(value.asText());
            }
          });
    }
    return new Criterion()
        .setField(field)
        .setValues(strings)
        .setCondition(absence ? Condition.EXISTS : condition(operator))
        .setNegated(negated != absence);
  }

  @Nonnull
  private static Condition condition(@Nullable final String operator) {
    if (operator == null) {
      return Condition.EQUAL;
    }
    return CONDITIONS.getOrDefault(
        operator.toLowerCase(Locale.ROOT).replaceAll("[_\\s]", ""), Condition.EQUAL);
  }

  @Nullable
  private static String text(@Nullable final JsonNode node) {
    return node != null && node.isTextual() ? node.asText() : null;
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    // Both filters are JSON strings, so the catalog has no row for them to hide.
    return List.of();
  }

  @Override
  @Nonnull
  public ReferenceFix fix() {
    return ReferenceFix.HOME_TEMPLATE;
  }
}
