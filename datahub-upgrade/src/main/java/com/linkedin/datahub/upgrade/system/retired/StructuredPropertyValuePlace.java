package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_MAPPING_FIELD_PREFIX;
import static com.linkedin.metadata.search.utils.QueryUtils.newFilter;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;

import com.datahub.util.RecordUtils;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.EntityAspectIdentifier;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import com.linkedin.metadata.models.LogicalValueType;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.structured.StructuredPropertyDefinition;
import io.datahubproject.metadata.context.ReadPreference;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Removes the urns of a retired entity type from the values of urn-typed structured properties. The
 * value goes; an assignment left without values goes too, as removing a property's last value does.
 *
 * <p>Every property whose value type is urn counts, whatever its {@code allowedTypes} says: {@link
 * StructuredPropertyTypeListPlace} removes the type from {@code allowedTypes}, possibly in the same
 * run, and a value this place couldn't remove yet must still be found in the next run. A value of
 * any other property stays, such as a string that reads like a urn.
 *
 * <p>The candidates come from a search, for each urn-typed property, on its field in the search
 * documents of the entity types it applies to, read from the stored definitions. Each candidate's
 * stored {@code structuredProperties} then decides, with the stored definitions of its properties
 * whose values hold the type. A candidate with a value that nests a urn of the type, such as a
 * schema field of it, is left, with the reason. The search looks for the type's urns and for schema
 * field urns of it.
 */
@Slf4j
public class StructuredPropertyValuePlace extends StoredAspectPlace {

  static final String ID = "structuredPropertyValues";

  static final String PROPERTIES = "properties";
  static final String PROPERTY_URN = "propertyUrn";
  static final String VALUES = "values";
  static final String STRING_VALUE = "string";

  /** A referrer's fields are {@code structuredProperties.<property urn>}. */
  static final String FIELD_PREFIX = STRUCTURED_PROPERTIES_ASPECT_NAME + ".";

  static final String PATH = "/properties/*/values/*/string";

  private final SearchService searchService;

  public StructuredPropertyValuePlace(
      @Nonnull final SearchService searchService, @Nonnull final AspectDao aspectDao) {
    super(aspectDao, Map.of());
    this.searchService = Objects.requireNonNull(searchService, "searchService");
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  /**
   * @throws IllegalStateException if a stored definition can't be read: it may be one whose values
   *     hold the type
   */
  @Override
  public void forEachCandidatePage(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Consumer<List<AspectRef>> consumer) {
    final String entityType = run.getTombstone().entityType();
    final Set<String> withProperties =
        Set.copyOf(entityNamesWith(run, STRUCTURED_PROPERTIES_ASPECT_NAME));
    for (Map.Entry<Urn, StructuredPropertyDefinition> property : urnProperties(run).entrySet()) {
      run.renewLock();
      final Urn urn = property.getKey();
      final StructuredPropertyDefinition definition = property.getValue();
      final List<String> entityNames =
          definition.getEntityTypes().stream()
              .map(StructuredPropertyUtils::getEntityTypeId)
              .filter(withProperties::contains)
              .distinct()
              .sorted()
              .toList();
      if (entityNames.isEmpty()) {
        continue;
      }
      final String field;
      try {
        field =
            STRUCTURED_PROPERTY_MAPPING_FIELD_PREFIX
                + StructuredPropertyUtils.toElasticsearchFieldName(urn, definition);
      } catch (IllegalArgumentException e) {
        // Such a property's values can't be indexed either, so no search finds them.
        log.warn(
            "Skipping structured property {}, which has no search field: {}", urn, e.getMessage());
        continue;
      }
      RetiredRecordLookup.scroll(
          run,
          searchService,
          entityNames,
          newFilter(
              buildCriterion(
                  field,
                  Condition.START_WITH,
                  RetiredRecordLookup.urnPrefix(entityType),
                  RetiredRecordLookup.schemaFieldUrnPrefix(entityType))),
          urns -> consumer.accept(candidates(urns, STRUCTURED_PROPERTIES_ASPECT_NAME)));
    }
  }

  @Nonnull
  @Override
  List<Referrer> decide(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final Map<AspectRef, RecordTemplate> stored) {
    final String entityType = run.getTombstone().entityType();
    final EntityRegistry registry = run.getOpContext().getEntityRegistry();
    final Map<AspectRef, Set<String>> holding = new LinkedHashMap<>();
    final Map<AspectRef, Set<String>> nesting = new LinkedHashMap<>();
    stored.forEach(
        (candidate, aspect) -> {
          final Set<String> properties =
              propertiesHolding(aspect, value -> isUrnOfType(value, entityType));
          final Set<String> nestingProperties =
              propertiesHolding(aspect, value -> nestsUrnOf(registry, value, entityType));
          if (!properties.isEmpty() || !nestingProperties.isEmpty()) {
            holding.put(candidate, properties);
            nesting.put(candidate, nestingProperties);
          }
        });
    if (holding.isEmpty()) {
      return List.of();
    }
    final Map<String, Definition> definitions =
        definitions(
            run,
            Stream.concat(
                    holding.values().stream().flatMap(Set::stream),
                    nesting.values().stream().flatMap(Set::stream))
                .collect(Collectors.toCollection(LinkedHashSet::new)));
    final List<Referrer> referrers = new ArrayList<>();
    holding.forEach(
        (candidate, properties) -> {
          final List<String> removed = new ArrayList<>();
          final List<String> nested = new ArrayList<>();
          final Set<String> all = new LinkedHashSet<>(properties);
          all.addAll(nesting.get(candidate));
          for (String property : all) {
            final Definition definition = definitions.get(property);
            if (definition == null) {
              continue;
            }
            if (definition.unreadable() != null) {
              referrers.add(
                  Referrer.unreadable(
                      candidate, "the definition of " + property, definition.unreadable()));
              return;
            }
            if (!isUrnTyped(definition.definition())) {
              continue;
            }
            if (nesting.get(candidate).contains(property)) {
              nested.add(FIELD_PREFIX + property);
            }
            if (properties.contains(property)) {
              removed.add(FIELD_PREFIX + property);
            }
          }
          if (!nested.isEmpty()) {
            referrers.add(
                new Referrer(
                    candidate,
                    nested,
                    List.of(PATH),
                    Removal.LEAVE,
                    RetiredUrnStrip.NESTED_REASON,
                    null));
          } else if (!removed.isEmpty()) {
            referrers.add(
                new Referrer(candidate, removed, List.of(PATH), Removal.EDIT, null, null));
          }
        });
    return referrers;
  }

  /**
   * Removes the urns of the type from the values of the referrer's properties, and each assignment
   * it leaves without values.
   */
  @Nonnull
  @Override
  public RetiredReferenceRemover.Edit edit(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Referrer referrer) {
    final String entityType = run.getTombstone().entityType();
    final Set<String> properties =
        referrer.fields().stream()
            .filter(field -> field.startsWith(FIELD_PREFIX))
            .map(field -> field.substring(FIELD_PREFIX.length()))
            .collect(Collectors.toSet());
    return stored -> {
      if (!(stored.data().get(PROPERTIES) instanceof DataList assignments)) {
        return false;
      }
      boolean changed = false;
      for (int i = assignments.size() - 1; i >= 0; i--) {
        if (!(assignments.get(i) instanceof DataMap assignment)
            || !properties.contains(assignment.get(PROPERTY_URN))
            || !(assignment.get(VALUES) instanceof DataList values)) {
          continue;
        }
        final boolean removed = values.removeIf(value -> isUrnOfType(value, entityType));
        if (removed && values.isEmpty()) {
          assignments.remove(i);
        }
        changed |= removed;
      }
      return changed;
    };
  }

  /**
   * The stored definitions of urn-typed properties, whose values the cleanup removes, by property
   * urn, soft-deleted ones included.
   *
   * @throws IllegalStateException if a definition can't be read
   */
  @Nonnull
  Map<Urn, StructuredPropertyDefinition> urnProperties(@Nonnull final RetiredTombstoneRun run) {
    final Map<Urn, StructuredPropertyDefinition> properties = new LinkedHashMap<>();
    StoredAspectScan.forEachRow(
        run,
        aspectDao,
        STRUCTURED_PROPERTY_ENTITY_NAME,
        STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
        row -> {
          final StructuredPropertyDefinition definition;
          final Urn urn;
          try {
            urn = Urn.createFromString(row.getUrn());
            definition =
                RecordUtils.toRecordTemplate(StructuredPropertyDefinition.class, row.getMetadata());
          } catch (URISyntaxException | RuntimeException e) {
            throw new IllegalStateException(
                "Couldn't read the definition of structured property " + row.getUrn(), e);
          }
          if (isUrnTyped(definition)) {
            properties.put(urn, definition);
          }
        });
    return properties;
  }

  /**
   * Whether a value of a property so defined is a urn, which may be of a retired type: its value
   * type is urn. Its {@code allowedTypes} doesn't count, since the cleanup may have removed the
   * type from it before every value of the type was removed.
   */
  private static boolean isUrnTyped(@Nonnull final StructuredPropertyDefinition definition) {
    return StructuredPropertyUtils.getLogicalValueType(definition) == LogicalValueType.URN;
  }

  /** The properties of {@code aspect} with a value that {@code matches}. */
  @Nonnull
  private static Set<String> propertiesHolding(
      @Nonnull final RecordTemplate aspect, @Nonnull final Predicate<Object> matches) {
    final Set<String> properties = new LinkedHashSet<>();
    if (aspect.data().get(PROPERTIES) instanceof DataList assignments) {
      for (Object element : assignments) {
        if (element instanceof DataMap assignment
            && assignment.get(PROPERTY_URN) instanceof String property
            && assignment.get(VALUES) instanceof DataList values
            && values.stream().anyMatch(matches)) {
          properties.add(property);
        }
      }
    }
    return properties;
  }

  /** The stored definitions of {@code properties}, by urn; a property with none is left out. */
  @Nonnull
  private Map<String, Definition> definitions(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Set<String> properties) {
    final Map<String, EntityAspectIdentifier> keys = new LinkedHashMap<>();
    properties.forEach(
        property ->
            keys.put(
                property,
                new EntityAspectIdentifier(
                    property, STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME, 0)));
    final Map<EntityAspectIdentifier, EntityAspect> rows =
        aspectDao.batchGet(
            run.getOpContext().withReadPreference(ReadPreference.PRIMARY),
            Set.copyOf(keys.values()),
            false);
    final Map<String, Definition> definitions = new LinkedHashMap<>();
    keys.forEach(
        (property, key) -> {
          final EntityAspect row = rows.get(key);
          if (row == null || row.getMetadata() == null) {
            return;
          }
          try {
            definitions.put(
                property,
                new Definition(
                    RecordUtils.toRecordTemplate(
                        StructuredPropertyDefinition.class, row.getMetadata()),
                    null));
          } catch (RuntimeException e) {
            definitions.put(property, new Definition(null, e));
          }
        });
    return definitions;
  }

  /** Whether {@code value}, a {@code PrimitivePropertyValue}, is a urn of {@code entityType}. */
  private static boolean isUrnOfType(
      @Nullable final Object value, @Nonnull final String entityType) {
    return value instanceof DataMap union
        && union.get(STRING_VALUE) instanceof String string
        && RetiredUrnStrip.isOfType(string, entityType);
  }

  /**
   * Whether {@code value}, a {@code PrimitivePropertyValue}, is a urn that nests one of {@code
   * entityType}.
   */
  private static boolean nestsUrnOf(
      @Nonnull final EntityRegistry registry,
      @Nullable final Object value,
      @Nonnull final String entityType) {
    return value instanceof DataMap union
        && union.get(STRING_VALUE) instanceof String string
        && RetiredUrnStrip.nestsUrnOf(registry, string, entityType);
  }

  /** A stored definition, or why it can't be read. */
  private record Definition(
      @Nullable StructuredPropertyDefinition definition, @Nullable RuntimeException unreadable) {}

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(CoveredField.field("structuredProperties", "/properties/*/values"));
  }
}
