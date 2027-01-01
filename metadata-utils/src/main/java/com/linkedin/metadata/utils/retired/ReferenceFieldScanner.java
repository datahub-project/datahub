package com.linkedin.metadata.utils.retired;

import com.linkedin.data.schema.ArrayDataSchema;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.schema.MapDataSchema;
import com.linkedin.data.schema.RecordDataSchema;
import com.linkedin.data.schema.StringDataSchema;
import com.linkedin.data.schema.TyperefDataSchema;
import com.linkedin.data.schema.UnionDataSchema;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.RelationshipFieldSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.UnknownEntityUrnStripper;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Finds every aspect field that can hold a reference to an entity type: each urn field, each plain
 * string field whose name says it holds a urn or entity types, each map's keys, and the values of
 * every search and policy filter criterion. Rules are not decided here: every field it returns has
 * {@link ReferenceRule#UNCLASSIFIED}.
 */
public final class ReferenceFieldScanner {

  /**
   * Plain string fields named like this may hold a urn or a type name without saying so: a urn, an
   * entity type, or any type or list of types ({@code type}, {@code resourceType}, {@code
   * allowedTypes}).
   */
  static final Pattern REFERENCE_NAME = Pattern.compile("(?i).*(urn|entitytype).*|.*types?");

  /**
   * The path component for a map's keys. Keys are plain strings that can hold urns ({@code
   * ownership.ownerTypes} is keyed by ownership type urns), so every map's keys get a row.
   */
  public static final String MAP_KEY = "$key";

  /**
   * The last path component of a row that stands for every depth of a record that contains itself:
   * {@code /a/b/**} covers {@code /a/b/x}, {@code /a/b/b/x} and so on.
   */
  public static final String RECURSION = "**";

  private static final String URN_TYPEREF_SUFFIX = "Urn";

  /**
   * Search and policy filters store entity type names and urns as plain strings in a criterion's
   * values, so every criterion, wherever an aspect keeps one, is a reference field.
   */
  private static final Set<String> CRITERION_SCHEMAS =
      Set.of(
          "com.linkedin.metadata.query.filter.Criterion",
          "com.linkedin.policy.PolicyMatchCriterion");

  private static final String CRITERION_VALUES = "values";

  private ReferenceFieldScanner() {}

  /** Every reference field of every aspect in the registry, sorted by aspect and path. */
  @Nonnull
  public static List<ReferenceField> scan(@Nonnull final EntityRegistry entityRegistry) {
    final Set<String> keyAspects = keyAspects(entityRegistry);
    final List<ReferenceField> fields = new ArrayList<>();
    for (AspectSpec aspectSpec : uniqueAspects(entityRegistry)) {
      fields.addAll(
          leaves(entityRegistry, aspectSpec, keyAspects.contains(aspectSpec.getName())).values());
    }
    fields.sort(Comparator.comparing(ReferenceField::aspect).thenComparing(ReferenceField::path));
    return fields;
  }

  /**
   * Every string field of one aspect by path, reference or not. Used to place hand-written rows for
   * type-name fields the name pattern misses; only the shape and lookup of what it returns count.
   */
  @Nonnull
  static Map<String, ReferenceField> stringFields(
      @Nonnull final EntityRegistry entityRegistry, @Nonnull final AspectSpec aspectSpec) {
    final boolean isKey = keyAspects(entityRegistry).contains(aspectSpec.getName());
    final Walk walk = new Walk(entityRegistry, aspectSpec, isKey, true);
    walk.record(aspectSpec.getPegasusSchema(), isKey ? FieldShape.KEY : FieldShape.REQUIRED);
    return walk.found;
  }

  @Nonnull
  private static Map<String, ReferenceField> leaves(
      @Nonnull final EntityRegistry entityRegistry,
      @Nonnull final AspectSpec aspectSpec,
      final boolean isKey) {
    final Walk walk = new Walk(entityRegistry, aspectSpec, isKey, false);
    walk.record(aspectSpec.getPegasusSchema(), isKey ? FieldShape.KEY : FieldShape.REQUIRED);
    return walk.found;
  }

  @Nonnull
  static List<AspectSpec> uniqueAspects(@Nonnull final EntityRegistry entityRegistry) {
    final Map<String, AspectSpec> byName = new LinkedHashMap<>();
    entityRegistry.getAspectSpecs().forEach(byName::putIfAbsent);
    for (EntitySpec entitySpec : entityRegistry.getEntitySpecs().values()) {
      for (AspectSpec aspectSpec : entitySpec.getAspectSpecs()) {
        byName.putIfAbsent(aspectSpec.getName(), aspectSpec);
      }
    }
    return List.copyOf(byName.values());
  }

  @Nonnull
  private static Set<String> keyAspects(@Nonnull final EntityRegistry entityRegistry) {
    return entityRegistry.getEntitySpecs().values().stream()
        .map(EntitySpec::getKeyAspectName)
        .collect(Collectors.toSet());
  }

  private static final class Walk {
    private final EntityRegistry entityRegistry;
    private final AspectSpec aspectSpec;
    private final boolean isKey;
    private final boolean allStrings;
    private final List<String> path = new ArrayList<>();
    private final Set<RecordDataSchema> onPath = Collections.newSetFromMap(new IdentityHashMap<>());
    private final Map<String, ReferenceField> found = new LinkedHashMap<>();

    /** Set on the walk {@link #recursionKind} runs, which only reads the kinds below a cut. */
    private boolean belowCut;

    private Walk(
        @Nonnull final EntityRegistry entityRegistry,
        @Nonnull final AspectSpec aspectSpec,
        final boolean isKey,
        final boolean allStrings) {
      this.entityRegistry = entityRegistry;
      this.aspectSpec = aspectSpec;
      this.isKey = isKey;
      this.allStrings = allStrings;
    }

    private void record(@Nonnull final RecordDataSchema record, @Nonnull final FieldShape shape) {
      // A record that contains itself repeats the same fields at every depth. The walk stops at the
      // second level and leaves one row there, so the depths below are covered by its rule rather
      // than left out.
      if (!onPath.add(record)) {
        path.add(RECURSION);
        add(recursionKind(record), Set.of(ReferenceField.ANY_TYPE), shape);
        path.remove(path.size() - 1);
        return;
      }
      final boolean criterion = CRITERION_SCHEMAS.contains(record.getFullName());
      for (RecordDataSchema.Field field : record.getFields()) {
        if (criterion && CRITERION_VALUES.equals(field.getName())) {
          path.add(field.getName());
          path.add("*");
          add(
              ReferenceKind.TYPE_NAME,
              Set.of(ReferenceField.ANY_TYPE),
              isKey ? FieldShape.KEY : FieldShape.LIST);
          path.subList(path.size() - 2, path.size()).clear();
          continue;
        }
        path.add(field.getName());
        final FieldShape fieldShape = !isKey && field.getOptional() ? FieldShape.OPTIONAL : shape;
        value(field.getType(), fieldShape, field.getName());
        path.remove(path.size() - 1);
      }
      onPath.remove(record);
    }

    /**
     * The kind of the row left where the walk stops at a record that contains itself. It is {@link
     * ReferenceKind#TYPE_NAME} when a field of that record holds type names, so a bare type name at
     * any depth below the cut is still read as a type, and {@link ReferenceKind#URN} otherwise.
     * Urns are matched by their prefix whatever the kind, so either keeps them.
     */
    @Nonnull
    private ReferenceKind recursionKind(@Nonnull final RecordDataSchema record) {
      if (belowCut) {
        return ReferenceKind.URN;
      }
      final Walk fields = new Walk(entityRegistry, aspectSpec, isKey, allStrings);
      fields.belowCut = true;
      fields.record(record, FieldShape.OPTIONAL);
      return fields.found.values().stream()
              .anyMatch(field -> field.kind() == ReferenceKind.TYPE_NAME)
          ? ReferenceKind.TYPE_NAME
          : ReferenceKind.URN;
    }

    private void value(
        @Nonnull final DataSchema schema,
        @Nonnull final FieldShape shape,
        @Nonnull final String fieldName) {
      if (schema instanceof TyperefDataSchema typeref) {
        if (UnknownEntityUrnStripper.isUrnTyperef(typeref)) {
          add(ReferenceKind.URN, urnTypes(typeref), shape);
        } else {
          value(typeref.getRef(), shape, fieldName);
        }
      } else if (schema instanceof StringDataSchema) {
        if (allStrings) {
          add(ReferenceKind.URN, Set.of(ReferenceField.ANY_TYPE), shape);
        } else if (REFERENCE_NAME.matcher(fieldName).matches()) {
          final ReferenceKind kind =
              fieldName.toLowerCase(Locale.ROOT).contains("urn")
                  ? ReferenceKind.URN
                  : ReferenceKind.TYPE_NAME;
          add(kind, Set.of(ReferenceField.ANY_TYPE), shape);
        }
      } else if (schema instanceof RecordDataSchema nested) {
        record(nested, shape);
      } else if (schema instanceof ArrayDataSchema array) {
        element(array.getItems(), fieldName);
      } else if (schema instanceof MapDataSchema map) {
        path.add(MAP_KEY);
        add(
            ReferenceKind.URN,
            Set.of(ReferenceField.ANY_TYPE),
            isKey ? FieldShape.KEY : FieldShape.LIST);
        path.remove(path.size() - 1);
        element(map.getValues(), fieldName);
      } else if (schema instanceof UnionDataSchema union) {
        for (UnionDataSchema.Member member : union.getMembers()) {
          path.add(member.getUnionMemberKey());
          value(member.getType(), shape, fieldName);
          path.remove(path.size() - 1);
        }
      }
    }

    private void element(@Nonnull final DataSchema items, @Nonnull final String fieldName) {
      path.add("*");
      value(items, isKey ? FieldShape.KEY : FieldShape.LIST, fieldName);
      path.remove(path.size() - 1);
    }

    private void add(
        @Nonnull final ReferenceKind kind,
        @Nonnull final Set<String> typedHolds,
        @Nonnull final FieldShape shape) {
      final String pathString = "/" + String.join("/", path);
      final RelationshipFieldSpec relationship =
          aspectSpec.getRelationshipFieldSpecMap().get(pathString);
      // A @Relationship's destination types aren't enforced on write, so they don't narrow what
      // the field can hold; only a typed urn does.
      found.putIfAbsent(
          pathString,
          new ReferenceField(
              aspectSpec.getName(),
              pathString,
              kind,
              typedHolds,
              shape,
              lookup(pathString, relationship),
              ReferenceRule.UNCLASSIFIED,
              null));
    }

    @Nonnull
    private ReferenceLookup lookup(
        @Nonnull final String pathString, @Nullable final RelationshipFieldSpec relationship) {
      if (relationship != null) {
        return ReferenceLookup.EDGE;
      }
      return aspectSpec.getSearchableFieldSpecMap().containsKey(pathString)
          ? ReferenceLookup.SEARCH
          : ReferenceLookup.SCAN;
    }

    /** A typed urn ({@code DatasetUrn}) holds only its own entity type. */
    @Nonnull
    private Set<String> urnTypes(@Nonnull final TyperefDataSchema typeref) {
      final String name = typeref.getName();
      final String prefix = name.substring(0, name.length() - URN_TYPEREF_SUFFIX.length());
      if (prefix.isEmpty()) {
        return Set.of(ReferenceField.ANY_TYPE);
      }
      final String entityType = Character.toLowerCase(prefix.charAt(0)) + prefix.substring(1);
      // The registry's map keys are lower-cased; the spec's name is the entity type urns carry.
      return entityRegistry.getEntitySpecs().values().stream()
          .map(EntitySpec::getName)
          .filter(type -> type.equalsIgnoreCase(entityType))
          .findFirst()
          .map(Set::of)
          .orElse(Set.of(ReferenceField.ANY_TYPE));
    }
  }
}
