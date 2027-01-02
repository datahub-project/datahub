package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.data.schema.PathSpec;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferenceLookup.Level;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.Removal;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.RelationshipFieldSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.retired.ReferenceCatalog;
import com.linkedin.metadata.utils.retired.ReferenceRule;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiPredicate;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The {@code @Relationship} fields that make a relationship's graph edges from an entity type, and
 * what the cleanup does with a urn of a retired type in each. A graph edge into the retired type
 * names its source entity type and relationship; this class maps that pair to the fields of the
 * source type that can hold the urn:
 *
 * <ul>
 *   <li>a urn in a list, or in an optional field, is {@link Level#WARN}: removing it, the way a
 *       normal hard delete does (see {@link RetiredUrnStrip}), only narrows the record;
 *   <li>a urn in a required single field is {@link Level#STOP}, unless the tombstone sets {@code
 *       cascade}: then the referring aspect is deleted;
 *   <li>a urn in the source type's key aspect is {@link Level#STOP}, unless the tombstone sets
 *       {@code cascade}: then the referring entity is deleted;
 *   <li>a urn in a field whose rule in the {@link ReferenceCatalog} leaves it in place ({@link
 *       ReferenceRule#STOP}, {@link ReferenceRule#SUPPORT}, {@link
 *       ReferenceRule#STRIP_IF_OTHERS_REMAIN}, or no rule) is left, whatever the field's shape.
 *       That covers every field where an empty value means "all", so removing the last urn would
 *       widen the record.
 * </ul>
 *
 * <p>When a pair maps to several fields, the strictest wins. A pair that maps to no field, such as
 * a source type the registry doesn't know, is {@link Level#STOP}: the cleanup can't tell where the
 * reference sits.
 */
public final class RelationshipFields {

  /** The catalog rules that leave a urn of a retired type where it is. */
  private static final Set<ReferenceRule> LEAVING_RULES =
      EnumSet.of(
          ReferenceRule.STOP,
          ReferenceRule.SUPPORT,
          ReferenceRule.STRIP_IF_OTHERS_REMAIN,
          ReferenceRule.UNCLASSIFIED);

  /** Where a field sits in its aspect, which decides what removing a urn from it takes. */
  public enum Shape {
    /** In a list or a map: the element goes. */
    LIST,
    /** An optional field, or in one: the field is unset. */
    OPTIONAL,
    /** A required single field, as is every field above it: only the whole aspect can go. */
    REQUIRED,
    /** In the entity's key aspect: only the whole entity can go. */
    KEY
  }

  /**
   * One field that makes a relationship's edges.
   *
   * @param relationshipType the relationship the field's edges have
   * @param aspectName the aspect that holds the field
   * @param path where the field sits in the aspect, as {@link PathSpec#toString()} writes it
   * @param name {@code <aspect>.<field>}, the form samples show
   * @param widens whether the field's catalog rule leaves a urn in place, as it does for a field
   *     where an empty value means "all"
   */
  public record Field(
      @Nonnull String relationshipType,
      @Nonnull String aspectName,
      @Nonnull String path,
      @Nonnull String name,
      @Nonnull Shape shape,
      boolean widens) {

    public Field {
      Objects.requireNonNull(relationshipType, "relationshipType");
      Objects.requireNonNull(aspectName, "aspectName");
      Objects.requireNonNull(path, "path");
      Objects.requireNonNull(name, "name");
      Objects.requireNonNull(shape, "shape");
    }

    /** What the cleanup does with a urn of a retired type in this field. */
    @Nonnull
    public Removal removal(final boolean cascade) {
      if (widens) {
        return Removal.LEAVE;
      }
      return switch (shape) {
        case LIST, OPTIONAL -> Removal.EDIT;
        case REQUIRED -> cascade ? Removal.DELETE_ASPECT : Removal.LEAVE;
        case KEY -> cascade ? Removal.DELETE_ENTITY : Removal.LEAVE;
      };
    }

    /** Why the cleanup leaves a urn of a retired type in this field, or null when it removes it. */
    @Nullable
    public String stopReason(final boolean cascade) {
      if (removal(cascade) != Removal.LEAVE) {
        return null;
      }
      if (widens) {
        return name + " is left in place by its catalog rule";
      }
      return shape == Shape.KEY
          ? name + " is in the key aspect; cascade would delete the entity"
          : name + " is required; cascade would delete the aspect";
    }
  }

  /**
   * How a relationship from one source type is classified.
   *
   * @param fields the fields that make its edges; empty when none is known
   * @param stopReason why the cleanup leaves its references; null when the cleanup removes them
   */
  public record Classification(@Nonnull List<Field> fields, @Nullable String stopReason) {
    public Classification {
      fields = List.copyOf(fields);
    }

    @Nonnull
    public Level level() {
      return stopReason == null ? Level.WARN : Level.STOP;
    }

    /** The one field, as {@code <aspect>.<field>}, or null when there is none or more than one. */
    @Nullable
    public String field() {
      final Set<String> names = fields.stream().map(Field::name).collect(Collectors.toSet());
      return names.size() == 1 ? names.iterator().next() : null;
    }
  }

  private final EntityRegistry registry;
  private final BiPredicate<String, String> leaves;
  private final Map<String, List<Field>> fieldsByType = new ConcurrentHashMap<>();

  /**
   * @param leaves whether a urn of a retired type in a field, given by aspect name and path, is
   *     left in place; {@link #leavesByCatalog} outside tests
   */
  public RelationshipFields(
      @Nonnull final EntityRegistry registry, @Nonnull final BiPredicate<String, String> leaves) {
    this.registry = Objects.requireNonNull(registry, "registry");
    this.leaves = Objects.requireNonNull(leaves, "leaves");
  }

  /** Leaves a urn in place where {@code catalog}'s rule for the field says so. */
  @Nonnull
  public static BiPredicate<String, String> leavesByCatalog(
      @Nonnull final ReferenceCatalog catalog) {
    return (aspect, path) -> LEAVING_RULES.contains(catalog.rule(aspect, path));
  }

  /** The fields of {@code sourceType} that make {@code relationshipType} edges. */
  @Nonnull
  public List<Field> fields(
      @Nonnull final String sourceType, @Nonnull final String relationshipType) {
    return all(sourceType).stream()
        .filter(field -> field.relationshipType().equals(relationshipType))
        .toList();
  }

  /**
   * The aspects of {@code sourceType} with a field that makes edges of any of {@code
   * relationshipTypes}.
   */
  @Nonnull
  public Set<String> aspects(
      @Nonnull final String sourceType, @Nonnull final Collection<String> relationshipTypes) {
    return all(sourceType).stream()
        .filter(field -> relationshipTypes.contains(field.relationshipType()))
        .map(Field::aspectName)
        .collect(Collectors.toCollection(LinkedHashSet::new));
  }

  /** Every {@code @Relationship} field of {@code entityType}'s aspect {@code aspectName}. */
  @Nonnull
  public List<Field> fieldsOfAspect(
      @Nonnull final String entityType, @Nonnull final String aspectName) {
    return all(entityType).stream().filter(field -> field.aspectName().equals(aspectName)).toList();
  }

  /** How the {@code relationshipType} edges from {@code sourceType} are classified. */
  @Nonnull
  public Classification classify(
      @Nonnull final String sourceType,
      @Nonnull final String relationshipType,
      final boolean cascade) {
    final List<Field> fields = fields(sourceType, relationshipType);
    if (fields.isEmpty()) {
      return new Classification(
          fields, "no @Relationship field of " + sourceType + " makes " + relationshipType);
    }
    for (Field field : fields) {
      final String reason = field.stopReason(cascade);
      if (reason != null) {
        return new Classification(fields, reason);
      }
    }
    return new Classification(fields, null);
  }

  /**
   * The pairs among {@code counts} whose references the cleanup removes, as source entity type to
   * relationship types. The cleanup leaves every other edge.
   */
  @Nonnull
  public Map<String, Set<String>> warnPairs(
      @Nonnull final Map<IncomingEdgeIndex.Pair, Long> counts, final boolean cascade) {
    final Map<String, Set<String>> pairs = new TreeMap<>();
    for (IncomingEdgeIndex.Pair pair : counts.keySet()) {
      if (classify(pair.sourceType(), pair.relationshipType(), cascade).level() == Level.WARN) {
        pairs
            .computeIfAbsent(pair.sourceType(), type -> new TreeSet<>())
            .add(pair.relationshipType());
      }
    }
    return pairs;
  }

  @Nonnull
  private List<Field> all(@Nonnull final String entityType) {
    final List<Field> cached = fieldsByType.get(entityType);
    if (cached != null) {
      return cached;
    }
    // A type the registry doesn't know has no fields. The miss isn't cached: a plugin may register
    // the type later.
    return registry
        .findEntitySpec(entityType)
        .map(spec -> fieldsByType.computeIfAbsent(entityType, type -> read(spec)))
        .orElse(List.of());
  }

  @Nonnull
  private List<Field> read(@Nonnull final EntitySpec spec) {
    final List<Field> fields = new ArrayList<>();
    for (AspectSpec aspect : spec.getAspectSpecs()) {
      for (RelationshipFieldSpec relationship : aspect.getRelationshipFieldSpecs()) {
        final PathSpec path = relationship.getPath();
        final String name = aspect.getName() + "." + dotted(path);
        fields.add(
            new Field(
                relationship.getRelationshipName(),
                aspect.getName(),
                path.toString(),
                name,
                shape(spec, aspect, path),
                leaves.test(aspect.getName(), path.toString())));
      }
    }
    return List.copyOf(fields);
  }

  @Nonnull
  private static Shape shape(
      @Nonnull final EntitySpec spec,
      @Nonnull final AspectSpec aspect,
      @Nonnull final PathSpec path) {
    if (aspect.getName().equals(spec.getKeyAspectName())) {
      return Shape.KEY;
    }
    return switch (RetiredUrnStrip.removalAt(aspect.getPegasusSchema(), path.getPathComponents())) {
      case ELEMENT -> Shape.LIST;
      case OPTIONAL_FIELD -> Shape.OPTIONAL;
      case NONE -> Shape.REQUIRED;
    };
  }

  /** {@code path} as {@code a.b.c}, without its {@code *} components. */
  @Nonnull
  static String dotted(@Nonnull final PathSpec path) {
    return path.getPathComponents().stream()
        .filter(component -> !PathSpec.WILDCARD.equals(component))
        .collect(Collectors.joining("."));
  }
}
