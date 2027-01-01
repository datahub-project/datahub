package com.linkedin.metadata.structuredproperties.util;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.utils.RetiredReferences;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The values of structured properties that reference an entity type the registry retired. A value
 * does when it is a urn of a retired type, or one whose key holds a retired type (e.g. a schema
 * field of one), and its property's definition says the property's values hold urns of the value's
 * own type ({@link StructuredPropertyUtils#valuesHoldUrnsOf}). A property value is a string or a
 * number, so only the definition says a string is a urn: a string-typed property's text that reads
 * like a urn doesn't reference anything.
 */
public final class RetiredUrnValues {

  private RetiredUrnValues() {}

  /**
   * The properties assigned in {@code aspects} with a value that is a urn of a retired type: only
   * their definitions can make a value a reference, so only theirs need reading.
   */
  @Nonnull
  public static Set<Urn> candidateProperties(
      @Nonnull final Collection<StructuredProperties> aspects,
      @Nonnull final EntityRegistry registry) {
    final Set<Urn> properties = new HashSet<>();
    for (StructuredProperties aspect : aspects) {
      for (StructuredPropertyValueAssignment assignment : assignments(aspect)) {
        if (values(assignment).stream().anyMatch(value -> retiredUrnOf(value, registry) != null)) {
          properties.add(assignment.getPropertyUrn());
        }
      }
    }
    return properties;
  }

  /** The definitions among the aspects read for properties, by property urn. */
  @Nonnull
  public static Map<Urn, StructuredPropertyDefinition> definitions(
      @Nonnull final Map<Urn, Map<String, Aspect>> propertyAspects) {
    final Map<Urn, StructuredPropertyDefinition> definitions = new HashMap<>();
    propertyAspects.forEach(
        (property, aspects) -> {
          final Aspect definition = aspects.get(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME);
          if (definition != null) {
            definitions.put(property, new StructuredPropertyDefinition(definition.data()));
          }
        });
    return definitions;
  }

  /** The values of {@code aspect} that reference a retired type. */
  @Nonnull
  public static Set<String> in(
      @Nonnull final StructuredProperties aspect,
      @Nonnull final Map<Urn, StructuredPropertyDefinition> definitions,
      @Nonnull final EntityRegistry registry) {
    final Set<String> references = new HashSet<>();
    for (StructuredPropertyValueAssignment assignment : assignments(aspect)) {
      final StructuredPropertyDefinition definition = definitions.get(assignment.getPropertyUrn());
      if (definition == null) {
        continue;
      }
      for (PrimitivePropertyValue value : values(assignment)) {
        if (isReference(value, definition, registry)) {
          references.add(value.getString());
        }
      }
    }
    return references;
  }

  /**
   * Removes from {@code aspect} the values that reference a retired type, and each assignment left
   * without values, as removing a property's last value does. Assignments it changes are replaced,
   * not edited in place.
   *
   * @return whether anything was removed
   */
  public static boolean remove(
      @Nonnull final StructuredProperties aspect,
      @Nonnull final Map<Urn, StructuredPropertyDefinition> definitions,
      @Nonnull final EntityRegistry registry) {
    final List<StructuredPropertyValueAssignment> remaining = new ArrayList<>();
    boolean removed = false;
    for (StructuredPropertyValueAssignment assignment : assignments(aspect)) {
      final StructuredPropertyDefinition definition = definitions.get(assignment.getPropertyUrn());
      final List<PrimitivePropertyValue> values = values(assignment);
      final List<PrimitivePropertyValue> kept =
          definition == null
              ? values
              : values.stream().filter(value -> !isReference(value, definition, registry)).toList();
      if (kept.size() == values.size()) {
        remaining.add(assignment);
        continue;
      }
      removed = true;
      if (!kept.isEmpty()) {
        final StructuredPropertyValueAssignment changed =
            new StructuredPropertyValueAssignment(new DataMap(assignment.data()));
        remaining.add(changed.setValues(new PrimitivePropertyValueArray(kept)));
      }
    }
    if (removed) {
      aspect.setProperties(new StructuredPropertyValueAssignmentArray(remaining));
    }
    return removed;
  }

  /**
   * Puts the stored values that reference a retired type back into {@code request}, in place: a
   * read hides them ({@link #remove}), so a client that writes back what it read would delete them,
   * and only the cleanup removes them. A value goes back at its stored position in its property's
   * assignment. An assignment the request dropped comes back only if every stored value of it was
   * hidden; dropping an assignment readers saw stands.
   *
   * @return the number of values put back
   */
  public static int keep(
      @Nonnull final StructuredProperties request,
      @Nonnull final StructuredProperties stored,
      @Nonnull final Map<Urn, StructuredPropertyDefinition> definitions,
      @Nonnull final EntityRegistry registry) {
    final List<StructuredPropertyValueAssignment> merged = new ArrayList<>(assignments(request));
    int kept = 0;
    final List<StructuredPropertyValueAssignment> storedAssignments = assignments(stored);
    for (int i = 0; i < storedAssignments.size(); i++) {
      final StructuredPropertyValueAssignment storedAssignment = storedAssignments.get(i);
      final StructuredPropertyDefinition definition =
          definitions.get(storedAssignment.getPropertyUrn());
      if (definition == null) {
        continue;
      }
      final List<PrimitivePropertyValue> storedValues = values(storedAssignment);
      final List<Integer> hidden = new ArrayList<>();
      for (int j = 0; j < storedValues.size(); j++) {
        if (isReference(storedValues.get(j), definition, registry)) {
          hidden.add(j);
        }
      }
      if (hidden.isEmpty()) {
        continue;
      }
      final int index = indexOf(merged, storedAssignment.getPropertyUrn());
      if (index < 0) {
        if (hidden.size() == storedValues.size()) {
          merged.add(
              Math.min(i, merged.size()),
              new StructuredPropertyValueAssignment(new DataMap(storedAssignment.data()))
                  .setValues(new PrimitivePropertyValueArray(storedValues)));
          kept += hidden.size();
        }
        continue;
      }
      final List<PrimitivePropertyValue> values = new ArrayList<>(values(merged.get(index)));
      final int before = values.size();
      for (int j : hidden) {
        final PrimitivePropertyValue value = storedValues.get(j);
        if (!values.contains(value)) {
          values.add(Math.min(j, values.size()), value);
        }
      }
      if (values.size() > before) {
        kept += values.size() - before;
        final StructuredPropertyValueAssignment changed =
            new StructuredPropertyValueAssignment(new DataMap(merged.get(index).data()));
        merged.set(index, changed.setValues(new PrimitivePropertyValueArray(values)));
      }
    }
    if (kept > 0) {
      request.setProperties(new StructuredPropertyValueAssignmentArray(merged));
    }
    return kept;
  }

  private static int indexOf(
      @Nonnull final List<StructuredPropertyValueAssignment> assignments,
      @Nonnull final Urn property) {
    for (int i = 0; i < assignments.size(); i++) {
      if (property.equals(assignments.get(i).getPropertyUrn())) {
        return i;
      }
    }
    return -1;
  }

  private static boolean isReference(
      @Nonnull final PrimitivePropertyValue value,
      @Nonnull final StructuredPropertyDefinition definition,
      @Nonnull final EntityRegistry registry) {
    final Urn urn = retiredUrnOf(value, registry);
    return urn != null && StructuredPropertyUtils.valuesHoldUrnsOf(definition, urn.getEntityType());
  }

  /**
   * {@code value} as a urn when it is one of a retired type, or one whose key holds a retired type;
   * else null.
   */
  @Nullable
  private static Urn retiredUrnOf(
      @Nonnull final PrimitivePropertyValue value, @Nonnull final EntityRegistry registry) {
    if (!value.isString()) {
      return null;
    }
    final String string = value.getString();
    // Every value of every write is checked here: parse only a string that names a retired type.
    if (!RetiredReferences.isRetiredReference(
        registry, RetiredNames.ofRegistry(registry), string)) {
      return null;
    }
    try {
      return Urn.createFromString(string);
    } catch (URISyntaxException e) {
      return null;
    }
  }

  @Nonnull
  private static List<StructuredPropertyValueAssignment> assignments(
      @Nonnull final StructuredProperties aspect) {
    return aspect.hasProperties() ? aspect.getProperties() : List.of();
  }

  @Nonnull
  private static List<PrimitivePropertyValue> values(
      @Nonnull final StructuredPropertyValueAssignment assignment) {
    return assignment.hasValues() ? assignment.getValues() : List.of();
  }
}
