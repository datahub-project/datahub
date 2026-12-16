package com.linkedin.metadata.structuredproperties.hooks;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_ENTITY_NAME;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MutationHook;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.structured.AttributedPropertyValues;
import com.linkedin.structured.AttributedPropertyValuesArray;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import com.linkedin.util.Pair;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;

/**
 * Keeps each structured property entry's applied {@code values} in step with {@code
 * attributedValues}, what each attribution source assigned.
 *
 * <ul>
 *   <li>Only {@code attributedValues} changed: the applied values are derived from it.
 *   <li>Only {@code values} changed, or the writer sent no {@code attributedValues}: the change is
 *       carried into {@code attributedValues}, under the writer's source, and the applied values
 *       are derived again. Values another source assigned are kept, applied or not.
 *   <li>Both changed: accepted only if they agree.
 * </ul>
 *
 * <p>A single-valued property applies the values of the source that takes precedence: values set
 * directly, then other sources, then propagated ones, the most recent first. A multi-valued
 * property applies every source's values. An entry whose property definition cannot be found is
 * left as the writer sent it.
 */
@Slf4j
@Getter
@Setter
@Accessors(chain = true)
public class StructuredPropertiesSyncMutator extends MutationHook {

  @Nonnull private AspectPluginConfig config;

  @Override
  protected Stream<Pair<ChangeMCP, Boolean>> writeMutation(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPS,
      @Nonnull RetrieverContext retrieverContext) {
    Set<ChangeMCP> items = Collections.newSetFromMap(new IdentityHashMap<>());
    changeMCPS.stream()
        .filter(item -> STRUCTURED_PROPERTIES_ASPECT_NAME.equals(item.getAspectName()))
        .filter(item -> item.getRecordTemplate() != null)
        .forEach(items::add);
    if (items.isEmpty()) {
      return changeMCPS.stream().map(item -> Pair.of(item, false));
    }
    Map<Urn, StructuredPropertyDefinition> definitions =
        fetchDefinitions(operationContext, items, retrieverContext);
    List<Pair<ChangeMCP, Boolean>> results = new ArrayList<>();
    for (ChangeMCP item : changeMCPS) {
      results.add(Pair.of(item, items.contains(item) && sync(item, definitions)));
    }
    return results.stream();
  }

  private static Map<Urn, StructuredPropertyDefinition> fetchDefinitions(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> items,
      @Nonnull RetrieverContext retrieverContext) {
    Set<Urn> propertyUrns = new HashSet<>();
    for (ChangeMCP item : items) {
      entries(item.getAspect(StructuredProperties.class)).keySet().forEach(propertyUrns::add);
      entries(item.getPreviousAspect(StructuredProperties.class))
          .keySet()
          .forEach(propertyUrns::add);
    }
    propertyUrns.removeIf(urn -> !STRUCTURED_PROPERTY_ENTITY_NAME.equals(urn.getEntityType()));
    if (propertyUrns.isEmpty()) {
      return Map.of();
    }
    Map<Urn, StructuredPropertyDefinition> definitions = new HashMap<>();
    retrieverContext
        .getAspectRetriever()
        .getLatestAspectObjects(
            operationContext, propertyUrns, Set.of(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME))
        .forEach(
            (urn, aspects) -> {
              Aspect definition = aspects.get(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME);
              if (definition != null) {
                definitions.put(urn, new StructuredPropertyDefinition(definition.data()));
              }
            });
    return definitions;
  }

  private static boolean sync(
      @Nonnull ChangeMCP item, @Nonnull Map<Urn, StructuredPropertyDefinition> definitions) {
    StructuredProperties proposed = item.getAspect(StructuredProperties.class);
    DataMap before = copy(proposed.data());
    Map<Urn, StructuredPropertyValueAssignment> previousEntries =
        entries(item.getPreviousAspect(StructuredProperties.class));
    Map<Urn, StructuredPropertyValueAssignment> proposedEntries = entries(proposed);

    Set<Urn> propertyUrns = new LinkedHashSet<>(proposedEntries.keySet());
    propertyUrns.addAll(previousEntries.keySet());
    List<StructuredPropertyValueAssignment> synced = new ArrayList<>();
    for (Urn propertyUrn : propertyUrns) {
      StructuredPropertyValueAssignment previous = previousEntries.get(propertyUrn);
      StructuredPropertyValueAssignment entry = proposedEntries.get(propertyUrn);
      StructuredPropertyDefinition definition = definitions.get(propertyUrn);
      if (definition == null) {
        if (entry != null) {
          synced.add(entry);
        }
        continue;
      }
      StructuredPropertyValueAssignment result =
          syncEntry(
              item.getUrn(), previous, entry, StructuredPropertyUtils.isMultiValued(definition));
      if (result != null) {
        synced.add(result);
      }
    }
    proposed.setProperties(new StructuredPropertyValueAssignmentArray(synced));
    return !before.equals(proposed.data());
  }

  @Nullable
  private static StructuredPropertyValueAssignment syncEntry(
      @Nonnull Urn entityUrn,
      @Nullable StructuredPropertyValueAssignment previous,
      @Nullable StructuredPropertyValueAssignment proposed,
      boolean multiValued) {
    boolean listChanged =
        proposed != null
            && proposed.hasAttributedValues()
            && !StructuredPropertyUtils.sameAttributedValues(
                proposed.getAttributedValues(),
                StructuredPropertyUtils.getAttributedValues(previous));
    boolean valuesChanged = !valueSet(proposed).equals(valueSet(previous));

    List<AttributedPropertyValues> sources;
    if (listChanged && valuesChanged) {
      sources = StructuredPropertyUtils.getAttributedValues(proposed);
      Set<PrimitivePropertyValue> applied =
          new HashSet<>(StructuredPropertyUtils.getAppliedValues(sources, multiValued));
      if (!applied.equals(valueSet(proposed))) {
        throw new ValidationException(
            String.format(
                "Cannot update both 'values' and 'attributedValues' of structured property %s on"
                    + " %s unless they agree: update one of them.",
                proposed.getPropertyUrn(), entityUrn));
      }
    } else if (listChanged) {
      sources = StructuredPropertyUtils.getAttributedValues(proposed);
    } else if (valuesChanged) {
      sources = applyValuesChange(previous, proposed, multiValued);
    } else if (proposed == null) {
      return null;
    } else {
      sources =
          StructuredPropertyUtils.getAttributedValues(
              proposed.hasAttributedValues() ? proposed : previous);
    }

    sources.removeIf(source -> source.getValues().isEmpty());
    if (sources.isEmpty()) {
      return null;
    }
    List<AttributedPropertyValues> sorted = StructuredPropertyUtils.sortByPrecedence(sources);
    PrimitivePropertyValueArray applied =
        StructuredPropertyUtils.getAppliedValues(sorted, multiValued);

    StructuredPropertyValueAssignment result = proposed != null ? proposed : copy(previous);
    result.setValues(applied);
    result.setAttributedValues(new AttributedPropertyValuesArray(sorted));
    MetadataAttribution attribution = soleSourceAttribution(sorted, applied);
    if (attribution != null) {
      result.setAttribution(attribution);
    } else {
      result.removeAttribution();
    }
    return result;
  }

  /**
   * Carries a change to the applied values into what each source assigned. Removed values leave
   * every source; added values go to the writer, which is the source of the deprecated {@code
   * attribution} when the writer changed it, and otherwise the writer that has no source.
   */
  private static List<AttributedPropertyValues> applyValuesChange(
      @Nullable StructuredPropertyValueAssignment previous,
      @Nullable StructuredPropertyValueAssignment proposed,
      boolean multiValued) {
    List<AttributedPropertyValues> sources = StructuredPropertyUtils.getAttributedValues(previous);
    Set<PrimitivePropertyValue> previousValues = valueSet(previous);
    Set<PrimitivePropertyValue> proposedValues = valueSet(proposed);
    MetadataAttribution writer = writerAttribution(previous, proposed);

    if (multiValued) {
      Set<PrimitivePropertyValue> removed = new HashSet<>(previousValues);
      removed.removeAll(proposedValues);
      removeValues(sources, removed);
      List<PrimitivePropertyValue> added =
          (proposed == null ? List.<PrimitivePropertyValue>of() : proposed.getValues())
              .stream()
                  .filter(value -> !previousValues.contains(value))
                  .distinct()
                  .collect(Collectors.toList());
      if (!added.isEmpty()) {
        AttributedPropertyValues target = findOrAdd(sources, writer);
        Set<PrimitivePropertyValue> held = new LinkedHashSet<>(target.getValues());
        held.addAll(added);
        target.setValues(new PrimitivePropertyValueArray(new ArrayList<>(held)));
      }
    } else if (!proposedValues.isEmpty()) {
      findOrAdd(sources, writer)
          .setValues(new PrimitivePropertyValueArray(new ArrayList<>(proposed.getValues())));
    } else {
      removeValues(sources, previousValues);
    }
    return sources;
  }

  /**
   * The attribution of the writer of a change to the applied values: the deprecated {@code
   * attribution} when the writer set it, or null when the writer has no source.
   */
  @Nullable
  private static MetadataAttribution writerAttribution(
      @Nullable StructuredPropertyValueAssignment previous,
      @Nullable StructuredPropertyValueAssignment proposed) {
    if (proposed == null || !proposed.hasAttribution()) {
      return null;
    }
    MetadataAttribution attribution = proposed.getAttribution();
    MetadataAttribution previousAttribution =
        previous != null && previous.hasAttribution() ? previous.getAttribution() : null;
    return StructuredPropertyUtils.sameAttribution(attribution, previousAttribution)
        ? null
        : attribution;
  }

  /** The item of the writer's source, added if missing, carrying the writer's attribution. */
  private static AttributedPropertyValues findOrAdd(
      @Nonnull List<AttributedPropertyValues> sources, @Nullable MetadataAttribution writer) {
    Urn source = writer != null && writer.hasSource() ? writer.getSource() : null;
    AttributedPropertyValues target =
        sources.stream()
            .filter(item -> Objects.equals(source, StructuredPropertyUtils.getSource(item)))
            .findFirst()
            .orElse(null);
    if (target == null) {
      target = new AttributedPropertyValues().setValues(new PrimitivePropertyValueArray());
      sources.add(target);
    }
    if (writer != null) {
      target.setAttribution(StructuredPropertyUtils.copy(writer));
    }
    return target;
  }

  private static void removeValues(
      @Nonnull List<AttributedPropertyValues> sources,
      @Nonnull Set<PrimitivePropertyValue> removed) {
    if (removed.isEmpty()) {
      return;
    }
    for (AttributedPropertyValues item : sources) {
      item.setValues(
          new PrimitivePropertyValueArray(
              item.getValues().stream()
                  .filter(value -> !removed.contains(value))
                  .collect(Collectors.toList())));
    }
  }

  /**
   * The attribution to keep in the deprecated field: that of the source holding every applied
   * value, when no value set directly applies.
   */
  @Nullable
  private static MetadataAttribution soleSourceAttribution(
      @Nonnull List<AttributedPropertyValues> sorted,
      @Nonnull PrimitivePropertyValueArray applied) {
    if (applied.isEmpty()) {
      return null;
    }
    for (AttributedPropertyValues item : sorted) {
      if (StructuredPropertyUtils.getSource(item) == null) {
        if (item.getValues().stream().anyMatch(applied::contains)) {
          return null;
        }
      } else if (new HashSet<>(item.getValues()).containsAll(applied)) {
        return item.getAttribution();
      }
    }
    return null;
  }

  private static Set<PrimitivePropertyValue> valueSet(
      @Nullable StructuredPropertyValueAssignment entry) {
    return entry == null ? Set.of() : new HashSet<>(entry.getValues());
  }

  private static Map<Urn, StructuredPropertyValueAssignment> entries(
      @Nullable StructuredProperties aspect) {
    Map<Urn, StructuredPropertyValueAssignment> entries = new LinkedHashMap<>();
    if (aspect != null && aspect.hasProperties()) {
      aspect.getProperties().forEach(entry -> entries.putIfAbsent(entry.getPropertyUrn(), entry));
    }
    return entries;
  }

  private static StructuredPropertyValueAssignment copy(StructuredPropertyValueAssignment entry) {
    try {
      return entry.copy();
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
  }

  private static DataMap copy(DataMap data) {
    try {
      return data.copy();
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
  }
}
