package com.linkedin.metadata.structuredproperties.hooks;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_ENTITY_NAME;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.AuditStamp;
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
import com.linkedin.structured.AttributedPropertyValue;
import com.linkedin.structured.AttributedPropertyValueArray;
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
import java.util.Comparator;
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
 * allAttributedValues}, every value each attribution source assigned.
 *
 * <ul>
 *   <li>Only {@code allAttributedValues} changed: the applied values are derived from it.
 *   <li>Only {@code values} changed, or the writer sent no {@code allAttributedValues}: the change
 *       is carried into {@code allAttributedValues}, under the writer's source, and the applied
 *       values are derived again. Values another source assigned are kept, applied or not.
 *   <li>Both changed: accepted only if they agree.
 * </ul>
 *
 * <p>A single-valued property applies the value that takes precedence: values set directly, then
 * other sources, then propagated ones, and the latest write among those. A multi-valued property
 * applies every value. An entry whose property definition cannot be found is left as the writer
 * sent it.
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
    setAttributionDefaults(proposed, item.getAuditStamp());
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

  private static void setAttributionDefaults(
      @Nonnull StructuredProperties proposed, @Nonnull AuditStamp writer) {
    for (StructuredPropertyValueAssignment entry : proposed.getProperties()) {
      StructuredPropertyUtils.setAttributionDefaults(entry.getAttribution(), writer);
      if (entry.hasAllAttributedValues()) {
        entry
            .getAllAttributedValues()
            .forEach(
                value ->
                    StructuredPropertyUtils.setAttributionDefaults(value.getAttribution(), writer));
      }
    }
  }

  @Nullable
  private static StructuredPropertyValueAssignment syncEntry(
      @Nonnull Urn entityUrn,
      @Nullable StructuredPropertyValueAssignment previous,
      @Nullable StructuredPropertyValueAssignment proposed,
      boolean multiValued) {
    boolean listChanged =
        proposed != null
            && proposed.hasAllAttributedValues()
            && !StructuredPropertyUtils.sameAttributedValues(
                proposed.getAllAttributedValues(),
                StructuredPropertyUtils.getAllAttributedValues(previous));
    boolean valuesChanged = !valueSet(proposed).equals(valueSet(previous));

    List<AttributedPropertyValue> items;
    if (listChanged && valuesChanged) {
      items = StructuredPropertyUtils.getAllAttributedValues(proposed);
      Set<PrimitivePropertyValue> applied =
          new HashSet<>(StructuredPropertyUtils.getAppliedValues(items, multiValued));
      if (!applied.equals(valueSet(proposed))) {
        throw new ValidationException(
            String.format(
                "Cannot update both 'values' and 'allAttributedValues' of structured property %s on"
                    + " %s unless they agree: update one of them.",
                proposed.getPropertyUrn(), entityUrn));
      }
    } else if (listChanged) {
      items = StructuredPropertyUtils.getAllAttributedValues(proposed);
    } else if (valuesChanged) {
      items = applyValuesChange(previous, proposed, multiValued);
    } else if (proposed == null) {
      return null;
    } else {
      items =
          StructuredPropertyUtils.getAllAttributedValues(
              proposed.hasAllAttributedValues() ? proposed : previous);
    }

    if (items.isEmpty()) {
      return null;
    }
    List<AttributedPropertyValue> sorted =
        StructuredPropertyUtils.sortByPrecedence(
            multiValued
                ? items
                : StructuredPropertyUtils.newItemsFirst(
                    items, StructuredPropertyUtils.getAllAttributedValues(previous)));
    PrimitivePropertyValueArray applied =
        StructuredPropertyUtils.getAppliedValues(sorted, multiValued);

    StructuredPropertyValueAssignment result = proposed != null ? proposed : copy(previous);
    result.setValues(applied);
    result.setAllAttributedValues(new AttributedPropertyValueArray(sorted));
    MetadataAttribution attribution = soleSourceAttribution(sorted, applied);
    if (attribution != null) {
      result.setAttribution(attribution);
    } else {
      result.removeAttribution();
    }
    return result;
  }

  /**
   * Carries a change to the applied values into the attributed values. Removed values leave every
   * source; added values go to the writer, which is the source of the deprecated {@code
   * attribution} when the writer changed it, and otherwise the writer that has no source.
   */
  private static List<AttributedPropertyValue> applyValuesChange(
      @Nullable StructuredPropertyValueAssignment previous,
      @Nullable StructuredPropertyValueAssignment proposed,
      boolean multiValued) {
    List<AttributedPropertyValue> items = StructuredPropertyUtils.getAllAttributedValues(previous);
    Set<PrimitivePropertyValue> previousValues = valueSet(previous);
    Set<PrimitivePropertyValue> proposedValues = valueSet(proposed);
    MetadataAttribution writer = writerAttribution(previous, proposed);
    Urn writerSource = writer != null && writer.hasSource() ? writer.getSource() : null;

    if (multiValued) {
      Set<PrimitivePropertyValue> removed = new HashSet<>(previousValues);
      removed.removeAll(proposedValues);
      items.removeIf(item -> removed.contains(item.getValue()));
      List<PrimitivePropertyValue> added =
          (proposed == null ? List.<PrimitivePropertyValue>of() : proposed.getValues())
              .stream()
                  .filter(value -> !previousValues.contains(value))
                  .distinct()
                  .collect(Collectors.toList());
      for (PrimitivePropertyValue value : added) {
        items.removeIf(item -> StructuredPropertyUtils.isItem(item, writerSource, value));
        items.add(newItem(value, writer));
      }
    } else if (!proposedValues.isEmpty()) {
      items.removeIf(item -> Objects.equals(writerSource, StructuredPropertyUtils.getSource(item)));
      proposed.getValues().stream().distinct().forEach(value -> items.add(newItem(value, writer)));
    } else {
      items.removeIf(item -> previousValues.contains(item.getValue()));
    }
    return items;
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

  private static AttributedPropertyValue newItem(
      @Nonnull PrimitivePropertyValue value, @Nullable MetadataAttribution writer) {
    AttributedPropertyValue item = new AttributedPropertyValue().setValue(value);
    if (writer != null) {
      item.setAttribution(StructuredPropertyUtils.copy(writer));
    }
    return item;
  }

  /**
   * The attribution to keep in the deprecated field: that of the newest item of the one source
   * whose items hold every applied value, when no item without a source holds an applied value.
   */
  @Nullable
  private static MetadataAttribution soleSourceAttribution(
      @Nonnull List<AttributedPropertyValue> sorted, @Nonnull PrimitivePropertyValueArray applied) {
    if (applied.isEmpty()) {
      return null;
    }
    Map<Urn, Set<PrimitivePropertyValue>> valuesBySource = new LinkedHashMap<>();
    for (AttributedPropertyValue item : sorted) {
      Urn source = StructuredPropertyUtils.getSource(item);
      if (source == null) {
        if (applied.contains(item.getValue())) {
          return null;
        }
        continue;
      }
      valuesBySource.computeIfAbsent(source, key -> new HashSet<>()).add(item.getValue());
    }
    Urn holder =
        valuesBySource.entrySet().stream()
            .filter(entry -> entry.getValue().containsAll(applied))
            .map(Map.Entry::getKey)
            .findFirst()
            .orElse(null);
    if (holder == null) {
      return null;
    }
    return sorted.stream()
        .filter(item -> holder.equals(StructuredPropertyUtils.getSource(item)))
        .max(Comparator.comparingLong(StructuredPropertyUtils::attributionTime))
        .map(AttributedPropertyValue::getAttribution)
        .orElse(null);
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
