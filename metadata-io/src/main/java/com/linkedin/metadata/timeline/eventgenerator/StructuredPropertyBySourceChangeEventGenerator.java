package com.linkedin.metadata.timeline.eventgenerator;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.metadata.timeline.data.ChangeCategory;
import com.linkedin.metadata.timeline.data.ChangeEvent;
import com.linkedin.metadata.timeline.data.ChangeOperation;
import com.linkedin.metadata.timeline.data.SemanticChangeType;
import com.linkedin.metadata.timeline.data.entity.StructuredPropertyAssignmentChangeEvent;
import com.linkedin.structured.AttributedPropertyValue;
import com.linkedin.structured.PrimitivePropertyValue;
import com.linkedin.structured.PrimitivePropertyValueArray;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Emits one {@link ChangeCategory#STRUCTURED_PROPERTY_BY_SOURCE} event per property and attribution
 * source whose values or source details changed, whether or not those values are the ones shown.
 */
public class StructuredPropertyBySourceChangeEventGenerator
    extends EntityChangeEventGenerator<StructuredProperties> {

  /** The source is empty for values set without one. */
  private record Key(@Nonnull Urn propertyUrn, @Nonnull Optional<Urn> source) {}

  private static final Comparator<Key> KEY_ORDER =
      Comparator.comparing((Key key) -> key.propertyUrn().toString())
          .thenComparing(key -> key.source().map(Urn::toString).orElse(""));

  @Override
  public List<ChangeEvent> getChangeEvents(
      @Nonnull Urn urn,
      @Nonnull String entity,
      @Nonnull String aspect,
      @Nonnull Aspect<StructuredProperties> from,
      @Nonnull Aspect<StructuredProperties> to,
      @Nonnull AuditStamp auditStamp) {
    Map<Key, List<AttributedPropertyValue>> before = itemsByKey(from.getValue());
    Map<Key, List<AttributedPropertyValue>> after = itemsByKey(to.getValue());
    Set<Key> keys = new TreeSet<>(KEY_ORDER);
    keys.addAll(before.keySet());
    keys.addAll(after.keySet());

    List<ChangeEvent> events = new ArrayList<>();
    for (Key key : keys) {
      List<AttributedPropertyValue> old = before.get(key);
      List<AttributedPropertyValue> current = after.get(key);
      if (old == null) {
        events.add(buildEvent(ChangeOperation.ADD, "set", key, current, null, urn, auditStamp));
      } else if (current == null) {
        events.add(buildEvent(ChangeOperation.REMOVE, "removed", key, old, null, urn, auditStamp));
      } else if (!detailsByValue(old).equals(detailsByValue(current))) {
        List<PrimitivePropertyValue> removed = values(old);
        removed.removeAll(values(current));
        events.add(
            buildEvent(ChangeOperation.MODIFY, "changed", key, current, removed, urn, auditStamp));
      }
    }
    return events;
  }

  private static Map<Key, List<AttributedPropertyValue>> itemsByKey(
      @Nullable StructuredProperties aspect) {
    Map<Key, List<AttributedPropertyValue>> itemsByKey = new HashMap<>();
    if (aspect == null || !aspect.hasProperties()) {
      return itemsByKey;
    }
    for (StructuredPropertyValueAssignment entry : aspect.getProperties()) {
      for (AttributedPropertyValue item : StructuredPropertyUtils.getAllAttributedValues(entry)) {
        Key key =
            new Key(
                entry.getPropertyUrn(),
                Optional.ofNullable(StructuredPropertyUtils.getSource(item)));
        itemsByKey.computeIfAbsent(key, k -> new ArrayList<>()).add(item);
      }
    }
    return itemsByKey;
  }

  /** Leaves out attribution time and actor, so writing the same values again is not a change. */
  private static Map<PrimitivePropertyValue, Map<String, String>> detailsByValue(
      @Nonnull List<AttributedPropertyValue> items) {
    Map<PrimitivePropertyValue, Map<String, String>> detailsByValue = new HashMap<>();
    for (AttributedPropertyValue item : items) {
      detailsByValue.put(
          item.getValue(),
          item.hasAttribution()
              ? new HashMap<>(item.getAttribution().getSourceDetail())
              : Map.of());
    }
    return detailsByValue;
  }

  private static List<PrimitivePropertyValue> values(@Nonnull List<AttributedPropertyValue> items) {
    return items.stream()
        .map(AttributedPropertyValue::getValue)
        .collect(Collectors.toCollection(ArrayList::new));
  }

  private static ChangeEvent buildEvent(
      @Nonnull ChangeOperation operation,
      @Nonnull String verb,
      @Nonnull Key key,
      @Nonnull List<AttributedPropertyValue> items,
      @Nullable List<PrimitivePropertyValue> removedValues,
      @Nonnull Urn entityUrn,
      @Nonnull AuditStamp auditStamp) {
    StructuredPropertyValueAssignment assignment =
        new StructuredPropertyValueAssignment()
            .setPropertyUrn(key.propertyUrn())
            .setValues(new PrimitivePropertyValueArray(values(items)));
    MetadataAttribution newest =
        items.stream()
            .max(Comparator.comparingLong(StructuredPropertyUtils::attributionTime))
            .map(AttributedPropertyValue::getAttribution)
            .orElse(null);
    if (newest != null) {
      assignment.setAttribution(newest);
    }

    return StructuredPropertyAssignmentChangeEvent
        .entityStructuredPropertyAssignmentChangeEventBuilder()
        .modifier(key.propertyUrn().toString())
        .entityUrn(entityUrn.toString())
        .category(ChangeCategory.STRUCTURED_PROPERTY_BY_SOURCE)
        .operation(operation)
        .semVerChange(SemanticChangeType.MINOR)
        .description(
            String.format(
                "Values of structured property '%s' %s by %s on entity '%s'.",
                key.propertyUrn().getId(),
                verb,
                key.source().map(source -> "'" + source + "'").orElse("a writer without a source"),
                entityUrn))
        .auditStamp(auditStamp)
        .structuredPropertyValueAssignment(assignment)
        .attributionSource(key.source().orElse(null))
        .removedPropertyValues(removedValues)
        .build();
  }
}
