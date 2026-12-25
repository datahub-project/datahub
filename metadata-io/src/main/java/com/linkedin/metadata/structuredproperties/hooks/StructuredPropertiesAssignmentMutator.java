package com.linkedin.metadata.structuredproperties.hooks;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.ReadItem;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MutationHook;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import com.linkedin.util.Pair;
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;

/**
 * Mutates {@code structuredProperties} assignments on read and write: hides soft-deleted
 * definitions on read, and optionally drops assignments for missing definitions on write. A write
 * left with no assignments is rejected, unless every dropped one was already stored: then the
 * stored values are cleared.
 */
@Slf4j
@Getter
@Setter
@Accessors(chain = true)
public class StructuredPropertiesAssignmentMutator extends MutationHook {
  @Nonnull private AspectPluginConfig config;
  private boolean dropMissingPropertyValuesWithWarning = false;

  @Override
  protected Stream<Pair<ReadItem, Boolean>> readMutation(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ReadItem> items,
      @Nonnull RetrieverContext retrieverContext) {
    Map<Urn, StructuredProperties> entityStructuredPropertiesMap =
        items.stream()
            .filter(i -> i.getRecordTemplate() != null)
            .map(i -> Pair.of(i.getUrn(), i.getAspect(StructuredProperties.class)))
            .collect(Collectors.toMap(Pair::getKey, Pair::getValue));

    Map<Urn, Boolean> mutatedEntityStructuredPropertiesMap =
        StructuredPropertyUtils.filterSoftDelete(
            operationContext, entityStructuredPropertiesMap, retrieverContext.getAspectRetriever());

    return items.stream()
        .map(i -> Pair.of(i, mutatedEntityStructuredPropertiesMap.getOrDefault(i.getUrn(), false)));
  }

  @Override
  protected Stream<Pair<ChangeMCP, Boolean>> writeMutation(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPS,
      @Nonnull RetrieverContext retrieverContext) {
    if (!dropMissingPropertyValuesWithWarning) {
      return changeMCPS.stream().map(i -> Pair.of(i, false));
    }

    return changeMCPS.stream()
        .map(
            item ->
                Pair.of(
                    item,
                    dropMissingPropertyAssignments(operationContext, item, retrieverContext)));
  }

  private boolean dropMissingPropertyAssignments(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull ChangeMCP item,
      @Nonnull RetrieverContext retrieverContext) {
    if (!STRUCTURED_PROPERTIES_ASPECT_NAME.equals(item.getAspectName())
        || item.getRecordTemplate() == null) {
      return false;
    }

    final StructuredProperties proposed = item.getAspect(StructuredProperties.class);
    final int assignmentCountBefore =
        proposed.hasProperties() ? proposed.getProperties().size() : 0;
    if (assignmentCountBefore == 0) {
      return false;
    }

    final Pair<StructuredProperties, Set<Urn>> filtered =
        StructuredPropertyUtils.filterMissingPropertyDefinitions(
            operationContext, proposed, retrieverContext.getAspectRetriever());

    if (filtered.getSecond().isEmpty()) {
      return false;
    }

    filtered
        .getSecond()
        .forEach(
            propertyUrn ->
                log.warn(
                    "Dropping structured property assignment for non-existent definition {} on {}",
                    propertyUrn,
                    item.getUrn()));

    final StructuredPropertyValueAssignmentArray remaining = filtered.getFirst().getProperties();
    if ((remaining == null || remaining.isEmpty())
        && !storedPropertyUrns(item).containsAll(filtered.getSecond())) {
      throw new IllegalArgumentException(
          String.format(
              "Structured properties write rejected for %s: no valid property assignments remain"
                  + " after removing values for non-existent properties: %s",
              item.getUrn(), filtered.getSecond()));
    }

    item.getAspect(StructuredProperties.class)
        .setProperties(
            remaining == null ? new StructuredPropertyValueAssignmentArray() : remaining);
    return true;
  }

  private static Set<Urn> storedPropertyUrns(@Nonnull ChangeMCP item) {
    final StructuredProperties stored = item.getPreviousAspect(StructuredProperties.class);
    if (stored == null || !stored.hasProperties()) {
      return Set.of();
    }
    return stored.getProperties().stream()
        .map(StructuredPropertyValueAssignment::getPropertyUrn)
        .collect(Collectors.toSet());
  }
}
