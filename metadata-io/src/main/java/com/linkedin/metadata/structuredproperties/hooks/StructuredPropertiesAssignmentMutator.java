package com.linkedin.metadata.structuredproperties.hooks;

import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.ReadItem;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MutationHook;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.structuredproperties.util.RetiredUrnValues;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.structured.StructuredPropertyValueAssignment;
import com.linkedin.structured.StructuredPropertyValueAssignmentArray;
import com.linkedin.util.Pair;
import java.util.Collection;
import java.util.HashMap;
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
 * definitions on read, and optionally drops assignments for missing definitions on write.
 *
 * <p>Once the registry retires an entity type, a read also hides the values of urn-typed properties
 * that are urns of a retired type ({@link RetiredUrnValues}), and an assignment left without
 * values, until the cleanup removes them from storage.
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

    final AspectRetriever aspectRetriever = retrieverContext.getAspectRetriever();
    final RetiredNames retiredNames = aspectRetriever.getEntityRegistry().getRetiredNames();
    // Definitions are read only when a value may reference a retired type, with the statuses.
    final boolean readDefinitions =
        !retiredNames.getEntities().isEmpty()
            && !RetiredUrnValues.candidateProperties(
                    entityStructuredPropertiesMap.values(), aspectRetriever.getEntityRegistry())
                .isEmpty();
    final Map<Urn, Map<String, Aspect>> propertyAspects =
        aspectRetriever.getLatestAspectObjects(
            operationContext,
            entityStructuredPropertiesMap.values().stream()
                .flatMap(structuredProperties -> structuredProperties.getProperties().stream())
                .map(StructuredPropertyValueAssignment::getPropertyUrn)
                .collect(Collectors.toSet()),
            readDefinitions
                ? Set.of(STATUS_ASPECT_NAME, STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)
                : Set.of(STATUS_ASPECT_NAME));

    Map<Urn, Boolean> mutatedEntityStructuredPropertiesMap =
        new HashMap<>(
            StructuredPropertyUtils.filterSoftDelete(
                entityStructuredPropertiesMap, propertyAspects));
    if (readDefinitions) {
      final Map<Urn, StructuredPropertyDefinition> definitions =
          RetiredUrnValues.definitions(propertyAspects);
      entityStructuredPropertiesMap.forEach(
          (urn, structuredProperties) -> {
            if (RetiredUrnValues.remove(
                structuredProperties, definitions, aspectRetriever.getEntityRegistry())) {
              mutatedEntityStructuredPropertiesMap.put(urn, true);
            }
          });
    }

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
    if (remaining == null || remaining.isEmpty()) {
      throw new IllegalArgumentException(
          String.format(
              "Structured properties write rejected for %s: no valid property assignments remain"
                  + " after removing values for non-existent properties: %s",
              item.getUrn(), filtered.getSecond()));
    }

    item.getAspect(StructuredProperties.class).setProperties(filtered.getFirst().getProperties());
    return true;
  }
}
