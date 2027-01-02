package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.structuredproperties.util.RetiredUrnValues;
import com.linkedin.metadata.utils.RetiredReferences;
import com.linkedin.metadata.utils.UnknownEntityUrnStripper;
import com.linkedin.structured.StructuredProperties;
import com.linkedin.structured.StructuredPropertyDefinition;
import java.util.Collection;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;

/**
 * Rejects a write that adds, in any urn field, a urn of an entity type the registry retired, or a
 * urn nesting one in its key. A urn the stored aspect already holds can be kept, wherever the write
 * puts it, and removed. Compared at pre-commit with the stored aspect, so a patch is checked as
 * applied.
 *
 * <p>The values of urn-typed structured properties are checked the same way. A property value is a
 * string or a number, so the property definitions, read once per batch, say which values are urns:
 * see {@link RetiredUrnValues}.
 *
 * <p>Only urns of retired types are checked here; the urn validation of the write, and the
 * structured property validation, decide every other urn. Nothing is done while the registry
 * retired no entity type.
 */
@Setter
@Getter
@Accessors(chain = true)
public class RetiredEntityReferenceValidator extends AspectPayloadValidator {
  @Nonnull private AspectPluginConfig config;

  @Override
  protected Stream<AspectValidationException> validateProposedAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.empty();
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    final AspectRetriever aspectRetriever = retrieverContext.getAspectRetriever();
    final EntityRegistry registry = aspectRetriever.getEntityRegistry();
    final RetiredNames retiredNames = registry.getRetiredNames();
    if (changeMCPs.isEmpty() || retiredNames.getEntities().isEmpty()) {
      return Stream.empty();
    }
    final Map<Urn, StructuredPropertyDefinition> definitions =
        propertyDefinitions(operationContext, changeMCPs, aspectRetriever);
    return changeMCPs.stream()
        .map(item -> addedReferences(item, registry, definitions))
        .filter(Objects::nonNull);
  }

  /**
   * The definitions of the structured properties whose values, written or stored, may reference a
   * retired type, read in one call.
   */
  @Nonnull
  private static Map<Urn, StructuredPropertyDefinition> propertyDefinitions(
      @Nonnull final OperationFingerprint operationContext,
      @Nonnull final Collection<ChangeMCP> changeMCPs,
      @Nonnull final AspectRetriever aspectRetriever) {
    final Set<Urn> properties =
        RetiredUrnValues.candidateProperties(
            changeMCPs.stream()
                .filter(item -> STRUCTURED_PROPERTIES_ASPECT_NAME.equals(item.getAspectName()))
                .flatMap(
                    item -> Stream.of(item.getRecordTemplate(), item.getPreviousRecordTemplate()))
                .filter(Objects::nonNull)
                .map(aspect -> new StructuredProperties(aspect.data()))
                .toList(),
            aspectRetriever.getEntityRegistry());
    if (properties.isEmpty()) {
      return Map.of();
    }
    return RetiredUrnValues.definitions(
        aspectRetriever.getLatestAspectObjects(
            operationContext, properties, Set.of(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)));
  }

  @Nullable
  private static AspectValidationException addedReferences(
      @Nonnull final ChangeMCP item,
      @Nonnull final EntityRegistry registry,
      @Nonnull final Map<Urn, StructuredPropertyDefinition> definitions) {
    if (!mayReference(item)) {
      return null;
    }
    final Set<String> added =
        new TreeSet<>(references(item, item.getRecordTemplate(), registry, definitions));
    if (added.isEmpty()) {
      return null;
    }
    added.removeAll(references(item, item.getPreviousRecordTemplate(), registry, definitions));
    if (added.isEmpty()) {
      return null;
    }
    return AspectValidationException.forItem(
        item,
        String.format(
            "Aspect %s adds references to retired entity types: %s. A write can keep or remove a"
                + " reference the stored aspect holds, not add one.",
            item.getAspectName(), added));
  }

  /**
   * False when neither version of the aspect can hold a reference to a retired type, so the walks
   * can be skipped: this validator runs on every write once a type is retired. The urn walk finds
   * nothing below a schema without a urn typeref ({@link UnknownEntityUrnStripper#holdsUrn}, cached
   * per schema), and only structured property values are read as urns from plain strings.
   */
  private static boolean mayReference(@Nonnull final ChangeMCP item) {
    if (STRUCTURED_PROPERTIES_ASPECT_NAME.equals(item.getAspectName())) {
      return true;
    }
    return holdsUrn(item.getRecordTemplate()) || holdsUrn(item.getPreviousRecordTemplate());
  }

  private static boolean holdsUrn(@Nullable final RecordTemplate aspect) {
    return aspect != null && UnknownEntityUrnStripper.holdsUrn(aspect.schema());
  }

  /** The references to retired types in {@code aspect}, a version of the item's aspect. */
  @Nonnull
  private static Set<String> references(
      @Nonnull final ChangeMCP item,
      @Nullable final RecordTemplate aspect,
      @Nonnull final EntityRegistry registry,
      @Nonnull final Map<Urn, StructuredPropertyDefinition> definitions) {
    final Set<String> references = RetiredReferences.inUrnFields(aspect, registry);
    if (aspect == null
        || definitions.isEmpty()
        || !STRUCTURED_PROPERTIES_ASPECT_NAME.equals(item.getAspectName())) {
      return references;
    }
    final Set<String> all = new HashSet<>(references);
    all.addAll(RetiredUrnValues.in(new StructuredProperties(aspect.data()), definitions, registry));
    return all;
  }
}
