package com.linkedin.metadata.models.registry;

import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.RelationshipFieldSpec;
import com.linkedin.metadata.models.UrnValidationFieldSpec;
import com.linkedin.metadata.models.annotation.RelationshipAnnotation;
import com.linkedin.metadata.models.annotation.UrnValidationAnnotation;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.TreeSet;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Builds an aspect spec whose URN field accepts more entity types, for a {@link
 * com.linkedin.metadata.models.registry.config.FieldExtension}. Everything that reads a field's
 * accepted types reads them from the spec: write validation ({@code @UrnValidation} and the
 * relationship destination check), graph edges, delete clean-up and consistency checks.
 */
final class FieldExtensions {

  private FieldExtensions() {}

  /**
   * The spec with {@code entityTypes} added to the destinations of the {@code @Relationship} and
   * the entity types of the {@code @UrnValidation} at {@code path}. A list that is empty (any type)
   * stays empty.
   *
   * @throws EntityRegistryException when the aspect has neither annotation at {@code path}
   */
  @Nonnull
  static AspectSpec extend(
      @Nonnull AspectSpec spec, @Nonnull String path, @Nonnull List<String> entityTypes)
      throws EntityRegistryException {
    final RelationshipFieldSpec relationship = spec.getRelationshipFieldSpecMap().get(path);
    final UrnValidationFieldSpec urnValidation = spec.getUrnValidationFieldSpecMap().get(path);
    if (relationship == null && urnValidation == null) {
      final TreeSet<String> paths = new TreeSet<>(spec.getRelationshipFieldSpecMap().keySet());
      paths.addAll(spec.getUrnValidationFieldSpecMap().keySet());
      throw new EntityRegistryException(
          String.format(
              "Aspect %s has no field with @Relationship or @UrnValidation at path %s; such"
                  + " fields: %s",
              spec.getName(), path, paths));
    }
    final List<RelationshipFieldSpec> relationships = new ArrayList<>();
    for (RelationshipFieldSpec field : spec.getRelationshipFieldSpecs()) {
      relationships.add(field == relationship ? widen(field, entityTypes) : field);
    }
    final List<UrnValidationFieldSpec> urnValidations = new ArrayList<>();
    for (UrnValidationFieldSpec field : spec.getUrnValidationFieldSpecMap().values()) {
      urnValidations.add(field == urnValidation ? widen(field, entityTypes) : field);
    }
    final AspectSpec extended =
        new AspectSpec(
            spec.getAspectAnnotation(),
            spec.getSearchableFieldSpecs(),
            spec.getSearchScoreFieldSpecs(),
            relationships,
            spec.getTimeseriesFieldSpecs(),
            spec.getTimeseriesFieldCollectionSpecs(),
            spec.getSearchableRefFieldSpecs(),
            urnValidations,
            spec.getPegasusSchema(),
            spec.getDataTemplateClass());
    extended.setRegistryName(spec.getRegistryName());
    extended.setRegistryVersion(spec.getRegistryVersion());
    return extended;
  }

  private static RelationshipFieldSpec widen(
      @Nonnull RelationshipFieldSpec field, @Nonnull List<String> entityTypes) {
    final RelationshipAnnotation a = field.getRelationshipAnnotation();
    return new RelationshipFieldSpec(
        field.getPath(),
        new RelationshipAnnotation(
            a.getName(),
            union(a.getValidDestinationTypes(), entityTypes),
            a.isUpstream(),
            a.isLineage(),
            a.getCreatedOn(),
            a.getCreatedActor(),
            a.getUpdatedOn(),
            a.getUpdatedActor(),
            a.getProperties(),
            a.getVia(),
            a.isDeleteWithDestination()),
        field.getPegasusSchema());
  }

  private static UrnValidationFieldSpec widen(
      @Nonnull UrnValidationFieldSpec field, @Nonnull List<String> entityTypes) {
    final UrnValidationAnnotation a = field.getUrnValidationAnnotation();
    return new UrnValidationFieldSpec(
        field.getPath(),
        new UrnValidationAnnotation(
            a.isExist(), a.isStrict(), union(a.getEntityTypes(), entityTypes)),
        field.getPegasusSchema());
  }

  /** {@code declared} followed by the added types it lacks; empty (any type) stays empty. */
  private static List<String> union(@Nullable List<String> declared, List<String> added) {
    if (declared == null || declared.isEmpty()) {
      return declared;
    }
    final LinkedHashSet<String> types = new LinkedHashSet<>(declared);
    types.addAll(added);
    return List.copyOf(types);
  }
}
