package com.linkedin.metadata.models.annotation;

import com.linkedin.metadata.models.ModelValidationException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nonnull;
import lombok.AllArgsConstructor;
import lombok.Value;

/** Simple object representation of the @Relationship annotation metadata. */
@Value
@AllArgsConstructor
public class RelationshipAnnotation {

  public static final String ANNOTATION_NAME = "Relationship";
  private static final String NAME_FIELD = "name";
  private static final String ENTITY_TYPES_FIELD = "entityTypes";
  private static final String IS_UPSTREAM_FIELD = "isUpstream";
  private static final String IS_LINEAGE_FIELD = "isLineage";
  private static final String DELETE_WITH_DESTINATION_FIELD = "deleteWithDestination";
  private static final String CREATED_ON = "createdOn";
  private static final String CREATED_ACTOR = "createdActor";
  private static final String UPDATED_ON = "updatedOn";
  private static final String UPDATED_ACTOR = "updatedActor";
  private static final String PROPERTIES = "properties";

  private static final String VIA = "via";
  private static final String EXTENSIBLE_FIELD = "extensible";
  private static final String REQUIRES_ASPECTS_FIELD = "requiresAspects";

  String name;
  List<String> validDestinationTypes;
  boolean isUpstream;
  boolean isLineage;
  String createdOn;
  String createdActor;
  String updatedOn;
  String updatedActor;
  String properties;
  String via;

  /**
   * When the destination entity is hard-deleted, the source entity has no reason to exist and is
   * hard-deleted after it, instead of having this reference removed. Set it only on a required
   * field that names the source's single target.
   */
  boolean deleteWithDestination;

  /**
   * When true, a plugin registry may add entity types it defines to {@link #validDestinationTypes}.
   * Lineage relationships cannot be extensible.
   */
  boolean extensible;

  /**
   * Aspects the plugin entity must declare before it may be added as a destination. Empty when
   * {@link #extensible} is false.
   */
  List<String> requiresAspects;

  @Nonnull
  public static RelationshipAnnotation fromPegasusAnnotationObject(
      @Nonnull final Object annotationObj, @Nonnull final String context) {
    if (!Map.class.isAssignableFrom(annotationObj.getClass())) {
      throw new ModelValidationException(
          String.format(
              "Failed to validate @%s annotation declared at %s: Invalid value type provided (Expected Map)",
              ANNOTATION_NAME, context));
    }

    Map map = (Map) annotationObj;
    final Optional<String> name = AnnotationUtils.getField(map, NAME_FIELD, String.class);
    if (!name.isPresent()) {
      throw new ModelValidationException(
          String.format(
              "Failed to validate @%s annotation at %s: Invalid field '%s'. Expected type String",
              ANNOTATION_NAME, context, NAME_FIELD));
    }

    final Optional<List> entityTypesList =
        AnnotationUtils.getField(map, ENTITY_TYPES_FIELD, List.class);
    final List<String> entityTypes = new ArrayList<>();
    if (entityTypesList.isPresent()) {
      for (Object entityTypeObj : entityTypesList.get()) {
        if (!String.class.isAssignableFrom(entityTypeObj.getClass())) {
          throw new ModelValidationException(
              String.format(
                  "Failed to validate @%s annotation at %s: Invalid field '%s'. Expected type List<String>",
                  ANNOTATION_NAME, context, ENTITY_TYPES_FIELD));
        }
        entityTypes.add((String) entityTypeObj);
      }
    }

    final Optional<Boolean> isUpstream =
        AnnotationUtils.getField(map, IS_UPSTREAM_FIELD, Boolean.class);
    final Optional<Boolean> isLineage =
        AnnotationUtils.getField(map, IS_LINEAGE_FIELD, Boolean.class);
    final Optional<String> createdOn = AnnotationUtils.getField(map, CREATED_ON, String.class);
    final Optional<String> createdActor =
        AnnotationUtils.getField(map, CREATED_ACTOR, String.class);
    final Optional<String> updatedOn = AnnotationUtils.getField(map, UPDATED_ON, String.class);
    final Optional<String> updatedActor =
        AnnotationUtils.getField(map, UPDATED_ACTOR, String.class);
    final Optional<String> properties = AnnotationUtils.getField(map, PROPERTIES, String.class);
    final Optional<String> via = AnnotationUtils.getField(map, VIA, String.class);
    final Optional<Boolean> deleteWithDestination =
        AnnotationUtils.getField(map, DELETE_WITH_DESTINATION_FIELD, Boolean.class);
    final boolean extensible =
        AnnotationUtils.getField(map, EXTENSIBLE_FIELD, Boolean.class).orElse(false);
    final List<String> requiresAspects = readStringList(map, REQUIRES_ASPECTS_FIELD, context);
    final boolean lineage = isLineage.orElse(false);
    if (lineage && extensible) {
      throw new ModelValidationException(
          String.format(
              "Failed to validate @%s annotation at %s: lineage relationships cannot be extensible",
              ANNOTATION_NAME, context));
    }
    if (!extensible && !requiresAspects.isEmpty()) {
      throw new ModelValidationException(
          String.format(
              "Failed to validate @%s annotation at %s: '%s' requires '%s' to be true",
              ANNOTATION_NAME, context, REQUIRES_ASPECTS_FIELD, EXTENSIBLE_FIELD));
    }

    return new RelationshipAnnotation(
        name.get(),
        entityTypes,
        isUpstream.orElse(true),
        lineage,
        createdOn.orElse(null),
        createdActor.orElse(null),
        updatedOn.orElse(null),
        updatedActor.orElse(null),
        properties.orElse(null),
        via.orElse(null),
        deleteWithDestination.orElse(false),
        extensible,
        requiresAspects);
  }

  /**
   * Returns a copy that also accepts {@code entityType}. The existing destination types stay. When
   * {@code entityType} is already allowed, returns this annotation.
   */
  @Nonnull
  public RelationshipAnnotation withAdditionalDestinationType(@Nonnull final String entityType) {
    if (validDestinationTypes.contains(entityType)) {
      return this;
    }
    List<String> updated = new ArrayList<>(validDestinationTypes);
    updated.add(entityType);
    return new RelationshipAnnotation(
        name,
        List.copyOf(updated),
        isUpstream,
        isLineage,
        createdOn,
        createdActor,
        updatedOn,
        updatedActor,
        properties,
        via,
        deleteWithDestination,
        extensible,
        requiresAspects);
  }

  @Nonnull
  private static List<String> readStringList(
      @Nonnull final Map map, @Nonnull final String field, @Nonnull final String context) {
    if (!map.containsKey(field) || map.get(field) == null) {
      return List.of();
    }
    Object value = map.get(field);
    if (!(value instanceof List)) {
      throw new ModelValidationException(
          String.format(
              "Failed to validate @%s annotation at %s: Invalid field '%s'. Expected type List<String>",
              ANNOTATION_NAME, context, field));
    }
    List<String> result = new ArrayList<>();
    for (Object item : (List<?>) value) {
      if (!(item instanceof String) || ((String) item).isBlank()) {
        throw new ModelValidationException(
            String.format(
                "Failed to validate @%s annotation at %s: Invalid field '%s'. Expected type List<String>",
                ANNOTATION_NAME, context, field));
      }
      result.add((String) item);
    }
    return List.copyOf(result);
  }

  /**
   * Constructor for backwards compatibility
   *
   * @param name
   * @param entityTypes
   * @param isUpstream
   * @param isLineage
   * @param createdOn
   * @param createdActor
   * @param updatedOn
   * @param updatedActor
   * @param properties
   */
  public RelationshipAnnotation(
      String name,
      List<String> validDestinationTypes,
      boolean isUpstream,
      boolean isLineage,
      String createdOn,
      String createdActor,
      String updatedOn,
      String updatedActor,
      String properties) {
    this(
        name,
        validDestinationTypes,
        isUpstream,
        isLineage,
        createdOn,
        createdActor,
        updatedOn,
        updatedActor,
        properties,
        null,
        false);
  }

  public RelationshipAnnotation(
      String name,
      List<String> validDestinationTypes,
      boolean isUpstream,
      boolean isLineage,
      String createdOn,
      String createdActor,
      String updatedOn,
      String updatedActor,
      String properties,
      String via) {
    this(
        name,
        validDestinationTypes,
        isUpstream,
        isLineage,
        createdOn,
        createdActor,
        updatedOn,
        updatedActor,
        properties,
        via,
        false);
  }

  public RelationshipAnnotation(
      String name,
      List<String> validDestinationTypes,
      boolean isUpstream,
      boolean isLineage,
      String createdOn,
      String createdActor,
      String updatedOn,
      String updatedActor,
      String properties,
      String via,
      boolean deleteWithDestination) {
    this(
        name,
        validDestinationTypes,
        isUpstream,
        isLineage,
        createdOn,
        createdActor,
        updatedOn,
        updatedActor,
        properties,
        via,
        deleteWithDestination,
        false,
        List.of());
  }
}
