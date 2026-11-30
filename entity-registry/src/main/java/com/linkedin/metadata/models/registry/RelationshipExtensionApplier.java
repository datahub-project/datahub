package com.linkedin.metadata.models.registry;

import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.ConfigEntitySpec;
import com.linkedin.metadata.models.DefaultEntitySpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.ModelValidationException;
import com.linkedin.metadata.models.PartialEntitySpec;
import com.linkedin.metadata.models.RelationshipEdgeUniquenessValidator;
import com.linkedin.metadata.models.RelationshipFieldSpec;
import com.linkedin.metadata.models.annotation.RelationshipAnnotation;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;

/**
 * Applies plugin {@code extendsRelationships} declarations onto extensible {@code @Relationship}
 * fields. Does not mutate the maps it is given. A failure leaves the caller free to keep the
 * previous registry.
 */
final class RelationshipExtensionApplier {

  private RelationshipExtensionApplier() {}

  @Nonnull
  static Map<String, EntitySpec> apply(
      @Nonnull final List<DeclaredRelationshipExtension> extensions,
      @Nonnull final Map<String, EntitySpec> baseEntities,
      @Nonnull final Map<String, EntitySpec> pendingEntities,
      @Nonnull final Set<String> coreEntityNames)
      throws EntityRegistryException {
    if (extensions.isEmpty()) {
      return Map.of();
    }
    Map<String, EntitySpec> rewritten = new HashMap<>();
    for (DeclaredRelationshipExtension extension : extensions) {
      String sourceKey = extension.getSourceEntity().toLowerCase(Locale.ROOT);
      if (coreEntityNames.contains(sourceKey)) {
        throw new RelationshipExtensionException(
            "Relationship extensions can only add entity types defined by the plugin. '"
                + extension.getSourceEntity()
                + "' is a core entity type");
      }
      EntitySpec sourceSpec = pendingEntities.get(sourceKey);
      if (sourceSpec == null) {
        throw new RelationshipExtensionException(
            "Relationship extension for '"
                + extension.getSourceEntity()
                + "' is not an entity defined by the plugin registry");
      }

      String targetKey = extension.getTargetEntity().toLowerCase(Locale.ROOT);
      EntitySpec target = rewritten.get(targetKey);
      if (target == null) {
        target = pendingEntities.get(targetKey);
      }
      if (target == null) {
        target = baseEntities.get(targetKey);
      }
      if (target == null) {
        throw new RelationshipExtensionException(
            "Cannot extend a relationship on unknown entity '" + extension.getTargetEntity() + "'");
      }

      AspectSpec aspectSpec = target.getAspectSpec(extension.getAspect());
      if (aspectSpec == null) {
        throw new RelationshipExtensionException(
            "Entity '" + target.getName() + "' has no aspect '" + extension.getAspect() + "'");
      }

      String expectedPath = DeclaredRelationshipExtension.normalizePath(extension.getPath());
      RelationshipFieldSpec fieldSpec = null;
      List<String> knownPaths = new ArrayList<>();
      for (RelationshipFieldSpec candidate : aspectSpec.getRelationshipFieldSpecs()) {
        String candidatePath =
            DeclaredRelationshipExtension.normalizePath(candidate.getPath().toString());
        knownPaths.add(candidatePath);
        if (candidatePath.equals(expectedPath)) {
          fieldSpec = candidate;
          break;
        }
      }
      if (fieldSpec == null) {
        throw new RelationshipExtensionException(
            "Aspect '"
                + aspectSpec.getName()
                + "' has no @Relationship at '"
                + expectedPath
                + "'. Known paths: "
                + knownPaths);
      }
      if (fieldSpec.isLineageRelationship()) {
        throw new RelationshipExtensionException(
            "Lineage relationship '"
                + fieldSpec.getRelationshipName()
                + "' at "
                + expectedPath
                + " on "
                + target.getName()
                + "."
                + aspectSpec.getName()
                + " cannot be extended");
      }
      if (!fieldSpec.getRelationshipAnnotation().isExtensible()) {
        throw new RelationshipExtensionException(
            "Relationship '"
                + fieldSpec.getRelationshipName()
                + "' at "
                + expectedPath
                + " on "
                + target.getName()
                + "."
                + aspectSpec.getName()
                + " is not extensible");
      }
      for (String requiredAspect : fieldSpec.getRelationshipAnnotation().getRequiresAspects()) {
        if (!Boolean.TRUE.equals(sourceSpec.hasAspect(requiredAspect))) {
          throw new RelationshipExtensionException(
              "Entity '"
                  + sourceSpec.getName()
                  + "' cannot extend "
                  + target.getName()
                  + "."
                  + aspectSpec.getName()
                  + " "
                  + expectedPath
                  + " without aspect '"
                  + requiredAspect
                  + "'");
        }
      }

      RelationshipAnnotation updated =
          fieldSpec.getRelationshipAnnotation().withAdditionalDestinationType(sourceSpec.getName());
      if (updated == fieldSpec.getRelationshipAnnotation()) {
        continue;
      }
      RelationshipFieldSpec newField =
          new RelationshipFieldSpec(fieldSpec.getPath(), updated, fieldSpec.getPegasusSchema());
      AspectSpec newAspect = aspectSpec.withRelationshipField(newField);
      EntitySpec newTarget = replaceAspect(target, newAspect);
      try {
        RelationshipEdgeUniquenessValidator.validate(newTarget);
      } catch (ModelValidationException e) {
        throw new RelationshipEdgeUniquenessException(e.getMessage());
      }
      rewritten.put(targetKey, newTarget);
    }
    return rewritten;
  }

  @Nonnull
  private static EntitySpec replaceAspect(
      @Nonnull final EntitySpec existing, @Nonnull final AspectSpec replacement) {
    Map<String, AspectSpec> aspects = new LinkedHashMap<>();
    for (AspectSpec aspectSpec : existing.getAspectSpecs()) {
      if (aspectSpec.getName().equals(replacement.getName())) {
        aspects.put(replacement.getName(), replacement);
      } else {
        aspects.put(aspectSpec.getName(), aspectSpec);
      }
    }
    if (!aspects.containsKey(replacement.getName())) {
      throw new IllegalArgumentException(
          "Aspect " + replacement.getName() + " is not on entity " + existing.getName());
    }
    if (existing instanceof ConfigEntitySpec) {
      return new ConfigEntitySpec(
          existing.getName(),
          existing.getKeyAspectName(),
          aspects.values(),
          existing.getSearchGroup(),
          existing.isViewUnrestricted());
    }
    if (existing instanceof DefaultEntitySpec) {
      return new DefaultEntitySpec(
          aspects.values(),
          existing.getEntityAnnotation(),
          existing.getSnapshotSchema(),
          existing.getAspectTyperefSchema());
    }
    return new PartialEntitySpec(aspects.values(), existing.getEntityAnnotation());
  }
}
