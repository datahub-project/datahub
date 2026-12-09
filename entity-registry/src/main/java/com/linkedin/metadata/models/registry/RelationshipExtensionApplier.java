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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nonnull;
import lombok.Value;

/**
 * Applies plugin {@code extendsRelationships} declarations onto extensible {@code @Relationship}
 * fields across every entity that carries the aspect. Does not mutate the maps it is given. A
 * failure leaves the caller free to keep the previous registry.
 */
final class RelationshipExtensionApplier {

  @Value
  static class Result {
    static final Result EMPTY = new Result(Map.of(), Map.of());

    @Nonnull Map<String, EntitySpec> entities;
    @Nonnull Map<String, AspectSpec> aspects;
  }

  private RelationshipExtensionApplier() {}

  @Nonnull
  static Result apply(
      @Nonnull final List<DeclaredRelationshipExtension> extensions,
      @Nonnull final Map<String, EntitySpec> baseEntities,
      @Nonnull final Map<String, EntitySpec> pendingEntities,
      @Nonnull final Set<String> coreEntityNames)
      throws EntityRegistryException {
    if (extensions.isEmpty()) {
      return Result.EMPTY;
    }
    Map<String, EntitySpec> rewrittenEntities = new HashMap<>();
    Map<String, AspectSpec> rewrittenAspects = new HashMap<>();
    Set<String> allEntityKeys = new LinkedHashSet<>(baseEntities.keySet());
    allEntityKeys.addAll(pendingEntities.keySet());

    for (DeclaredRelationshipExtension extension : extensions) {
      String pluginKey = extension.getEntityName().toLowerCase(Locale.ROOT);
      if (coreEntityNames.contains(pluginKey)) {
        throw new RelationshipExtensionException(
            "Relationship extensions can only add entity types defined by the plugin. '"
                + extension.getEntityName()
                + "' is a core entity type");
      }
      EntitySpec pluginSpec = pendingEntities.get(pluginKey);
      if (pluginSpec == null) {
        throw new RelationshipExtensionException(
            "Relationship extension for '"
                + extension.getEntityName()
                + "' is not an entity defined by the plugin registry");
      }

      List<Map.Entry<String, EntitySpec>> carriers = new ArrayList<>();
      for (String key : allEntityKeys) {
        EntitySpec entity = currentSpec(key, rewrittenEntities, pendingEntities, baseEntities);
        if (entity != null && entity.getAspectSpec(extension.getAspect()) != null) {
          carriers.add(Map.entry(key, entity));
        }
      }
      if (carriers.isEmpty()) {
        throw new RelationshipExtensionException(
            "Cannot extend a relationship on unknown aspect '" + extension.getAspect() + "'");
      }

      AspectSpec aspectSpec = carriers.get(0).getValue().getAspectSpec(extension.getAspect());
      String expectedPath = DeclaredRelationshipExtension.normalizePath(extension.getPath());
      RelationshipFieldSpec fieldSpec = findRelationshipField(aspectSpec, expectedPath);
      if (fieldSpec.isLineageRelationship()) {
        throw new RelationshipExtensionException(
            "Lineage relationship '"
                + fieldSpec.getRelationshipName()
                + "' at "
                + expectedPath
                + " on "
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
                + aspectSpec.getName()
                + " is not extensible");
      }
      for (String requiredAspect : fieldSpec.getRelationshipAnnotation().getRequiresAspects()) {
        if (!Boolean.TRUE.equals(pluginSpec.hasAspect(requiredAspect))) {
          throw new RelationshipExtensionException(
              "Entity '"
                  + pluginSpec.getName()
                  + "' cannot extend "
                  + aspectSpec.getName()
                  + " "
                  + expectedPath
                  + " without aspect '"
                  + requiredAspect
                  + "'");
        }
      }

      RelationshipAnnotation updated =
          fieldSpec.getRelationshipAnnotation().withAdditionalDestinationType(pluginSpec.getName());
      if (updated == fieldSpec.getRelationshipAnnotation()) {
        continue;
      }
      RelationshipFieldSpec newField =
          new RelationshipFieldSpec(fieldSpec.getPath(), updated, fieldSpec.getPegasusSchema());
      AspectSpec newAspect = aspectSpec.withRelationshipField(newField);

      for (Map.Entry<String, EntitySpec> carrier : carriers) {
        EntitySpec newCarrier = replaceAspect(carrier.getValue(), newAspect);
        try {
          RelationshipEdgeUniquenessValidator.validate(newCarrier);
        } catch (ModelValidationException e) {
          throw new RelationshipEdgeUniquenessException(e.getMessage());
        }
        rewrittenEntities.put(carrier.getKey(), newCarrier);
      }
      rewrittenAspects.put(newAspect.getName(), newAspect);
    }
    return new Result(rewrittenEntities, rewrittenAspects);
  }

  private static EntitySpec currentSpec(
      @Nonnull final String key,
      @Nonnull final Map<String, EntitySpec> rewritten,
      @Nonnull final Map<String, EntitySpec> pending,
      @Nonnull final Map<String, EntitySpec> base) {
    EntitySpec spec = rewritten.get(key);
    if (spec != null) {
      return spec;
    }
    spec = pending.get(key);
    if (spec != null) {
      return spec;
    }
    return base.get(key);
  }

  @Nonnull
  private static RelationshipFieldSpec findRelationshipField(
      @Nonnull final AspectSpec aspectSpec, @Nonnull final String expectedPath)
      throws RelationshipExtensionException {
    List<String> knownPaths = new ArrayList<>();
    for (RelationshipFieldSpec candidate : aspectSpec.getRelationshipFieldSpecs()) {
      String candidatePath =
          DeclaredRelationshipExtension.normalizePath(candidate.getPath().toString());
      knownPaths.add(candidatePath);
      if (candidatePath.equals(expectedPath)) {
        return candidate;
      }
    }
    throw new RelationshipExtensionException(
        "Aspect '"
            + aspectSpec.getName()
            + "' has no @Relationship at '"
            + expectedPath
            + "'. Known paths: "
            + knownPaths);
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
