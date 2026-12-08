package com.linkedin.metadata.models.registry;

import com.linkedin.data.schema.compatibility.CompatibilityChecker;
import com.linkedin.data.schema.compatibility.CompatibilityOptions;
import com.linkedin.data.schema.compatibility.CompatibilityResult;
import com.linkedin.metadata.aspect.patch.template.AspectTemplateEngine;
import com.linkedin.metadata.aspect.plugins.PluginFactory;
import com.linkedin.metadata.aspect.plugins.config.PluginConfiguration;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.ConfigEntitySpec;
import com.linkedin.metadata.models.DefaultEntitySpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.EventSpec;
import com.linkedin.metadata.models.ModelValidationException;
import com.linkedin.metadata.models.PartialEntitySpec;
import com.linkedin.metadata.models.RelationshipEdgeUniquenessValidator;
import com.linkedin.metadata.models.annotation.EntityAnnotation;
import com.linkedin.metadata.models.annotation.SearchableAnnotationValidator;
import com.linkedin.metadata.models.registry.config.FieldExtension;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;

/** Combines results from two entity registries, where the second takes precedence */
@Slf4j
public class MergedEntityRegistry implements EntityRegistry {

  private final Map<String, EntitySpec> entityNameToSpec;
  private final Map<String, EventSpec> eventNameToSpec;
  private final AspectTemplateEngine _aspectTemplateEngine;
  private final Map<String, AspectSpec> _aspectNameToSpec;

  @Getter @Nonnull private PluginFactory pluginFactory;

  @Getter @Nullable
  private BiFunction<PluginConfiguration, List<ClassLoader>, PluginFactory> pluginFactoryProvider;

  public MergedEntityRegistry(EntityRegistry baseEntityRegistry) {
    // baseEntityRegistry.get*Specs() can return immutable Collections.emptyMap() which fails
    // when this class attempts .put* operations on it.
    entityNameToSpec =
        baseEntityRegistry.getEntitySpecs() != null
            ? new HashMap<>(baseEntityRegistry.getEntitySpecs())
            : new HashMap<>();
    eventNameToSpec =
        baseEntityRegistry.getEventSpecs() != null
            ? new HashMap<>(baseEntityRegistry.getEventSpecs())
            : new HashMap<>();
    baseEntityRegistry.getAspectTemplateEngine();
    _aspectTemplateEngine = baseEntityRegistry.getAspectTemplateEngine();
    _aspectNameToSpec = baseEntityRegistry.getAspectSpecs();
    if (baseEntityRegistry instanceof ConfigEntityRegistry) {
      this.pluginFactory = ((ConfigEntityRegistry) baseEntityRegistry).getPluginFactory();
    } else if (baseEntityRegistry instanceof PatchEntityRegistry) {
      this.pluginFactory = ((PatchEntityRegistry) baseEntityRegistry).getPluginFactory();
    } else {
      this.pluginFactory = PluginFactory.empty();
    }
    this.pluginFactoryProvider = baseEntityRegistry.getPluginFactoryProvider();
  }

  private void validateEntitySpec(EntitySpec entitySpec, final ValidationResult validationResult) {
    if (entitySpec.getKeyAspectSpec() == null) {
      validationResult.setValid(false);
      validationResult
          .getValidationFailures()
          .add(String.format("Key aspect is missing in entity %s", entitySpec.getName()));
    }
  }

  public MergedEntityRegistry apply(EntityRegistry patchEntityRegistry)
      throws EntityRegistryException {

    ValidationResult validationResult = validatePatch(patchEntityRegistry);
    if (!validationResult.isValid()) {
      throw new EntityRegistryException(
          String.format(
              "Failed to validate new registry with %s",
              validationResult.validationFailures.stream().collect(Collectors.joining("\n"))));
    }

    // Compute entity merges first and validate relationship uniqueness before mutating
    // the live maps, so a uniqueness failure leaves the registry unchanged.
    Map<String, EntitySpec> pendingEntitySpecs = new HashMap<>();
    for (Map.Entry<String, EntitySpec> e2Entry : patchEntityRegistry.getEntitySpecs().entrySet()) {
      EntitySpec candidate;
      if (entityNameToSpec.containsKey(e2Entry.getKey())) {
        candidate =
            mergeEntitySpecs(
                entityNameToSpec.get(e2Entry.getKey()),
                e2Entry.getValue(),
                patchEntityRegistry instanceof PatchEntityRegistry);
      } else {
        candidate = e2Entry.getValue();
      }
      try {
        RelationshipEdgeUniquenessValidator.validate(candidate);
      } catch (ModelValidationException e) {
        throw new RelationshipEdgeUniquenessException(e.getMessage());
      }
      pendingEntitySpecs.put(e2Entry.getKey(), candidate);
    }

    Map<String, EntitySpec> mergedEntitySpecs = new HashMap<>(entityNameToSpec);
    mergedEntitySpecs.putAll(pendingEntitySpecs);

    Map<String, AspectSpec> mergedAspectSpecs = new HashMap<>(_aspectNameToSpec);
    mergedAspectSpecs.putAll(patchEntityRegistry.getAspectSpecs());
    applyFieldExtensions(
        patchEntityRegistry.getFieldExtensions(),
        mergedEntitySpecs,
        mergedAspectSpecs,
        pendingEntitySpecs);
    SearchableAnnotationValidator.validateSharedLabels(mergedEntitySpecs.values());

    // Merge Aspect Specs
    // (Fixed issue where custom defined aspects are not included in the API specification.)
    //
    _aspectNameToSpec.putAll(mergedAspectSpecs);

    entityNameToSpec.putAll(pendingEntitySpecs);

    // Merge Event Specs
    if (!patchEntityRegistry.getEventSpecs().isEmpty()) {
      eventNameToSpec.putAll(patchEntityRegistry.getEventSpecs());
    }

    // Merge Plugins
    this.pluginFactory =
        PluginFactory.merge(
            this.pluginFactory, patchEntityRegistry.getPluginFactory(), this.pluginFactoryProvider);

    return this;
  }

  /**
   * Adds each extension's entity types to the URN field it names, in every entity spec that carries
   * the aspect and in the aspect map. The specs it changes are added to {@code pendingEntitySpecs}
   * and checked for relationship uniqueness; nothing is applied to this registry here, so a failure
   * leaves it unchanged. Types only ever accumulate, so applying a registry again changes nothing.
   */
  private static void applyFieldExtensions(
      @Nonnull List<FieldExtension> extensions,
      @Nonnull Map<String, EntitySpec> mergedEntitySpecs,
      @Nonnull Map<String, AspectSpec> mergedAspectSpecs,
      @Nonnull Map<String, EntitySpec> pendingEntitySpecs)
      throws EntityRegistryException {
    for (FieldExtension extension : extensions) {
      if (extension.getAspect() == null
          || extension.getPath() == null
          || extension.getEntityTypes() == null
          || extension.getEntityTypes().isEmpty()) {
        throw new EntityRegistryException(
            String.format(
                "Field extension %s needs an aspect, a path and at least one entity type",
                extension));
      }
      // Each type as the registry names it, since URN validation compares names exactly.
      List<String> entityTypes = new ArrayList<>();
      for (String entityType : extension.getEntityTypes()) {
        EntitySpec target = mergedEntitySpecs.get(entityType.toLowerCase());
        if (target == null) {
          throw new EntityRegistryException(
              String.format(
                  "Field extension of %s %s names entity type %s, which is not in the registry",
                  extension.getAspect(), extension.getPath(), entityType));
        }
        entityTypes.add(target.getName());
      }

      // The same spec instance is usually shared by every entity carrying the aspect.
      Map<AspectSpec, AspectSpec> extended = new IdentityHashMap<>();
      for (Map.Entry<String, EntitySpec> entry : List.copyOf(mergedEntitySpecs.entrySet())) {
        AspectSpec aspectSpec = entry.getValue().getAspectSpecMap().get(extension.getAspect());
        if (aspectSpec == null) {
          continue;
        }
        if (!extended.containsKey(aspectSpec)) {
          extended.put(
              aspectSpec, FieldExtensions.extend(aspectSpec, extension.getPath(), entityTypes));
        }
        EntitySpec candidate =
            withAspectSpec(entry.getValue(), extended.get(aspectSpec), extension.getAspect());
        try {
          RelationshipEdgeUniquenessValidator.validate(candidate);
        } catch (ModelValidationException e) {
          throw new RelationshipEdgeUniquenessException(e.getMessage());
        }
        mergedEntitySpecs.put(entry.getKey(), candidate);
        pendingEntitySpecs.put(entry.getKey(), candidate);
      }
      if (extended.isEmpty()) {
        throw new EntityRegistryException(
            String.format(
                "Field extension names aspect %s, which no entity in the registry has",
                extension.getAspect()));
      }
      AspectSpec registered = mergedAspectSpecs.get(extension.getAspect());
      if (registered != null) {
        mergedAspectSpecs.put(
            extension.getAspect(),
            extended.containsKey(registered)
                ? extended.get(registered)
                : FieldExtensions.extend(registered, extension.getPath(), entityTypes));
      }
    }
  }

  /** {@code entitySpec} with {@code aspectSpec} in place of its aspect of that name. */
  private static EntitySpec withAspectSpec(
      @Nonnull EntitySpec entitySpec, @Nonnull AspectSpec aspectSpec, @Nonnull String aspectName) {
    Map<String, AspectSpec> aspectSpecMap = new HashMap<>(entitySpec.getAspectSpecMap());
    aspectSpecMap.put(aspectName, aspectSpec);
    if (entitySpec instanceof ConfigEntitySpec) {
      return new ConfigEntitySpec(
          entitySpec.getName(),
          entitySpec.getKeyAspectName(),
          aspectSpecMap.values(),
          entitySpec.getSearchGroup(),
          entitySpec.isViewUnrestricted());
    }
    if (entitySpec instanceof DefaultEntitySpec) {
      return new DefaultEntitySpec(
          aspectSpecMap.values(),
          entitySpec.getEntityAnnotation(),
          entitySpec.getSnapshotSchema(),
          entitySpec.getAspectTyperefSchema());
    }
    return new PartialEntitySpec(aspectSpecMap.values(), entitySpec.getEntityAnnotation());
  }

  private ValidationResult validatePatch(EntityRegistry patchEntityRegistry) {
    ValidationResult validationResult = new ValidationResult();
    for (Map.Entry<String, EntitySpec> e2Entry : patchEntityRegistry.getEntitySpecs().entrySet()) {
      checkMergeable(
          entityNameToSpec.getOrDefault(e2Entry.getKey(), null),
          e2Entry.getValue(),
          validationResult);
    }
    return validationResult;
  }

  private void checkMergeable(
      EntitySpec existingEntitySpec,
      EntitySpec newEntitySpec,
      final ValidationResult validationResult) {
    if (existingEntitySpec != null) {
      // Check for searchGroup conflicts
      validateSearchGroupCompatibility(existingEntitySpec, newEntitySpec, validationResult);

      existingEntitySpec
          .getAspectSpecMap()
          .forEach(
              (key, value) -> {
                if (newEntitySpec.hasAspect(key)) {
                  CompatibilityResult result =
                      CompatibilityChecker.checkCompatibility(
                          value.getPegasusSchema(),
                          newEntitySpec.getAspectSpec(key).getPegasusSchema(),
                          new CompatibilityOptions());
                  if (result.isError()) {
                    log.error(
                        "{} schema is not compatible with previous schema due to {}",
                        key,
                        result.getMessages());
                    // we want to continue processing all aspects to collect all failures
                    validationResult.setValid(false);
                    validationResult
                        .getValidationFailures()
                        .add(
                            String.format(
                                "%s schema is not compatible with previous schema due to %s",
                                key, result.getMessages()));
                  } else {
                    log.info(
                        "{} schema is compatible with previous schema due to {}",
                        key,
                        result.getMessages());
                  }
                }
              });
    } else {
      validateEntitySpec(newEntitySpec, validationResult);
    }
  }

  /**
   * Validates that searchGroup values are compatible between existing and new entity specs. Unset
   * groups are overridable. Two explicit different groups are incompatible.
   */
  private void validateSearchGroupCompatibility(
      EntitySpec existingEntitySpec, EntitySpec newEntitySpec, ValidationResult validationResult) {

    String existingSearchGroup = existingEntitySpec.getSearchGroup();
    String newSearchGroup = newEntitySpec.getSearchGroup();

    if (Objects.equals(existingSearchGroup, newSearchGroup)) {
      return;
    }

    // Unset (entity-named) is compatible with an explicit group from the other registry.
    if (EntityAnnotation.isSearchGroupUnset(existingSearchGroup)
        || EntityAnnotation.isSearchGroupUnset(newSearchGroup)) {
      return;
    }

    // If both have explicit different searchGroups, it's incompatible
    validationResult.setValid(false);
    validationResult
        .getValidationFailures()
        .add(
            String.format(
                "Entity '%s' has conflicting searchGroup values: existing registry has '%s', "
                    + "new registry has '%s'. Only one searchGroup can be defined per entity across all registries.",
                existingEntitySpec.getName(), existingSearchGroup, newSearchGroup));
  }

  private EntitySpec mergeEntitySpecs(
      EntitySpec existingEntitySpec, EntitySpec newEntitySpec, boolean fromModelPlugin) {
    Map<String, AspectSpec> aspectSpecMap = new HashMap<>(existingEntitySpec.getAspectSpecMap());
    aspectSpecMap.putAll(newEntitySpec.getAspectSpecMap());

    // Handle searchGroup merging logic:
    // 1. If only one registry defines searchGroup, use that one
    // 2. If both define searchGroup and they're the same, use either
    // 3. If both define searchGroup and they're different, this is an error (should be caught in
    // validation)
    String mergedSearchGroup = determineSearchGroup(existingEntitySpec, newEntitySpec);
    // viewUnrestricted: true if either side marks the entity unrestricted. A model plugin cannot
    // lift view-based access control from an entity it only extends; the base value wins.
    boolean mergedViewUnrestricted;
    if (fromModelPlugin) {
      mergedViewUnrestricted = existingEntitySpec.isViewUnrestricted();
      if (newEntitySpec.isViewUnrestricted() && !mergedViewUnrestricted) {
        log.warn(
            "Ignoring viewUnrestricted=true from a model plugin for existing entity {}; the entity"
                + " stays view-restricted.",
            existingEntitySpec.getName());
      }
    } else {
      mergedViewUnrestricted =
          existingEntitySpec.isViewUnrestricted() || newEntitySpec.isViewUnrestricted();
    }

    // If the base is a config spec, always create another config spec.
    if (existingEntitySpec instanceof ConfigEntitySpec) {
      return new ConfigEntitySpec(
          existingEntitySpec.getEntityAnnotation().getName(),
          existingEntitySpec.getEntityAnnotation().getKeyAspect(),
          aspectSpecMap.values(),
          mergedSearchGroup,
          mergedViewUnrestricted);
    }
    // For DefaultEntitySpec, create a new EntityAnnotation with the merged searchGroup
    EntityAnnotation mergedAnnotation =
        new EntityAnnotation(
            existingEntitySpec.getEntityAnnotation().getName(),
            existingEntitySpec.getEntityAnnotation().getKeyAspect(),
            mergedSearchGroup,
            mergedViewUnrestricted);

    // An entity a plugin defined has no snapshot or typeref schema: it stays a partial spec.
    if (existingEntitySpec instanceof PartialEntitySpec) {
      return new PartialEntitySpec(aspectSpecMap.values(), mergedAnnotation);
    }

    return new DefaultEntitySpec(
        aspectSpecMap.values(),
        mergedAnnotation,
        existingEntitySpec.getSnapshotSchema(),
        existingEntitySpec.getAspectTyperefSchema());
  }

  /**
   * Determines the searchGroup to use when merging two entity specs. Unset is overridable by an
   * explicit group. Two explicit different groups are an error (caught in validation).
   */
  private String determineSearchGroup(EntitySpec existingEntitySpec, EntitySpec newEntitySpec) {
    String existingSearchGroup = existingEntitySpec.getSearchGroup();
    String newSearchGroup = newEntitySpec.getSearchGroup();

    if (Objects.equals(existingSearchGroup, newSearchGroup)) {
      return existingSearchGroup;
    }

    if (EntityAnnotation.isSearchGroupUnset(existingSearchGroup)) {
      return newSearchGroup;
    }

    if (EntityAnnotation.isSearchGroupUnset(newSearchGroup)) {
      return existingSearchGroup;
    }

    log.warn(
        "Conflicting searchGroups for entity {}: existing='{}', new='{}'. Using existing searchGroup.",
        existingEntitySpec.getName(),
        existingSearchGroup,
        newSearchGroup);
    return existingSearchGroup;
  }

  @Nonnull
  @Override
  public EntitySpec getEntitySpec(@Nonnull String entityName) {
    String lowercaseEntityName = entityName.toLowerCase();
    if (!entityNameToSpec.containsKey(lowercaseEntityName)) {
      throw new IllegalArgumentException(
          String.format("Failed to find entity with name %s in EntityRegistry", entityName));
    }
    return entityNameToSpec.get(lowercaseEntityName);
  }

  /** Looks the name up in this registry's map, so a miss doesn't build an exception. */
  @Nonnull
  @Override
  public Optional<EntitySpec> findEntitySpec(@Nonnull final String entityName) {
    return Optional.ofNullable(entityNameToSpec.get(entityName.toLowerCase()));
  }

  @Nonnull
  @Override
  public EventSpec getEventSpec(@Nonnull String eventName) {
    String lowercaseEventSpec = eventName.toLowerCase();
    if (!eventNameToSpec.containsKey(lowercaseEventSpec)) {
      throw new IllegalArgumentException(
          String.format("Failed to find event with name %s in EntityRegistry", eventName));
    }
    return eventNameToSpec.get(lowercaseEventSpec);
  }

  @Nonnull
  @Override
  public Map<String, EntitySpec> getEntitySpecs() {
    return entityNameToSpec;
  }

  @Nonnull
  @Override
  public Map<String, AspectSpec> getAspectSpecs() {
    return _aspectNameToSpec;
  }

  @Nonnull
  @Override
  public Map<String, EventSpec> getEventSpecs() {
    return eventNameToSpec;
  }

  @Nonnull
  @Override
  public AspectTemplateEngine getAspectTemplateEngine() {
    return _aspectTemplateEngine;
  }

  @Setter
  @Getter
  private static class ValidationResult {
    boolean valid = true;
    List<String> validationFailures = new ArrayList<>();
  }
}
