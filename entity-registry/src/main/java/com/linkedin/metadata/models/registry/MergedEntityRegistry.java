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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;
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

  // Replaced, never changed in place: apply() runs again when the plugin loader finds a new plugin
  // version, and readers on other threads must see a whole set.
  @Nonnull private volatile RetiredNames retiredNames;

  // The names of each source applied so far, base first, to check the next source's tombstones.
  // Replaced, never changed in place, for the same reason as retiredNames.
  @Nonnull private volatile List<RegistryNames> sources;

  @Getter @Nullable
  private BiFunction<PluginConfiguration, List<ClassLoader>, PluginFactory> pluginFactoryProvider;

  /**
   * Entity names present in the stock registry. They cannot declare {@code referenceableFrom}. Call
   * {@link #sealCoreEntities()} after the stock snapshot and config registries are applied, and
   * before plugin registries.
   */
  private final Set<String> coreEntityNames;

  /**
   * {@code referenceableFrom} declarations applied so far. Each later merge applies them again, so
   * an entity or aspect spec a later registry brings in keeps the added types.
   */
  private final Set<DeclaredUrnFieldReference> appliedUrnFieldReferences = new LinkedHashSet<>();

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
    this.retiredNames = baseEntityRegistry.getRetiredNames();
    this.sources = List.of(RegistryNames.of(baseEntityRegistry));
    this.coreEntityNames = new HashSet<>(entityNameToSpec.keySet());
  }

  /**
   * Records every entity currently in this registry as a core type. Registries applied afterwards
   * cannot declare {@code referenceableFrom} on those types.
   */
  @Nonnull
  public MergedEntityRegistry sealCoreEntities() {
    coreEntityNames.addAll(entityNameToSpec.keySet());
    return this;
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

    // Before the merge validation: a source that still uses a retired name must fail on that, not
    // on a generic error such as a missing key aspect.
    final RegistryNames source = RegistryNames.of(patchEntityRegistry);
    RetiredNameConflicts.check(source, sources);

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

    Map<String, AspectSpec> registeredAspectSpecs = new HashMap<>(_aspectNameToSpec);
    registeredAspectSpecs.putAll(patchEntityRegistry.getAspectSpecs());
    UrnFieldReferenceApplier.Result referenceResult =
        UrnFieldReferenceApplier.apply(
            String.valueOf(patchEntityRegistry.getIdentifier()),
            patchEntityRegistry.getUrnFieldReferences(),
            appliedUrnFieldReferences,
            entityNameToSpec,
            pendingEntitySpecs,
            registeredAspectSpecs,
            coreEntityNames);
    Map<String, EntitySpec> extendedEntitySpecs = referenceResult.getEntities();

    Map<String, EntitySpec> mergedEntitySpecs = new HashMap<>(entityNameToSpec);
    mergedEntitySpecs.putAll(pendingEntitySpecs);
    mergedEntitySpecs.putAll(extendedEntitySpecs);
    SearchableAnnotationValidator.validateSharedLabels(mergedEntitySpecs.values());
    final RetiredNames mergedRetiredNames =
        retiredNames.merge(patchEntityRegistry.getRetiredNames());
    // Merged before any state changes: it can throw, and a rejected registry must leave nothing.
    final PluginFactory mergedPluginFactory =
        PluginFactory.merge(
            this.pluginFactory, patchEntityRegistry.getPluginFactory(), this.pluginFactoryProvider);

    // Merge Aspect Specs
    // (Fixed issue where custom defined aspects are not included in the API specification.)
    //
    if (!patchEntityRegistry.getAspectSpecs().isEmpty()) {
      _aspectNameToSpec.putAll(patchEntityRegistry.getAspectSpecs());
    }
    _aspectNameToSpec.putAll(referenceResult.getAspects());
    appliedUrnFieldReferences.addAll(referenceResult.getReferences());

    entityNameToSpec.putAll(pendingEntitySpecs);
    entityNameToSpec.putAll(extendedEntitySpecs);
    retiredNames = mergedRetiredNames;
    sources = Stream.concat(sources.stream(), Stream.of(source)).toList();

    // Merge Event Specs
    if (!patchEntityRegistry.getEventSpecs().isEmpty()) {
      eventNameToSpec.putAll(patchEntityRegistry.getEventSpecs());
    }

    this.pluginFactory = mergedPluginFactory;

    return this;
  }

  /**
   * Checks a plugin's names and tombstones, read from its file, against the registry, without
   * applying anything. The plugin loader calls it before the plugin's schemas load.
   */
  void checkRetiredNames(@Nonnull final RegistryNames source) throws RetiredNameConflictException {
    RetiredNameConflicts.check(source, sources);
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

    // Plugin entities are partial specs and have no snapshot schema. A later plugin version
    // merges aspects onto that partial spec.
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

  @Nonnull
  @Override
  public RetiredNames getRetiredNames() {
    return retiredNames;
  }

  @Setter
  @Getter
  private static class ValidationResult {
    boolean valid = true;
    List<String> validationFailures = new ArrayList<>();
  }
}
