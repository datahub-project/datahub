package com.linkedin.metadata.models.registry;

import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.config.Entities;
import com.linkedin.metadata.models.registry.config.Entity;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import org.apache.maven.artifact.versioning.ComparableVersion;

/**
 * The names one registry source registers and retires, and which source it is: core, or a plugin
 * version, named as in {@link TombstoneOrigin}. Entity types and aspect names match without regard
 * to case, like {@link RetiredNames}.
 */
final class RegistryNames {

  @Nonnull private final TombstoneOrigin origin;

  /** Only for messages that compare two core registries. */
  @Nonnull private final String coreRegistryClass;

  /**
   * Lower-case entity type to the lower-case aspects the source attaches to it, its key aspect
   * included.
   */
  private final Map<String, Set<String>> aspects;

  /** Lower-case entity type to its key aspect, when the source names one. */
  private final Map<String, String> keyAspects;

  @Getter @Nonnull private final RetiredNames retired;

  private RegistryNames(
      @Nonnull final TombstoneOrigin origin,
      @Nonnull final String coreRegistryClass,
      @Nonnull final Map<String, Set<String>> aspects,
      @Nonnull final Map<String, String> keyAspects,
      @Nonnull final RetiredNames retired) {
    this.origin = origin;
    this.coreRegistryClass = coreRegistryClass;
    this.aspects = aspects;
    this.keyAspects = keyAspects;
    this.retired = retired;
  }

  /**
   * The names of a built registry. A {@link PatchEntityRegistry} is a plugin version; any other
   * registry is core.
   */
  @Nonnull
  static RegistryNames of(@Nonnull final EntityRegistry registry) {
    final Map<String, Set<String>> aspects = new HashMap<>();
    final Map<String, String> keyAspects = new HashMap<>();
    // A test registry can return null specs; MergedEntityRegistry's constructor allows it too.
    final Map<String, EntitySpec> specs =
        Optional.ofNullable(registry.getEntitySpecs()).orElse(Map.of());
    for (final EntitySpec spec : specs.values()) {
      add(
          aspects,
          keyAspects,
          spec.getName(),
          spec.getKeyAspectName(),
          spec.getAspectSpecMap().keySet());
    }
    if (registry instanceof PatchEntityRegistry patch) {
      return new RegistryNames(
          new TombstoneOrigin.Plugin(patch.getRegistryName(), patch.getRegistryVersion()),
          "",
          aspects,
          keyAspects,
          registry.getRetiredNames());
    }
    return new RegistryNames(
        TombstoneOrigin.CORE,
        registry.getClass().getSimpleName(),
        aspects,
        keyAspects,
        registry.getRetiredNames());
  }

  /**
   * The names in a plugin's parsed {@code entity-registry.yml}, read before its schemas load, so a
   * plugin that uses a retired name fails on that and not on a missing schema.
   */
  @Nonnull
  static RegistryNames ofPluginFile(
      @Nonnull final String pluginName,
      @Nonnull final ComparableVersion pluginVersion,
      @Nonnull final Entities file) {
    final Map<String, Set<String>> aspects = new HashMap<>();
    final Map<String, String> keyAspects = new HashMap<>();
    final List<Entity> entities = Optional.ofNullable(file.getEntities()).orElse(List.of());
    for (final Entity entity : entities) {
      add(
          aspects,
          keyAspects,
          entity.getName(),
          entity.getKeyAspect(),
          Optional.ofNullable(entity.getAspects()).orElse(List.of()));
    }
    final TombstoneOrigin origin = new TombstoneOrigin.Plugin(pluginName, pluginVersion);
    return new RegistryNames(
        origin, "", aspects, keyAspects, RetiredNames.of(file.getRetired(), origin));
  }

  private static void add(
      @Nonnull final Map<String, Set<String>> aspects,
      @Nonnull final Map<String, String> keyAspects,
      @Nonnull final String entityType,
      @Nullable final String keyAspect,
      @Nonnull final Collection<String> aspectNames) {
    final Set<String> attached =
        aspects.computeIfAbsent(RetiredNames.key(entityType), k -> new HashSet<>());
    aspectNames.forEach(aspectName -> attached.add(RetiredNames.key(aspectName)));
    if (keyAspect != null) {
      attached.add(RetiredNames.key(keyAspect));
      keyAspects.put(RetiredNames.key(entityType), keyAspect);
    }
  }

  boolean isCore() {
    return origin instanceof TombstoneOrigin.Core;
  }

  /** Whether the source lists the entity type, to define it or to add aspects to it. */
  boolean registers(@Nonnull final String entityType) {
    return aspects.containsKey(RetiredNames.key(entityType));
  }

  boolean attaches(@Nonnull final String entityType, @Nonnull final String aspectName) {
    return aspects
        .getOrDefault(RetiredNames.key(entityType), Set.of())
        .contains(RetiredNames.key(aspectName));
  }

  @Nullable
  String keyAspectOf(@Nonnull final String entityType) {
    return keyAspects.get(RetiredNames.key(entityType));
  }

  /** {@code core}, or {@code plugin <name> <version>}. */
  @Nonnull
  String describe() {
    return origin.toString();
  }

  /**
   * How a message about {@code subject} names this source. When both are core, it names the
   * registry class, for example the Snapshot registry of a retired type whose PDL was left behind.
   */
  @Nonnull
  String describeFor(@Nonnull final RegistryNames subject) {
    if (isCore() && subject.isCore()) {
      return coreRegistryClass.isEmpty()
          ? "another core registry"
          : "the core registry " + coreRegistryClass;
    }
    return describe();
  }
}
