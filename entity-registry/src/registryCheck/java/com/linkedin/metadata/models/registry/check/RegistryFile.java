package com.linkedin.metadata.models.registry.check;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.models.registry.TombstoneOrigin;
import com.linkedin.metadata.models.registry.config.Entities;
import com.linkedin.metadata.models.registry.config.Entity;
import java.io.IOException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The names one {@code entity-registry.yml} registers and retires. Entity types and the aspect
 * names {@link #entityTypesAttaching} looks up match without regard to case, like {@link
 * RetiredNames}; {@link EntityEntry#aspects} keeps aspect names as written.
 *
 * @param entities lower-case entity type to its entry, in file order
 * @param retired the file's tombstones
 */
record RegistryFile(@Nonnull Map<String, EntityEntry> entities, @Nonnull RetiredNames retired) {

  static final RegistryFile EMPTY = new RegistryFile(Map.of(), RetiredNames.EMPTY);

  /**
   * The YAML reader for the check's files. The registry is read into the {@code Entities} class
   * {@code ConfigEntityRegistry} reads, so a file it can't map fails here too.
   */
  static final ObjectMapper YAML_MAPPER = new ObjectMapper(new YAMLFactory());

  /**
   * One entity type of the file.
   *
   * @param aspects every aspect the file attaches to it, its key aspect included
   */
  record EntityEntry(
      @Nonnull String name, @Nullable String keyAspect, @Nonnull Set<String> aspects) {}

  @Nonnull
  static RegistryFile parse(@Nonnull final String yaml) throws IOException {
    if (yaml.isBlank()) {
      return EMPTY;
    }
    final Entities file = YAML_MAPPER.readValue(yaml, Entities.class);
    if (file == null) {
      return EMPTY;
    }
    final Map<String, EntityEntry> entities = new LinkedHashMap<>();
    final List<Entity> listed = Optional.ofNullable(file.getEntities()).orElse(List.of());
    for (final Entity entity : listed) {
      // ConfigEntityRegistry can't load these either; say so instead of failing on a null.
      if (entity == null || entity.getName() == null || entity.getName().isBlank()) {
        throw new IOException("an entry under entities has no name");
      }
      // ConfigEntityRegistry builds the key aspect and every listed aspect, so both must be there.
      if (entity.getKeyAspect() == null || entity.getKeyAspect().isBlank()) {
        throw new IOException(String.format("entity type '%s' has no keyAspect", entity.getName()));
      }
      if (entity.getAspects() == null) {
        throw new IOException(
            String.format("entity type '%s' has no aspects list", entity.getName()));
      }
      final List<String> listedAspects = entity.getAspects();
      if (listedAspects.stream().anyMatch(Objects::isNull)) {
        throw new IOException(
            String.format("entity type '%s' lists an aspect with no name", entity.getName()));
      }
      final Set<String> aspects = new LinkedHashSet<>();
      aspects.add(entity.getKeyAspect());
      aspects.addAll(listedAspects);
      // A later entry of the same entity type replaces an earlier one, as in ConfigEntityRegistry.
      entities.put(
          RetiredNames.key(entity.getName()),
          new EntityEntry(
              entity.getName(), entity.getKeyAspect(), Collections.unmodifiableSet(aspects)));
    }
    return new RegistryFile(
        Collections.unmodifiableMap(entities),
        RetiredNames.of(file.getRetired(), TombstoneOrigin.CORE));
  }

  @Nullable
  EntityEntry entity(@Nonnull final String entityType) {
    return entities.get(RetiredNames.key(entityType));
  }

  /** The entity types the file attaches the aspect to, in any case, in file order. */
  @Nonnull
  List<String> entityTypesAttaching(@Nonnull final String aspectName) {
    final String aspectKey = RetiredNames.key(aspectName);
    return entities.values().stream()
        .filter(
            entity -> entity.aspects().stream().map(RetiredNames::key).anyMatch(aspectKey::equals))
        .map(EntityEntry::name)
        .toList();
  }
}
