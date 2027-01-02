package com.linkedin.metadata.models.registry;

import com.linkedin.metadata.models.registry.config.Retired;
import com.linkedin.metadata.models.registry.config.RetiredAspect;
import com.linkedin.metadata.models.registry.config.RetiredEntity;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.EqualsAndHashCode;
import lombok.ToString;

/**
 * The entity types and aspects an entity registry marks as removed on purpose: the {@code retired}
 * sections (tombstones) of its {@code entity-registry.yml} files, with the files that list each
 * one. Immutable.
 *
 * <p>Entity types match without regard to case, like {@link EntityRegistry#getEntitySpec}. Aspect
 * names do too: OpenAPI v3 publishes aspect paths in lower case and resolves them without regard to
 * case, and a retired aspect has no spec to recover its spelling from.
 */
@EqualsAndHashCode
@ToString
public final class RetiredNames {

  public static final RetiredNames EMPTY = new RetiredNames(Map.of(), Map.of());

  /** Keyed by lower-case entity type. */
  private final Map<String, Listed<RetiredEntity>> entities;

  /** Keyed by lower-case entity type and aspect name. */
  private final Map<AspectKey, Listed<RetiredAspect>> aspects;

  // Built once: read and write paths ask for these on every record.
  @EqualsAndHashCode.Exclude @ToString.Exclude private final List<RetiredEntity> entityList;
  @EqualsAndHashCode.Exclude @ToString.Exclude private final List<RetiredAspect> aspectList;

  private RetiredNames(
      @Nonnull final Map<String, Listed<RetiredEntity>> entities,
      @Nonnull final Map<AspectKey, Listed<RetiredAspect>> aspects) {
    this.entities = entities;
    this.aspects = aspects;
    this.entityList = entities.values().stream().map(Listed::tombstone).toList();
    this.aspectList = aspects.values().stream().map(Listed::tombstone).toList();
  }

  /**
   * The tombstones of one registry file, listed by {@code origin}, or {@link #EMPTY} when it has no
   * {@code retired}.
   */
  @Nonnull
  public static RetiredNames of(
      @Nullable final Retired retired, @Nonnull final TombstoneOrigin origin) {
    if (retired == null) {
      return EMPTY;
    }
    final List<TombstoneOrigin> origins = List.of(origin);
    return build(
        retired.getEntities().stream().map(entity -> new Listed<>(entity, origins)),
        retired.getAspects().stream().map(aspect -> new Listed<>(aspect, origins)));
  }

  /**
   * The registry's tombstones, or {@link #EMPTY} when it returns none. {@link
   * EntityRegistry#getRetiredNames} is declared non-null, but a mocked registry returns null, so
   * code that checks data against the tombstones reads them through this: a registry without a list
   * retires nothing.
   */
  @Nonnull
  public static RetiredNames ofRegistry(@Nonnull final EntityRegistry registry) {
    final RetiredNames retiredNames = registry.getRetiredNames();
    return retiredNames == null ? EMPTY : retiredNames;
  }

  /**
   * The union of these tombstones and {@code other}'s. When both name the same entity type, or the
   * same aspect of an entity type, {@code other}'s entry wins and keeps this one's position, just
   * as the later registry wins in {@link MergedEntityRegistry}. The name keeps the origins of both,
   * these first.
   */
  @Nonnull
  public RetiredNames merge(@Nonnull final RetiredNames other) {
    if (other.isEmpty()) {
      return this;
    }
    if (isEmpty()) {
      return other;
    }
    return build(
        Stream.concat(entities.values().stream(), other.entities.values().stream()),
        Stream.concat(aspects.values().stream(), other.aspects.values().stream()));
  }

  /** Whether the entity type is retired. */
  public boolean isRetired(@Nonnull final String entityType) {
    return entities.containsKey(key(entityType));
  }

  /**
   * Whether the aspect is retired from the entity type, or the whole entity type is retired. An
   * aspect retired from one entity type is not retired on another.
   */
  public boolean isRetired(@Nonnull final String entityType, @Nonnull final String aspectName) {
    final String entityKey = key(entityType);
    return entities.containsKey(entityKey)
        || aspects.containsKey(new AspectKey(entityKey, key(aspectName)));
  }

  /** The retired entity types, in the order their registries were merged. */
  @Nonnull
  public List<RetiredEntity> getEntities() {
    return entityList;
  }

  /** The retired aspects, in the order their registries were merged. */
  @Nonnull
  public List<RetiredAspect> getAspects() {
    return aspectList;
  }

  /**
   * The registry files that retire the entity type, in the order they were merged, each once. Empty
   * if the entity type isn't retired.
   */
  @Nonnull
  public List<TombstoneOrigin> getEntityOrigins(@Nonnull final String entityType) {
    final Listed<RetiredEntity> listed = entities.get(key(entityType));
    return listed == null ? List.of() : listed.origins();
  }

  /**
   * The registry files that retire the aspect from the entity type, in the order they were merged,
   * each once. Empty if no file retires the aspect itself, even when its whole entity type is
   * retired: {@link #getEntityOrigins} lists those.
   */
  @Nonnull
  public List<TombstoneOrigin> getAspectOrigins(
      @Nonnull final String entityType, @Nonnull final String aspectName) {
    final Listed<RetiredAspect> listed = aspects.get(aspectKey(entityType, aspectName));
    return listed == null ? List.of() : listed.origins();
  }

  public boolean isEmpty() {
    return entities.isEmpty() && aspects.isEmpty();
  }

  @Nonnull
  private static RetiredNames build(
      @Nonnull final Stream<Listed<RetiredEntity>> entities,
      @Nonnull final Stream<Listed<RetiredAspect>> aspects) {
    final Map<String, Listed<RetiredEntity>> entityMap =
        collect(entities, entity -> key(entity.getName()));
    final Map<AspectKey, Listed<RetiredAspect>> aspectMap =
        collect(aspects, aspect -> aspectKey(aspect.getEntity(), aspect.getName()));
    if (entityMap.isEmpty() && aspectMap.isEmpty()) {
      return EMPTY;
    }
    return new RetiredNames(
        Collections.unmodifiableMap(entityMap), Collections.unmodifiableMap(aspectMap));
  }

  /**
   * Indexes the entries in order. A repeated name keeps its first position and takes the later
   * entry, with the origins of both.
   */
  @Nonnull
  private static <K, T> Map<K, Listed<T>> collect(
      @Nonnull final Stream<Listed<T>> listed, @Nonnull final Function<T, K> key) {
    final Map<K, Listed<T>> map = new LinkedHashMap<>();
    listed.forEach(
        entry ->
            map.merge(
                key.apply(entry.tombstone()),
                entry,
                (earlier, later) ->
                    new Listed<>(
                        later.tombstone(),
                        Stream.concat(earlier.origins().stream(), later.origins().stream())
                            .distinct()
                            .toList())));
    return map;
  }

  /**
   * The form entity type and aspect names match in: lower case, in {@link Locale#ROOT} so the key
   * doesn't depend on the JVM's language. Use it wherever a name is compared with a tombstone.
   */
  @Nonnull
  public static String key(@Nonnull final String name) {
    return name.toLowerCase(Locale.ROOT);
  }

  @Nonnull
  private static AspectKey aspectKey(
      @Nonnull final String entityType, @Nonnull final String aspectName) {
    return new AspectKey(key(entityType), key(aspectName));
  }

  private record AspectKey(String entityType, String aspectName) {}

  /** A tombstone and the registry files that list it, in merge order, each once. */
  private record Listed<T>(T tombstone, List<TombstoneOrigin> origins) {}
}
