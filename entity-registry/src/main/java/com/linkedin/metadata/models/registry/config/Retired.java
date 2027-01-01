package com.linkedin.metadata.models.registry.config;

import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import java.util.Objects;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Value;

/**
 * The {@code retired} section of an {@code entity-registry.yml}, its tombstone: the entity types
 * and aspects the file's source removed on purpose. Unknown keys here and in its entries are
 * rejected whatever the reader's settings, so a misspelled key fails the load instead of leaving a
 * name unretired.
 */
@Value
public class Retired {
  @Nonnull List<RetiredEntity> entities;
  @Nonnull List<RetiredAspect> aspects;

  @JsonCreator
  public Retired(
      @JsonProperty("entities") @Nullable final List<RetiredEntity> entities,
      @JsonProperty("aspects") @Nullable final List<RetiredAspect> aspects) {
    this.entities = copyEntries(entities, "entities");
    this.aspects = copyEntries(aspects, "aspects");
  }

  // @JsonIgnoreProperties(ignoreUnknown = false) defers to the mapper, which may ignore unknown
  // keys. A throwing any-setter refuses them either way.
  @JsonAnySetter
  void rejectUnknownKey(final String key, final Object value) {
    throw unknownKey("retired", key);
  }

  @Nonnull
  static IllegalArgumentException unknownKey(
      @Nonnull final String section, @Nonnull final String key) {
    return new IllegalArgumentException("Unknown key '" + key + "' in " + section);
  }

  /**
   * An absent list is empty. An empty YAML entry ({@code - } alone) reads as null and is refused,
   * and so is a blank name.
   */
  @Nonnull
  static <T> List<T> copyEntries(@Nullable final List<T> entries, @Nonnull final String key) {
    if (entries == null) {
      return List.of();
    }
    if (entries.stream().anyMatch(Objects::isNull)) {
      throw new IllegalArgumentException("A retired " + key + " list has an empty entry");
    }
    if (entries.stream().anyMatch(entry -> entry instanceof String name && name.isBlank())) {
      throw new IllegalArgumentException("A retired " + key + " list has a blank entry");
    }
    return List.copyOf(entries);
  }
}
