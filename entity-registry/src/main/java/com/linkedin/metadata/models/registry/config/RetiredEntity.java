package com.linkedin.metadata.models.registry.config;

import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import javax.annotation.Nonnull;
import lombok.Value;

/**
 * An entity type removed from the registry on purpose. A YAML entry is either its name, as in
 * {@code - constraint}, or an object, as in {@code - {name: constraint, cascade: true}}.
 */
@Value
public class RetiredEntity {
  @Nonnull String name;

  /**
   * Whether the cleanup may delete another entity's aspect, or the entity itself, when a required
   * field holds a urn of this type. Without it those references are reported and kept.
   */
  boolean cascade;

  @JsonCreator
  public RetiredEntity(
      @JsonProperty(value = "name", required = true) final String name,
      @JsonProperty("cascade") final boolean cascade) {
    this.name = requireName(name);
    this.cascade = cascade;
  }

  @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
  public static RetiredEntity fromName(final String name) {
    return new RetiredEntity(name, false);
  }

  @JsonAnySetter
  void rejectUnknownKey(final String key, final Object value) {
    throw Retired.unknownKey("retired entity " + name, key);
  }

  @Nonnull
  static String requireName(final String name) {
    if (name == null || name.isBlank()) {
      throw new IllegalArgumentException("A retired entry needs a non-blank name");
    }
    if (!name.equals(name.strip())) {
      // A padded name would never match the name it retires.
      throw new IllegalArgumentException(
          "A retired entry's name has leading or trailing spaces: '" + name + "'");
    }
    return name;
  }
}
