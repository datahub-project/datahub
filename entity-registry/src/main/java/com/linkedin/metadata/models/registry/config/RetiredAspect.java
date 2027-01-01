package com.linkedin.metadata.models.registry.config;

import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Value;

/**
 * An aspect removed on purpose from one entity type. The aspect may stay on other entity types.
 * {@code searchFields} and {@code relationships} name what the aspect wrote to search documents and
 * graph edges, which don't record the aspect that wrote them.
 */
@Value
public class RetiredAspect {
  @Nonnull String entity;
  @Nonnull String name;
  @Nonnull List<String> searchFields;
  @Nonnull List<String> relationships;

  @JsonCreator
  public RetiredAspect(
      @JsonProperty(value = "entity", required = true) final String entity,
      @JsonProperty(value = "name", required = true) final String name,
      @JsonProperty("searchFields") @Nullable final List<String> searchFields,
      @JsonProperty("relationships") @Nullable final List<String> relationships) {
    this.entity = RetiredEntity.requireName(entity);
    this.name = RetiredEntity.requireName(name);
    this.searchFields = Retired.copyEntries(searchFields, "searchFields");
    this.relationships = Retired.copyEntries(relationships, "relationships");
  }

  @JsonAnySetter
  void rejectUnknownKey(final String key, final Object value) {
    throw Retired.unknownKey("retired aspect " + entity + "." + name, key);
  }
}
