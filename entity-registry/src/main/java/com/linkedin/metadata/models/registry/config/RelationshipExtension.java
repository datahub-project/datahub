package com.linkedin.metadata.models.registry.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import javax.annotation.Nullable;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;
import lombok.Value;

/**
 * Plugin declaration that the enclosing entity may be stored in one extensible core relationship
 * field. The entity type added is the name of the entity this entry belongs to, and the extension
 * applies to every entity that carries {@link #aspect}.
 */
@Value
@NoArgsConstructor(force = true, access = AccessLevel.PRIVATE)
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class RelationshipExtension {
  /** Aspect that carries the relationship. */
  @Nullable String aspect;

  /** Schema path of the relationship field being extended. */
  @Nullable String path;
}
