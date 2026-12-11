package com.linkedin.metadata.models.registry.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import javax.annotation.Nullable;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;
import lombok.Value;

/**
 * One {@code referenceableFrom} entry: a URN field of an existing aspect that may hold a URN of the
 * entity this entry is declared on. It applies to every entity that carries {@link #aspect}.
 */
@Value
@NoArgsConstructor(force = true, access = AccessLevel.PRIVATE)
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class UrnFieldReference {
  /** Aspect that carries the URN field. */
  @Nullable String aspect;

  /** Path of the URN field in the aspect. An array element is {@code *}. */
  @Nullable String path;
}
