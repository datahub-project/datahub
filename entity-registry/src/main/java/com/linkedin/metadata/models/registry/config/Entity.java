package com.linkedin.metadata.models.registry.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.List;
import javax.annotation.Nullable;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;
import lombok.Value;

@Value
@NoArgsConstructor(force = true, access = AccessLevel.PRIVATE)
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class Entity {
  String name;
  String doc;
  String keyAspect;
  List<String> aspects;

  @Nullable String category;
  @Nullable String searchGroup;
  @Nullable Boolean viewUnrestricted;

  /**
   * URN fields of existing aspects that may hold a URN of this entity. Only entities a plugin
   * defines may declare them.
   */
  @Nullable List<UrnFieldReference> referenceableFrom;
}
