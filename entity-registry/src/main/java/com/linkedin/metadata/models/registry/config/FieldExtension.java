package com.linkedin.metadata.models.registry.config;

import java.util.List;
import lombok.AccessLevel;
import lombok.AllArgsConstructor;
import lombok.NoArgsConstructor;
import lombok.Value;

/**
 * Adds entity types to the types an existing aspect's URN field accepts. Declared by a model
 * plugin, so a standard aspect can reference an entity type the plugin defines. The types are added
 * to the field's {@code @Relationship} destinations and its {@code @UrnValidation} entity types;
 * nothing is removed.
 *
 * <pre>
 * fieldExtensions:
 *   - aspect: myAspect
 *     path: /target
 *     entityTypes:
 *       - myPluginEntity
 * </pre>
 */
@Value
@NoArgsConstructor(force = true, access = AccessLevel.PRIVATE)
@AllArgsConstructor
public class FieldExtension {
  /** Name of an aspect in the registry the plugin is merged into. */
  String aspect;

  /** The field's path in the aspect, as the aspect's field specs key it (e.g. {@code /target}). */
  String path;

  /** Entity types to accept in addition to the declared ones. */
  List<String> entityTypes;
}
