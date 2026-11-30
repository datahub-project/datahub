package com.linkedin.metadata.models.registry;

import com.linkedin.metadata.models.registry.config.Entity;
import com.linkedin.metadata.models.registry.config.RelationshipExtension;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Value;

/** One plugin entity requesting membership in an extensible core relationship field. */
@Value
public class DeclaredRelationshipExtension {
  /** Plugin entity type to add. This is the entity that declared the extension. */
  @Nonnull String sourceEntity;

  /** Core entity that owns the relationship field. */
  @Nonnull String targetEntity;

  /** Aspect on the target entity. */
  @Nonnull String aspect;

  /** Schema path of the relationship field. */
  @Nonnull String path;

  @Nonnull
  public static List<DeclaredRelationshipExtension> read(@Nullable final List<Entity> entities) {
    if (entities == null || entities.isEmpty()) {
      return List.of();
    }
    List<DeclaredRelationshipExtension> extensions = new ArrayList<>();
    for (Entity entity : entities) {
      if (entity.getExtendsRelationships() == null) {
        continue;
      }
      for (RelationshipExtension extension : entity.getExtendsRelationships()) {
        if (extension == null
            || isBlank(entity.getName())
            || isBlank(extension.getEntity())
            || isBlank(extension.getAspect())
            || isBlank(extension.getPath())) {
          throw new IllegalArgumentException(
              "extendsRelationships entries require entity, aspect, and path, and must be"
                  + " declared on a named entity");
        }
        extensions.add(
            new DeclaredRelationshipExtension(
                entity.getName(),
                extension.getEntity(),
                extension.getAspect(),
                extension.getPath()));
      }
    }
    return List.copyOf(extensions);
  }

  @Nonnull
  public static String normalizePath(@Nonnull final String path) {
    String trimmed = path.trim();
    if (!trimmed.startsWith("/")) {
      trimmed = "/" + trimmed;
    }
    return trimmed;
  }

  private static boolean isBlank(@Nullable final String value) {
    return value == null || value.isBlank();
  }
}
