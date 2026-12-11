package com.linkedin.metadata.models.registry;

import com.linkedin.metadata.models.registry.config.Entity;
import com.linkedin.metadata.models.registry.config.UrnFieldReference;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Value;

/** One entity declaring that a URN field of an existing aspect may reference it. */
@Value
public class DeclaredUrnFieldReference {
  /** Entity type to accept in the field. This is the entity that declared the reference. */
  @Nonnull String entityName;

  /** Aspect that carries the URN field. */
  @Nonnull String aspect;

  /** Path of the URN field in the aspect, starting with {@code /}. */
  @Nonnull String path;

  /**
   * @throws UrnFieldReferenceException for an entry without aspect or path, so a malformed entry
   *     fails the plugin load like any other referenceableFrom problem
   */
  @Nonnull
  public static List<DeclaredUrnFieldReference> read(@Nullable final List<Entity> entities)
      throws UrnFieldReferenceException {
    if (entities == null || entities.isEmpty()) {
      return List.of();
    }
    List<DeclaredUrnFieldReference> references = new ArrayList<>();
    for (Entity entity : entities) {
      if (entity.getReferenceableFrom() == null) {
        continue;
      }
      for (UrnFieldReference reference : entity.getReferenceableFrom()) {
        if (reference == null
            || isBlank(entity.getName())
            || isBlank(reference.getAspect())
            || isBlank(reference.getPath())) {
          throw new UrnFieldReferenceException(
              "referenceableFrom entries require aspect and path, and must be declared on a named"
                  + " entity");
        }
        references.add(
            new DeclaredUrnFieldReference(
                entity.getName(),
                reference.getAspect().trim(),
                normalizePath(reference.getPath())));
      }
    }
    return List.copyOf(references);
  }

  @Nonnull
  static String normalizePath(@Nonnull final String path) {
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
