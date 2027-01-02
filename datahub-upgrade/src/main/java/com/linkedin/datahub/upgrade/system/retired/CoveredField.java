package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.metadata.utils.retired.ReferenceField;
import java.util.Objects;
import javax.annotation.Nonnull;

/**
 * Catalog fields a {@link RetiredReferenceLookup} reads itself, so {@link
 * CatalogFieldReferenceLookup} leaves them to it.
 *
 * @param aspect the aspect name, as the registry spells it
 * @param path a catalog path in the aspect; the field there and every field below it are covered
 */
public record CoveredField(@Nonnull String aspect, @Nonnull String path) {

  public CoveredField {
    Objects.requireNonNull(aspect, "aspect");
    Objects.requireNonNull(path, "path");
  }

  /** The field at {@code path} of {@code aspect}, and every field below it. */
  @Nonnull
  public static CoveredField field(@Nonnull final String aspect, @Nonnull final String path) {
    return new CoveredField(aspect, path);
  }

  public boolean covers(@Nonnull final ReferenceField field) {
    return aspect.equals(field.aspect())
        && (field.path().equals(path) || field.path().startsWith(path + "/"));
  }
}
