package com.linkedin.metadata.models.registry;

import java.util.List;
import javax.annotation.Nonnull;
import lombok.Getter;

/**
 * Thrown when a registry source conflicts with the tombstones: it registers a retired name, retires
 * a name that is still registered or protected, or, as a plugin, retires a name core retires.
 */
@Getter
public class RetiredNameConflictException extends FatalEntityRegistryException {

  /** One sentence per conflict, each naming the source, the name and the other source. */
  @Nonnull private final List<String> conflicts;

  public RetiredNameConflictException(@Nonnull final List<String> conflicts) {
    super(
        String.format(
            "Entity registry conflicts with retired names:%n- %s%nFix the entity-registry.yml files,"
                + " then restart.",
            String.join(String.format("%n- "), conflicts)));
    this.conflicts = List.copyOf(conflicts);
  }
}
