package com.linkedin.metadata.models.registry;

import java.util.Objects;
import javax.annotation.Nonnull;
import org.apache.maven.artifact.versioning.ComparableVersion;

/**
 * The registry file that lists a tombstone: the core registry, or a plugin version. Kept because
 * once a name leaves a registry, the registry no longer shows who registered it.
 */
public sealed interface TombstoneOrigin {

  /**
   * The core registry. Every registry that isn't a plugin counts as core, as in the tombstone
   * conflict checks.
   */
  TombstoneOrigin CORE = new Core();

  record Core() implements TombstoneOrigin {
    @Override
    public String toString() {
      return "core";
    }
  }

  /**
   * A plugin version, named as the plugin loader knows it: by its folder under the plugin
   * directory, not the {@code id} in its file.
   */
  record Plugin(@Nonnull String name, @Nonnull ComparableVersion version)
      implements TombstoneOrigin {

    public Plugin {
      Objects.requireNonNull(name, "name");
      Objects.requireNonNull(version, "version");
    }

    @Override
    public String toString() {
      return String.format("plugin %s %s", name, version);
    }
  }
}
