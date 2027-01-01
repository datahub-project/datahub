package com.linkedin.metadata.models.registry;

import javax.annotation.Nonnull;
import org.apache.maven.artifact.versioning.ComparableVersion;

/**
 * Told when {@link PluginEntityRegistryLoader} refuses a plugin version whose names conflict with
 * the tombstones. The loader has already logged the refusal and recorded a failed load; a listener
 * can count it, for example in a metric. It runs on the loader's scan thread, once per refused load
 * attempt; an exception it throws is logged and doesn't hide the conflict.
 */
@FunctionalInterface
public interface RetiredNameConflictListener {

  /** For loaders whose refusals only need the log. */
  RetiredNameConflictListener NONE = (registryName, registryVersion, conflict) -> {};

  void onConflict(
      @Nonnull String registryName,
      @Nonnull ComparableVersion registryVersion,
      @Nonnull RetiredNameConflictException conflict);
}
