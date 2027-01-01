package com.linkedin.metadata.models.registry;

/**
 * A registry load failure that stops the process whatever {@code ignoreFailureWhenLoadingRegistry}
 * says. Skipping the plugin instead would silently drop every name it provides.
 */
public abstract class FatalEntityRegistryException extends EntityRegistryException {
  protected FatalEntityRegistryException(String message) {
    super(message);
  }
}
