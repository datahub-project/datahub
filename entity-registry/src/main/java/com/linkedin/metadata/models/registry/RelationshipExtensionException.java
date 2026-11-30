package com.linkedin.metadata.models.registry;

/** Thrown when a plugin relationship extension fails a merge-time check. */
public class RelationshipExtensionException extends EntityRegistryException {
  public RelationshipExtensionException(String message) {
    super(message);
  }
}
