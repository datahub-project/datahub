package com.linkedin.metadata.models.registry;

/** Thrown when a plugin {@code referenceableFrom} declaration fails a merge-time check. */
public class UrnFieldReferenceException extends EntityRegistryException {
  public UrnFieldReferenceException(String message) {
    super(message);
  }
}
