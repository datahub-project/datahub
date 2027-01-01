package com.linkedin.metadata.models.registry;

/** Thrown when two aspects claim the same directed relationship edge signature. */
public class RelationshipEdgeUniquenessException extends FatalEntityRegistryException {
  public RelationshipEdgeUniquenessException(String message) {
    super(message);
  }
}
