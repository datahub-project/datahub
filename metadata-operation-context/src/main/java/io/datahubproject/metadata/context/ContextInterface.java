package io.datahubproject.metadata.context;

import java.util.Optional;

public interface ContextInterface {
  /**
   * Caching layers must take into account the operation's context to avoid returning incorrect or
   * restricted results.
   *
   * <p>A distributed cache needs the same key for the same context on every JVM, so the token is
   * built from values whose string form is stable across JVMs and executions, never from an
   * identity {@code hashCode()} (an enum's or a class's, for example).
   *
   * <p>{@link OperationContext} joins the tokens of its components in a fixed order and hashes the
   * result with a cryptographic digest, so two different contexts cannot share a key by a sum or
   * hash of their parts colliding. Empty means the component does not change results.
   */
  Optional<String> getCacheKeyComponent();
}
