package com.linkedin.metadata.connectionregistry;

import com.linkedin.common.urn.Urn;
import io.datahubproject.metadata.context.OperationContext;
import javax.annotation.Nonnull;

/**
 * Whether a caller may change one connection's claim. Supplied by the API layer, which holds the
 * authorizer; the claim service then writes as the system.
 */
@FunctionalInterface
public interface ClaimAuthorizer {

  /**
   * @param exists whether the connection already has a claim: creating one is a different privilege
   *     from updating one
   */
  boolean mayUpdate(@Nonnull OperationContext caller, @Nonnull Urn connection, boolean exists);

  /**
   * Whether the caller may learn that the connection exists. A run is answered with the claims it
   * could not release, and naming one the caller may not read would reveal it.
   */
  default boolean mayRead(@Nonnull OperationContext caller, @Nonnull Urn connection) {
    return mayUpdate(caller, connection, true);
  }
}
