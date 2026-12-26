package com.linkedin.metadata.connectionregistry;

import static com.linkedin.metadata.Constants.INGESTION_SOURCE_ENTITY_NAME;

import com.datahub.authorization.AuthUtil;
import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.authorization.ApiOperation;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import javax.annotation.Nonnull;

/**
 * Whether a caller may change connection claims. The claim service asks it before every write, and
 * then writes as the system: only the system may store a claim.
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

  /**
   * Whether the caller may override what recipes report: make or remove a manual claim or an alias,
   * release a pipeline by hand, or report for a pipeline another actor runs. It is the privilege
   * that manages the recipes themselves, Manage Metadata Ingestion.
   */
  default boolean mayManage(@Nonnull OperationContext caller) {
    return false;
  }

  /** The caller's DataHub policies. */
  ClaimAuthorizer POLICIES =
      new ClaimAuthorizer() {
        @Override
        public boolean mayUpdate(
            @Nonnull OperationContext caller, @Nonnull Urn connection, boolean exists) {
          return AuthUtil.isAPIAuthorizedEntityUrns(
              caller, exists ? ApiOperation.UPDATE : ApiOperation.CREATE, List.of(connection));
        }

        @Override
        public boolean mayRead(@Nonnull OperationContext caller, @Nonnull Urn connection) {
          return AuthUtil.isAPIAuthorizedEntityUrns(caller, ApiOperation.READ, List.of(connection));
        }

        @Override
        public boolean mayManage(@Nonnull OperationContext caller) {
          // Creating an ingestion source maps to exactly Manage Metadata Ingestion in the API
          // privilege map, the same check the ingestion source endpoints make.
          return AuthUtil.isAPIAuthorizedEntityType(
              caller, ApiOperation.CREATE, INGESTION_SOURCE_ENTITY_NAME);
        }
      };
}
