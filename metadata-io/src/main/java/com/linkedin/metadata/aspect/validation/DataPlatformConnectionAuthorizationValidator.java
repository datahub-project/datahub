package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.INGESTION_SOURCE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;

import com.datahub.authorization.AuthUtil;
import com.datahub.authorization.AuthorizationSession;
import com.datahub.context.OperationFingerprint;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.authorization.ApiOperation;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import javax.annotation.Nonnull;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;

/**
 * Requires Manage Metadata Ingestion to delete a connection claim or to change its {@code status}.
 * GMS alone writes the claim itself (see {@link DataPlatformConnectionClaimValidator}), but a
 * delete, or a soft delete through {@code status}, drops a claim from the registry: without this,
 * anyone allowed to edit or delete entities could undo an operator's manual claim or an alias.
 */
@Setter
@Getter
@Accessors(chain = true)
public class DataPlatformConnectionAuthorizationValidator
    extends AbstractAspectAuthorizationValidator {

  @Nonnull private AspectPluginConfig config;

  @Override
  protected List<AspectValidationException> validateItems(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull List<? extends BatchItem> items,
      @Nonnull Collection<? extends BatchItem> batchItems,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull AuthorizationSession session) {
    List<AspectValidationException> failures = new ArrayList<>();
    for (BatchItem item : items) {
      boolean guarded =
          STATUS_ASPECT_NAME.equals(item.getAspectName())
              || item.getChangeType() == ChangeType.DELETE;
      // Creating an ingestion source maps to exactly Manage Metadata Ingestion, the privilege
      // the claim endpoints require for manual claims.
      if (guarded
          && !AuthUtil.isAPIAuthorizedEntityType(
              session, ApiOperation.CREATE, INGESTION_SOURCE_ENTITY_NAME)) {
        failures.add(
            authFailure(
                item,
                "Deleting or hiding a platform instance claim needs the Manage Metadata Ingestion"
                    + " privilege: "
                    + item.getUrn()));
      }
    }
    return failures;
  }
}
