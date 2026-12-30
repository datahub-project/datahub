package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.structuredproperties.util.EntityWithPropertyIterator;
import com.linkedin.metadata.utils.elasticsearch.FilterUtils;
import com.linkedin.structured.StructuredPropertyDefinition;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ValidationContext;
import java.util.Collection;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;

/**
 * Refuses a hard delete of a structured property definition while any version snapshot holds a
 * value for it. A snapshot's values must keep a readable definition (type, display name, allowed
 * values), and a property recreated under the same URN must not take over the frozen values. The
 * reference cleanup that follows a hard delete doesn't reach snapshots, so without this check they
 * would keep values with no definition. System callers are checked too. A soft delete leaves the
 * definition in place and stays allowed: this is registered only for a DELETE of the key or
 * definition aspect.
 *
 * <p>Not checked: an ingestion rollback, which must not stop halfway through its rows (and whose
 * soft form deletes the key aspect here as well), and the removal of an oversized aspect.
 *
 * <p>Holders are found through search, which lags behind commits by the index refresh interval plus
 * any consumer lag. A snapshot that copied the value just before the property was soft-deleted can
 * be missed by a hard delete that follows within that window.
 */
@Setter
@Getter
@Accessors(chain = true)
public class SnapshotHeldPropertyDeleteValidator extends AspectPayloadValidator {

  @Nonnull private AspectPluginConfig config;

  @Override
  protected Stream<AspectValidationException> validateProposedAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    if (isExempt(operationContext)) {
      return Stream.empty();
    }
    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    for (BatchItem item : mcpItems) {
      if (snapshotHoldsValue(item.getUrn(), operationContext, retrieverContext)) {
        exceptions.addException(
            AspectValidationException.forItem(
                item,
                String.format(
                    "Structured property %s cannot be hard deleted: version snapshots hold values"
                        + " for it. Soft delete it instead.",
                    item.getUrn())));
      }
    }
    return exceptions.streamAllExceptions();
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.empty();
  }

  private static boolean isExempt(@Nonnull OperationFingerprint operationContext) {
    final ValidationContext validationContext =
        operationContext instanceof OperationContext opContext
            ? opContext.getValidationContext()
            : null;
    return validationContext != null
        && (validationContext.isRollbackDeletion() || validationContext.isRemediationDeletion());
  }

  private static boolean snapshotHoldsValue(
      @Nonnull Urn propertyUrn,
      @Nonnull OperationFingerprint operationContext,
      @Nonnull RetrieverContext retrieverContext) {
    final Aspect definition =
        retrieverContext
            .getAspectRetriever()
            .getLatestAspectObject(
                operationContext, propertyUrn, STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME);
    if (definition == null) {
      return false;
    }
    // All versions and soft-deleted documents: a snapshot is never the latest version, and a
    // soft-deleted snapshot still holds its value.
    final EntityWithPropertyIterator holders =
        EntityWithPropertyIterator.builder()
            .propertyUrn(propertyUrn)
            .definition(new StructuredPropertyDefinition(definition.data()))
            .searchRetriever(retrieverContext.getSearchRetriever())
            .entityRegistry(retrieverContext.getAspectRetriever().getEntityRegistry())
            .searchFlags(
                SearchRetriever.RETRIEVER_SEARCH_FLAGS_NO_CACHE_ALL_VERSIONS_INCLUDE_SOFT_DELETED)
            .narrowFilter(FilterUtils::onlyVersionSnapshots)
            .count(1)
            .build();
    return holders.hasNext() && !holders.next().getEntities().isEmpty();
  }
}
