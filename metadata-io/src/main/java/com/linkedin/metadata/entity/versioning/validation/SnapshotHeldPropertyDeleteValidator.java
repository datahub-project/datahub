package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.IS_SNAPSHOT_FIELD_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_KEY_ASPECT_NAME;
import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.models.StructuredPropertyUtils;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.structuredproperties.util.EntityWithPropertyIterator;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.structured.StructuredPropertyDefinition;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ValidationContext;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;

/**
 * Refuses a hard delete of a structured property definition while any version snapshot holds a
 * value for it. A snapshot's values must keep a readable definition (type, display name, allowed
 * values), and a property recreated under the same URN must not take over the frozen values. The
 * reference cleanup that follows a hard delete doesn't reach snapshots, so without this check they
 * would keep values with no definition. System callers are checked too. A soft delete leaves the
 * definition in place and stays allowed.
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
      if (isHardDelete(item)
          && snapshotHoldsValue(item.getUrn(), operationContext, retrieverContext)) {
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

  private static boolean isHardDelete(@Nonnull BatchItem item) {
    final boolean deletesDefinition =
        STRUCTURED_PROPERTY_KEY_ASPECT_NAME.equals(item.getAspectName())
            || STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME.equals(item.getAspectName());
    return ChangeType.DELETE.equals(item.getChangeType()) && deletesDefinition;
  }

  private static boolean snapshotHoldsValue(
      @Nonnull Urn propertyUrn,
      @Nonnull OperationFingerprint operationContext,
      @Nonnull RetrieverContext retrieverContext) {
    final StructuredPropertyDefinition definition =
        currentDefinition(propertyUrn, operationContext, retrieverContext);
    if (definition == null || !definition.hasEntityTypes()) {
      return false;
    }
    final Filter filter = snapshotHolderFilter(propertyUrn, definition);
    final EntityRegistry entityRegistry = retrieverContext.getAspectRetriever().getEntityRegistry();
    // One search per entity type with a limit of 1: a single hit is enough to refuse.
    return definition.getEntityTypes().stream()
        .map(StructuredPropertyUtils::getValueTypeId)
        .filter(entityType -> !handling().isUnknown(entityRegistry, entityType, null))
        .anyMatch(entityType -> hasHit(entityType, filter, retrieverContext));
  }

  @Nullable
  private static StructuredPropertyDefinition currentDefinition(
      @Nonnull Urn propertyUrn,
      @Nonnull OperationFingerprint operationContext,
      @Nonnull RetrieverContext retrieverContext) {
    final Aspect aspect =
        retrieverContext
            .getAspectRetriever()
            .getLatestAspectObject(
                operationContext, propertyUrn, STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME);
    return aspect == null ? null : new StructuredPropertyDefinition(aspect.data());
  }

  /** The property-exists filter used by reference cleanup, limited to version snapshots. */
  @Nonnull
  static Filter snapshotHolderFilter(
      @Nonnull Urn propertyUrn, @Nonnull StructuredPropertyDefinition definition) {
    final Criterion isSnapshot =
        CriterionUtils.buildCriterion(IS_SNAPSHOT_FIELD_NAME, Condition.EQUAL, "true");
    final ConjunctiveCriterionArray branches = new ConjunctiveCriterionArray();
    for (ConjunctiveCriterion branch :
        EntityWithPropertyIterator.propertyExistsFilter(propertyUrn, definition).getOr()) {
      final CriterionArray and = new CriterionArray(branch.getAnd());
      and.add(isSnapshot);
      branches.add(new ConjunctiveCriterion().setAnd(and));
    }
    return new Filter().setOr(branches);
  }

  private static boolean hasHit(
      @Nonnull String entityType,
      @Nonnull Filter filter,
      @Nonnull RetrieverContext retrieverContext) {
    // All versions and soft-deleted documents: a snapshot is never the latest version, and a
    // soft-deleted snapshot still holds its value.
    final ScrollResult result =
        retrieverContext
            .getSearchRetriever()
            .scroll(
                List.of(entityType),
                filter,
                null,
                1,
                new ArrayList<>(),
                SearchRetriever.RETRIEVER_SEARCH_FLAGS_NO_CACHE_ALL_VERSIONS_INCLUDE_SOFT_DELETED);
    return result != null && result.getEntities() != null && !result.getEntities().isEmpty();
  }
}
