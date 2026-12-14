package com.linkedin.metadata.entity.versioning.validation;

import static com.linkedin.metadata.Constants.*;

import com.datahub.context.OperationFingerprint;
import com.datahub.util.RecordUtils;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.entity.ebean.batch.PatchItemImpl;
import com.linkedin.metadata.key.VersionSetKey;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.utils.QueryUtils;
import com.linkedin.metadata.utils.CriterionUtils;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

@Setter
@Getter
@Slf4j
@Accessors(chain = true)
public class VersionPropertiesValidator extends AspectPayloadValidator {

  @Nonnull private AspectPluginConfig config;

  private static final Set<ChangeType> SHOULD_VALIDATE_PROPOSED =
      ImmutableSet.of(ChangeType.UPDATE, ChangeType.UPSERT, ChangeType.CREATE);

  @Override
  protected Stream<AspectValidationException> validateProposedAspects(
      OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    final List<? extends BatchItem> versionPropertiesItems =
        mcpItems.stream()
            .filter(mcpItem -> VERSION_PROPERTIES_ASPECT_NAME.equals(mcpItem.getAspectName()))
            .collect(Collectors.toList());
    return Stream.concat(
        validatePropertiesProposals(
            operationContext,
            versionPropertiesItems.stream()
                .filter(mcpItem -> SHOULD_VALIDATE_PROPOSED.contains(mcpItem.getChangeType()))
                .collect(Collectors.toList())),
        validateHeadDeletes(
            operationContext,
            versionPropertiesItems.stream()
                .filter(mcpItem -> mcpItem.getChangeType() == ChangeType.DELETE)
                .collect(Collectors.toList()),
            retrieverContext));
  }

  /**
   * Rejects deleting HEAD's versionProperties through any API: it would leave HEAD's set pointing
   * at an entity that is no longer versioned. Only the snapshot service and the version set delete
   * (both exempt) and system-update may do it ({@link
   * VersionSnapshotWriters#mayUnlinkSnapshotSet}); an ingestion rollback or remediation delete is
   * refused like any other. HEAD is the entity its stored set names as {@code head}; the HEAD label
   * only pre-filters, so deleting an ordinary version's properties reads no set.
   *
   * @param operationFingerprint the write's context
   * @param deletes versionProperties deletes
   * @param retrieverContext reads the stored versionProperties
   * @return one exception per rejected delete
   */
  @VisibleForTesting
  public static Stream<AspectValidationException> validateHeadDeletes(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Collection<? extends BatchItem> deletes,
      @Nonnull RetrieverContext retrieverContext) {
    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    for (BatchItem item : deletes) {
      final boolean mayUnlink =
          VersionSnapshotWriters.mayUnlinkSnapshotSet(operationFingerprint, item);
      if (!mayUnlink && isHead(operationFingerprint, item.getUrn(), retrieverContext)) {
        exceptions.addException(
            item,
            "HEAD's versionProperties can't be deleted; delete the whole version set instead.");
      }
    }
    return exceptions.streamAllExceptions();
  }

  private static boolean isHead(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Urn urn,
      @Nonnull RetrieverContext retrieverContext) {
    final Aspect stored =
        retrieverContext
            .getAspectRetriever()
            .getLatestAspectObject(operationFingerprint, urn, VERSION_PROPERTIES_ASPECT_NAME);
    final VersionProperties properties =
        stored == null
            ? null
            : RecordUtils.toRecordTemplate(VersionProperties.class, stored.data());
    return isStoredHead(operationFingerprint, urn, properties, retrieverContext);
  }

  /**
   * True when {@code urn} is the HEAD of the set its stored versionProperties name. This relies on
   * every HEAD carrying the HEAD label, so a version without it reads no set.
   */
  private static boolean isStoredHead(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Urn urn,
      @Nullable VersionProperties stored,
      @Nonnull RetrieverContext retrieverContext) {
    if (!VersionSnapshotMarker.hasHeadLabel(stored)) {
      return false;
    }
    return VersionSnapshotMarker.isHead(
        urn, storedSet(operationFingerprint, stored.getVersionSet(), retrieverContext));
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    final List<ChangeMCP> versionPropertiesChanges =
        changeMCPs.stream()
            .filter(changeMCP -> VERSION_PROPERTIES_ASPECT_NAME.equals(changeMCP.getAspectName()))
            .filter(changeMCP -> changeMCP.getChangeType() != ChangeType.DELETE)
            .collect(Collectors.toList());
    return Stream.concat(
        validateReservedFields(operationContext, versionPropertiesChanges, retrieverContext),
        validatePropertiesUpserts(operationContext, versionPropertiesChanges, retrieverContext));
  }

  /**
   * Guards the fields that make a version HEAD or a snapshot. Outside the snapshot service and
   * system-update, HEAD keeps its label, isSnapshot never changes, and in a set with a HEAD no
   * other version may take the label HEAD or latest. Sets without a HEAD keep free-text labels,
   * including those two. Checked on the merged value, so patches are covered.
   *
   * @param operationFingerprint the write's context; the snapshot service marks it exempt
   * @param changeMCPs versionProperties writes, with their stored value
   * @param retrieverContext reads the version set when a reserved label is involved
   * @return one exception per broken rule
   */
  @VisibleForTesting
  public static Stream<AspectValidationException> validateReservedFields(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    if (VersionSnapshotWriters.isExempt(operationFingerprint)) {
      return exceptions.streamAllExceptions();
    }
    for (ChangeMCP item : changeMCPs) {
      final VersionProperties proposed = item.getAspect(VersionProperties.class);
      final boolean isGuardedWrite =
          proposed != null && !VersionSnapshotWriters.isSystemUpdate(operationFingerprint, item);
      if (isGuardedWrite) {
        final VersionProperties stored = item.getPreviousAspect(VersionProperties.class);
        rejectHeadRelabelOrReservedLabel(
            operationFingerprint, item, stored, proposed, retrieverContext, exceptions);
        rejectIsSnapshotChange(item, stored, proposed, exceptions);
      }
    }
    return exceptions.streamAllExceptions();
  }

  /**
   * Rejects taking HEAD's label away, and giving any other version the label HEAD or latest in a
   * set that has a HEAD.
   */
  private static void rejectHeadRelabelOrReservedLabel(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull ChangeMCP item,
      @Nullable VersionProperties stored,
      @Nonnull VersionProperties proposed,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull ValidationExceptionCollection exceptions) {
    final String proposedLabel = labelOf(proposed);
    final boolean changesLabel = !Objects.equals(proposedLabel, labelOf(stored));
    final boolean leavesHeadLabel = VersionSnapshotMarker.hasHeadLabel(stored);
    final boolean takesReservedLabel = VersionSnapshotMarker.isReservedLabel(proposedLabel);
    final boolean involvesReservedLabel = leavesHeadLabel || takesReservedLabel;
    // Decided on the labels first, so a write that involves no reserved label reads no set.
    if (!changesLabel || !involvesReservedLabel) {
      return;
    }
    final VersionSetProperties set =
        storedSet(operationFingerprint, proposed.getVersionSet(), retrieverContext);
    if (leavesHeadLabel && VersionSnapshotMarker.isHead(item.getUrn(), set)) {
      exceptions.addException(
          item, "HEAD's label is managed by the snapshot service and cannot be changed.");
    } else if (takesReservedLabel && set != null && set.hasHead()) {
      exceptions.addException(
          item,
          "Version label "
              + proposedLabel
              + " is reserved in a version set with snapshots; HEAD and latest are set by the"
              + " snapshot service.");
    }
  }

  /** Rejects setting or clearing isSnapshot. */
  private static void rejectIsSnapshotChange(
      @Nonnull ChangeMCP item,
      @Nullable VersionProperties stored,
      @Nonnull VersionProperties proposed,
      @Nonnull ValidationExceptionCollection exceptions) {
    final boolean wasSnapshot = stored != null && Boolean.TRUE.equals(stored.isIsSnapshot());
    final boolean isSnapshot = Boolean.TRUE.equals(proposed.isIsSnapshot());
    if (wasSnapshot != isSnapshot) {
      exceptions.addException(
          item, "IsSnapshot is set by the snapshot service and cannot be changed.");
    }
  }

  @Nullable
  private static String labelOf(@Nullable VersionProperties properties) {
    return properties != null && properties.hasVersion()
        ? properties.getVersion().getVersionTag()
        : null;
  }

  @Nullable
  private static VersionSetProperties storedSet(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Urn versionSetUrn,
      @Nonnull RetrieverContext retrieverContext) {
    final Aspect aspect =
        retrieverContext
            .getAspectRetriever()
            .getLatestAspectObject(
                operationFingerprint, versionSetUrn, VERSION_SET_PROPERTIES_ASPECT_NAME);
    return aspect == null
        ? null
        : RecordUtils.toRecordTemplate(VersionSetProperties.class, aspect.data());
  }

  /**
   * Checks each version against its version set: the entity type and versioning scheme match, the
   * sort id fits the scheme, the label and sort id are unique in the set, and a set with a HEAD
   * takes no outside members and no caller changes to HEAD.
   *
   * @param operationFingerprint the write's context; the snapshot service marks it exempt
   * @param mcpItems versionProperties writes
   * @param retrieverContext reads the version set and searches the set's versions
   * @return one exception per broken rule
   */
  @VisibleForTesting
  public static Stream<AspectValidationException> validatePropertiesUpserts(
      OperationFingerprint operationFingerprint,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    final ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    final boolean isSnapshotWriter = VersionSnapshotWriters.isExempt(operationFingerprint);
    for (BatchItem item : mcpItems) {
      final VersionProperties proposed = item.getAspect(VersionProperties.class);
      final Map<String, Aspect> setAspects =
          storedSetAspects(operationFingerprint, proposed.getVersionSet(), retrieverContext);
      final VersionSetProperties set = setPropertiesOf(setAspects);
      final boolean guardsSnapshotSet =
          !isSnapshotWriter && !VersionSnapshotWriters.isSystemUpdate(operationFingerprint, item);

      rejectEntityTypeMismatch(item, proposed, setAspects, retrieverContext, exceptions);
      if (guardsSnapshotSet) {
        rejectOutsiderJoiningSnapshotSet(item, proposed, set, exceptions);
        rejectCallerChangeToHead(
            operationFingerprint, item, proposed, set, retrieverContext, exceptions);
      }
      rejectVersioningSchemeMismatch(item, proposed, set, exceptions);
      // Snapshot writers pick labels and sort ids themselves under their own checks; the search
      // below would only trip over index lag (e.g. right after a delete).
      if (!isSnapshotWriter) {
        rejectDuplicateLabelOrSortId(item, proposed, retrieverContext, exceptions);
      }
    }
    return exceptions.streamAllExceptions();
  }

  @Nullable
  private static Map<String, Aspect> storedSetAspects(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Urn versionSetUrn,
      @Nonnull RetrieverContext retrieverContext) {
    return retrieverContext
        .getAspectRetriever()
        .getLatestAspectObjects(
            operationFingerprint,
            Collections.singleton(versionSetUrn),
            ImmutableSet.of(VERSION_SET_KEY_ASPECT_NAME, VERSION_SET_PROPERTIES_ASPECT_NAME))
        .get(versionSetUrn);
  }

  @Nullable
  private static VersionSetProperties setPropertiesOf(@Nullable Map<String, Aspect> setAspects) {
    final Aspect aspect =
        setAspects == null ? null : setAspects.get(VERSION_SET_PROPERTIES_ASPECT_NAME);
    return aspect == null
        ? null
        : RecordUtils.toRecordTemplate(VersionSetProperties.class, aspect.data());
  }

  /**
   * Rejects a version whose entity type differs from its set's. A set that doesn't exist yet takes
   * the type from its URN.
   */
  private static void rejectEntityTypeMismatch(
      @Nonnull BatchItem item,
      @Nonnull VersionProperties proposed,
      @Nullable Map<String, Aspect> setAspects,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull ValidationExceptionCollection exceptions) {
    final AspectSpec keyAspectSpec =
        retrieverContext
            .getAspectRetriever()
            .getEntityRegistry()
            .getEntitySpec(VERSION_SET_ENTITY_NAME)
            .getKeyAspectSpec();
    final VersionSetKey versionSetKey =
        Optional.ofNullable(setAspects)
            .map(aspects -> aspects.get(VERSION_SET_KEY_ASPECT_NAME))
            .map(aspect -> RecordUtils.toRecordTemplate(VersionSetKey.class, aspect.data()))
            .orElse(
                (VersionSetKey)
                    EntityKeyUtils.convertUrnToEntityKey(proposed.getVersionSet(), keyAspectSpec));
    if (!item.getEntitySpec().getName().equals(versionSetKey.getEntityType())) {
      exceptions.addException(
          item,
          "Version Set specified entity type does not match, expected type: "
              + versionSetKey.getEntityType());
    }
  }

  /**
   * Rejects any entity but HEAD joining a set that has a HEAD (a snapshot set). Snapshot rows never
   * reach this check: plugins skip them and the snapshot write validator guards them, so any other
   * URN here is an outsider.
   */
  private static void rejectOutsiderJoiningSnapshotSet(
      @Nonnull BatchItem item,
      @Nonnull VersionProperties proposed,
      @Nullable VersionSetProperties set,
      @Nonnull ValidationExceptionCollection exceptions) {
    final boolean isSnapshotSet = set != null && set.hasHead();
    final boolean isOutsider = isSnapshotSet && !item.getUrn().equals(set.getHead());
    if (isOutsider) {
      exceptions.addException(
          item,
          String.format(
              "%s is a snapshot version set: only its HEAD %s and its snapshots can be members.",
              proposed.getVersionSet(), set.getHead()));
    }
  }

  /**
   * Rejects a caller's change to HEAD's versionProperties; only the snapshot service changes them.
   * An identical re-write passes. HEAD is HEAD of the set the write names or, when the write moves
   * it, of the set it is stored in: otherwise HEAD could leave its set, which would still name it.
   */
  private static void rejectCallerChangeToHead(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull BatchItem item,
      @Nonnull VersionProperties proposed,
      @Nullable VersionSetProperties set,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull ValidationExceptionCollection exceptions) {
    final boolean isHead =
        VersionSnapshotMarker.isHead(item.getUrn(), set)
            || movesHeadOutOfItsSet(operationFingerprint, item, proposed, retrieverContext);
    if (isHead && !isIdenticalRewrite(item, proposed)) {
      exceptions.addException(
          item,
          String.format(
              "versionProperties of %s is the HEAD of a snapshot version set and is managed by the"
                  + " server.",
              item.getUrn()));
    }
  }

  private static boolean movesHeadOutOfItsSet(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull BatchItem item,
      @Nonnull VersionProperties proposed,
      @Nonnull RetrieverContext retrieverContext) {
    final VersionProperties stored =
        item instanceof ChangeMCP
            ? ((ChangeMCP) item).getPreviousAspect(VersionProperties.class)
            : null;
    final boolean movesToAnotherSet =
        stored != null && !stored.getVersionSet().equals(proposed.getVersionSet());
    // Checked before isStoredHead, which may read the stored set.
    return movesToAnotherSet
        && isStoredHead(operationFingerprint, item.getUrn(), stored, retrieverContext);
  }

  private static boolean isIdenticalRewrite(
      @Nonnull BatchItem item, @Nonnull VersionProperties proposed) {
    final RecordTemplate previous =
        item instanceof ChangeMCP ? ((ChangeMCP) item).getPreviousRecordTemplate() : null;
    return previous != null && previous.data().equals(proposed.data());
  }

  /**
   * Rejects a version whose versioning scheme differs from its set's, or whose sort id does not fit
   * that scheme. Sets without properties are not checked.
   */
  private static void rejectVersioningSchemeMismatch(
      @Nonnull BatchItem item,
      @Nonnull VersionProperties proposed,
      @Nullable VersionSetProperties set,
      @Nonnull ValidationExceptionCollection exceptions) {
    if (set == null) {
      return;
    }
    final VersioningScheme versioningScheme = set.getVersioningScheme();
    if (!versioningScheme.equals(proposed.getVersioningScheme())) {
      exceptions.addException(
          item,
          "Versioning Scheme does not match Version Set properties. Expected Scheme: "
              + versioningScheme
              + " Provided Scheme: "
              + proposed.getVersioningScheme());
    }
    switch (versioningScheme) {
      case LEXICOGRAPHIC_STRING: // No validation
        break;
      case ALPHANUMERIC_GENERATED_BY_DATAHUB:
        validateDataHubGeneratedScheme(proposed.getSortId(), exceptions, item);
        break;
      default:
        exceptions.addException(item, "Unsupported scheme type: " + versioningScheme);
    }
  }

  /**
   * Rejects a version whose label or sort id another version of the set already has. Best effort:
   * the search can lag behind recent writes.
   */
  private static void rejectDuplicateLabelOrSortId(
      @Nonnull BatchItem item,
      @Nonnull VersionProperties proposed,
      @Nonnull RetrieverContext retrieverContext,
      @Nonnull ValidationExceptionCollection exceptions) {
    final String versionSetUrn = proposed.getVersionSet().toString();
    final Filter sameSortIdOrLabelInSet =
        QueryUtils.newDisjunctiveFilter(
            CriterionUtils.buildConjunctiveCriterion(
                CriterionUtils.buildCriterion(
                    VERSION_SET_FIELD_NAME, Condition.EQUAL, versionSetUrn),
                CriterionUtils.buildCriterion(
                    VERSION_SORT_ID_FIELD_NAME, Condition.EQUAL, proposed.getSortId())),
            CriterionUtils.buildConjunctiveCriterion(
                CriterionUtils.buildCriterion(
                    VERSION_SET_FIELD_NAME, Condition.EQUAL, versionSetUrn),
                CriterionUtils.buildCriterion(
                    VERSION_LABEL_FIELD_NAME,
                    Condition.EQUAL,
                    proposed.getVersion().getVersionTag())));
    final ScrollResult scrollResult =
        retrieverContext
            .getSearchRetriever()
            .scroll(
                ImmutableList.of(item.getEntitySpec().getName()),
                sameSortIdOrLabelInSet,
                null,
                1,
                ImmutableList.of(
                    new SortCriterion()
                        .setField(VERSION_SORT_ID_FIELD_NAME)
                        .setOrder(SortOrder.DESCENDING)),
                SearchRetriever.RETRIEVER_SEARCH_FLAGS_NO_CACHE_ALL_VERSIONS);
    final boolean anotherVersionMatches =
        scrollResult.getEntities().stream()
            .map(SearchEntity::getEntity)
            .anyMatch(urn -> !item.getUrn().equals(urn));
    if (anotherVersionMatches) {
      exceptions.addException(
          item,
          "Sort Id and Version label must be unique: sort ID: "
              + proposed.getSortId()
              + " version label: "
              + proposed.getVersion().getVersionTag());
    }
  }

  private static void validateDataHubGeneratedScheme(
      String sortId, ValidationExceptionCollection exceptions, BatchItem mcpItem) {
    if (!(sortId.length() == 8
        && StringUtils.isAllUpperCase(sortId)
        && StringUtils.isAlpha(sortId))) {
      exceptions.addException(
          mcpItem,
          "Invalid sortID for Versioning Scheme. ID: "
              + sortId
              + " Scheme: "
              + VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB);
    }
  }

  @VisibleForTesting
  public static Stream<AspectValidationException> validatePropertiesProposals(
      @Nullable OperationFingerprint operationFingerprint,
      @Nonnull Collection<? extends BatchItem> mcpItems) {
    ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    for (BatchItem mcpItem : mcpItems) {
      if (mcpItem instanceof PatchItemImpl) {
        throw new IllegalStateException("Patch item must have change type of PATCH.");
      }
      final VersionProperties versionProperties = mcpItem.getAspect(VersionProperties.class);
      final boolean ordinaryCaller = !mayWriteServerFields(operationFingerprint, mcpItem);
      if (ordinaryCaller && versionProperties.hasIsLatest()) {
        exceptions.addException(
            mcpItem, "IsLatest should not be specified, this is a computed field.");
      }
      // A client-set flag would make the side effects treat an ordinary version as a snapshot.
      if (ordinaryCaller && versionProperties.hasIsSnapshot()) {
        exceptions.addException(
            mcpItem, "IsSnapshot should not be specified, it is set by the snapshot service.");
      }
    }
    return exceptions.streamAllExceptions();
  }

  /**
   * True when the write may carry the server-computed fields isLatest and isSnapshot: a snapshot
   * writer, or a system-update replay (an upgrade step or restore) of stored rows, which hold the
   * values the side effects computed.
   */
  private static boolean mayWriteServerFields(
      @Nullable OperationFingerprint operationFingerprint, @Nonnull BatchItem item) {
    return VersionSnapshotWriters.isExempt(operationFingerprint)
        || VersionSnapshotWriters.isSystemUpdate(operationFingerprint, item);
  }
}
