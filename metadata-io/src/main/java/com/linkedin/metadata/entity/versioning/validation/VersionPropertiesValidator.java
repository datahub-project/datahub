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
   * (both exempt) and system-update may do it. HEAD is the entity its stored set names as {@code
   * head}; the HEAD label only pre-filters, so deleting an ordinary version's properties reads no
   * set.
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
    if (deletes.isEmpty() || VersionSnapshotWriters.isExempt(operationFingerprint)) {
      return exceptions.streamAllExceptions();
    }
    for (BatchItem item : deletes) {
      final boolean isSystemUpdate =
          VersionSnapshotWriters.isSystemUpdate(operationFingerprint, item);
      if (!isSystemUpdate && isHead(operationFingerprint, item.getUrn(), retrieverContext)) {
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
    // The label pre-filters, so deleting an ordinary version's properties reads no set.
    if (!VersionSnapshotMarker.hasHeadLabel(properties)) {
      return false;
    }
    return VersionSnapshotMarker.isHead(
        urn, storedSet(operationFingerprint, properties.getVersionSet(), retrieverContext));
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
   * Guards the fields that make a version HEAD or a snapshot, on the merged value so patches are
   * covered too. Outside the snapshot service and system-update, no write may take HEAD's label
   * away or change isSnapshot, and in a set with a HEAD no write may give a version the label HEAD
   * or latest. Sets without a HEAD keep free-text labels, including those two. A write that keeps
   * the stored label and flag is always allowed, so side effects that rewrite a version's other
   * fields pass. The set is read only when a label changes to or from a reserved one.
   *
   * @param operationFingerprint the write's context; the snapshot service marks it exempt
   * @param changeMCPs versionProperties writes, with their stored value
   * @param retrieverContext reads the version set when a reserved label is involved
   * @return one exception per rejected write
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
      if (proposed == null || VersionSnapshotWriters.isSystemUpdate(operationFingerprint, item)) {
        continue;
      }
      final VersionProperties stored = item.getPreviousAspect(VersionProperties.class);
      final String proposedLabel =
          proposed.hasVersion() ? proposed.getVersion().getVersionTag() : null;
      final String storedLabel =
          stored != null && stored.hasVersion() ? stored.getVersion().getVersionTag() : null;
      final boolean labelChanged = !Objects.equals(proposedLabel, storedLabel);
      final boolean leavesHeadLabel = VersionSnapshotMarker.hasHeadLabel(stored);
      final boolean takesReservedLabel = VersionSnapshotMarker.isReservedLabel(proposedLabel);
      if (labelChanged && (leavesHeadLabel || takesReservedLabel)) {
        final VersionSetProperties set =
            storedSet(operationFingerprint, proposed.getVersionSet(), retrieverContext);
        final boolean setHasHead = set != null && set.hasHead();
        if (leavesHeadLabel && VersionSnapshotMarker.isHead(item.getUrn(), set)) {
          exceptions.addException(
              item, "HEAD's label is managed by the snapshot service and cannot be changed.");
        } else if (takesReservedLabel && setHasHead) {
          exceptions.addException(
              item,
              "Version label "
                  + proposedLabel
                  + " is reserved in a version set with snapshots; HEAD and latest are set by the"
                  + " snapshot service.");
        }
      }
      if (Boolean.TRUE.equals(proposed.isIsSnapshot())
          != (stored != null && Boolean.TRUE.equals(stored.isIsSnapshot()))) {
        exceptions.addException(
            item, "IsSnapshot is set by the snapshot service and cannot be changed.");
      }
    }
    return exceptions.streamAllExceptions();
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

  @VisibleForTesting
  public static Stream<AspectValidationException> validatePropertiesUpserts(
      OperationFingerprint operationFingerprint,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    for (BatchItem mcpItem : mcpItems) {
      VersionProperties versionProperties = mcpItem.getAspect(VersionProperties.class);
      // Validate Version Set entity type
      Urn versionSetUrn = versionProperties.getVersionSet();
      Map<String, Aspect> aspects =
          retrieverContext
              .getAspectRetriever()
              .getLatestAspectObjects(
                  operationFingerprint,
                  Collections.singleton(versionSetUrn),
                  ImmutableSet.of(VERSION_SET_KEY_ASPECT_NAME, VERSION_SET_PROPERTIES_ASPECT_NAME))
              .get(versionSetUrn);

      final AspectSpec keyAspectSpec =
          retrieverContext
              .getAspectRetriever()
              .getEntityRegistry()
              .getEntitySpec(VERSION_SET_ENTITY_NAME)
              .getKeyAspectSpec();
      VersionSetKey versionSetKey =
          Optional.ofNullable(aspects)
              .map(a -> aspects.get(VERSION_SET_KEY_ASPECT_NAME))
              .map(a -> RecordUtils.toRecordTemplate(VersionSetKey.class, a.data()))
              .orElse(
                  (VersionSetKey)
                      EntityKeyUtils.convertUrnToEntityKey(versionSetUrn, keyAspectSpec));
      if (!mcpItem.getEntitySpec().getName().equals(versionSetKey.getEntityType())) {
        exceptions.addException(
            mcpItem,
            "Version Set specified entity type does not match, expected type: "
                + versionSetKey.getEntityType());
      }

      if (aspects != null
          && !VersionSnapshotWriters.isExempt(operationFingerprint)
          && !VersionSnapshotWriters.isSystemUpdate(operationFingerprint, mcpItem)) {
        checkSnapshotSetIntegrity(mcpItem, versionProperties, aspects, exceptions);
      }

      if (aspects != null && !aspects.isEmpty()) {
        // Validate sort ID scheme
        String sortId = versionProperties.getSortId();
        Optional<Aspect> versionSetPropertiesAspect =
            Optional.ofNullable(aspects.get(VERSION_SET_PROPERTIES_ASPECT_NAME));
        // Validate sort id matches scheme if version set properties exist
        if (versionSetPropertiesAspect.isPresent()) {
          VersionSetProperties versionSetProperties =
              RecordUtils.toRecordTemplate(
                  VersionSetProperties.class, versionSetPropertiesAspect.get().data());
          VersioningScheme versioningScheme = versionSetProperties.getVersioningScheme();
          if (!versioningScheme.equals(versionProperties.getVersioningScheme())) {
            exceptions.addException(
                mcpItem,
                "Versioning Scheme does not match Version Set properties. Expected Scheme: "
                    + versioningScheme
                    + " Provided Scheme: "
                    + versionProperties.getVersioningScheme());
          }

          switch (versioningScheme) {
            case LEXICOGRAPHIC_STRING: // No validation
              break;
            case ALPHANUMERIC_GENERATED_BY_DATAHUB:
              validateDataHubGeneratedScheme(sortId, exceptions, mcpItem);
              break;
            default:
              exceptions.addException(mcpItem, "Unsupported scheme type: " + versioningScheme);
          }
        }
      }

      // Named snapshot writers pick labels and sort ids themselves under their own checks; a
      // search-based check would only trip over index lag (e.g. right after a delete).
      if (VersionSnapshotWriters.isExempt(operationFingerprint)) {
        continue;
      }

      // Best effort validate on uniqueness for sort ID and version label, search has potential
      // timing gap
      SearchRetriever searchRetriever = retrieverContext.getSearchRetriever();
      Filter versionSetAndSortIdOrVersionLabelMatch =
          QueryUtils.newDisjunctiveFilter(
              CriterionUtils.buildConjunctiveCriterion(
                  CriterionUtils.buildCriterion(
                      VERSION_SET_FIELD_NAME, Condition.EQUAL, versionSetUrn.toString()),
                  CriterionUtils.buildCriterion(
                      VERSION_SORT_ID_FIELD_NAME, Condition.EQUAL, versionProperties.getSortId())),
              CriterionUtils.buildConjunctiveCriterion(
                  CriterionUtils.buildCriterion(
                      VERSION_SET_FIELD_NAME, Condition.EQUAL, versionSetUrn.toString()),
                  CriterionUtils.buildCriterion(
                      VERSION_LABEL_FIELD_NAME,
                      Condition.EQUAL,
                      versionProperties.getVersion().getVersionTag())));
      ScrollResult scrollResult =
          searchRetriever.scroll(
              ImmutableList.of(mcpItem.getEntitySpec().getName()),
              versionSetAndSortIdOrVersionLabelMatch,
              null,
              1,
              ImmutableList.of(
                  new SortCriterion()
                      .setField(VERSION_SORT_ID_FIELD_NAME)
                      .setOrder(SortOrder.DESCENDING)),
              SearchRetriever.RETRIEVER_SEARCH_FLAGS_NO_CACHE_ALL_VERSIONS);
      List<SearchEntity> matchedEntities =
          scrollResult.getEntities().stream()
              .filter(entity -> !mcpItem.getUrn().equals(entity.getEntity()))
              .collect(Collectors.toList());
      if (!matchedEntities.isEmpty()) {
        exceptions.addException(
            mcpItem,
            "Sort Id and Version label must be unique: sort ID: "
                + versionProperties.getSortId()
                + " version label: "
                + versionProperties.getVersion().getVersionTag());
      }
    }
    return exceptions.streamAllExceptions();
  }

  /**
   * In a set that has a HEAD (a snapshot set) only HEAD and snapshots belong, and HEAD's own
   * versionProperties is changed by the snapshot service only (an identical re-write passes). Sets
   * without a HEAD are untouched. Snapshot rows never reach this check: plugins skip them and the
   * snapshot write validator guards them, so any other URN here is an outsider joining the set.
   *
   * @param item the versionProperties write
   * @param proposed its value
   * @param setAspects the stored aspects of its version set
   * @param exceptions collects the rejection
   */
  private static void checkSnapshotSetIntegrity(
      @Nonnull BatchItem item,
      @Nonnull VersionProperties proposed,
      @Nonnull Map<String, Aspect> setAspects,
      @Nonnull ValidationExceptionCollection exceptions) {
    final Aspect setAspect = setAspects.get(VERSION_SET_PROPERTIES_ASPECT_NAME);
    if (setAspect == null) {
      return;
    }
    final VersionSetProperties set =
        RecordUtils.toRecordTemplate(VersionSetProperties.class, setAspect.data());
    if (!set.hasHead()) {
      return;
    }
    if (!item.getUrn().equals(set.getHead())) {
      exceptions.addException(
          item,
          String.format(
              "%s is a snapshot version set: only its HEAD %s and its snapshots can be members.",
              proposed.getVersionSet(), set.getHead()));
      return;
    }
    final RecordTemplate previous =
        item instanceof ChangeMCP ? ((ChangeMCP) item).getPreviousRecordTemplate() : null;
    if (previous == null || !previous.data().equals(proposed.data())) {
      exceptions.addException(
          item,
          String.format(
              "versionProperties of %s is the HEAD of a snapshot version set and is managed by the"
                  + " server.",
              item.getUrn()));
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
