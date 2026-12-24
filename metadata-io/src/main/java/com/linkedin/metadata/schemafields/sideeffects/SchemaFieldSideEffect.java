package com.linkedin.metadata.schemafields.sideeffects;

import static com.linkedin.metadata.Constants.APP_SOURCE;
import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.DOMAINS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SCHEMA_FIELD_ALIASES_ASPECT;
import static com.linkedin.metadata.Constants.SCHEMA_FIELD_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SCHEMA_FIELD_KEY_ASPECT;
import static com.linkedin.metadata.Constants.SCHEMA_METADATA_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.SYSTEM_UPDATE_SOURCE;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.Ownership;
import com.linkedin.common.Status;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.domain.Domains;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MCPSideEffect;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.ebean.batch.DeleteItemImpl;
import com.linkedin.metadata.key.SchemaFieldKey;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.metadata.utils.SchemaFieldUtils;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.schema.SchemaField;
import com.linkedin.schema.SchemaFieldArray;
import com.linkedin.schema.SchemaMetadata;
import com.linkedin.schemafield.SchemaFieldAliases;
import com.linkedin.util.Pair;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Getter
@Setter
@Accessors(chain = true)
public class SchemaFieldSideEffect extends MCPSideEffect {
  @Nonnull private AspectPluginConfig config;

  /**
   * When true, mirror dataset {@code domains} onto each schemaField (upsert + cascade delete).
   *
   * <p>Turning this off stops further live mirroring. Re-run {@code
   * GenerateSchemaFieldsFromSchemaMetadata} after enabling to backfill; disabling does not delete
   * leftover field aspects.
   */
  private boolean domainEnabled;

  /**
   * When true, mirror dataset {@code ownership} onto each schemaField (upsert + cascade delete).
   *
   * <p>Same enable/disable behavior as {@link #domainEnabled}.
   */
  private boolean ownershipEnabled;

  /** Factories for mirrored aspects — single place to add a third mirrored aspect. */
  private static final Map<String, Function<DataMap, RecordTemplate>> MIRROR_FACTORIES =
      Map.of(
          DOMAINS_ASPECT_NAME, Domains::new,
          OWNERSHIP_ASPECT_NAME, Ownership::new);

  private record MirrorAspectPolicy(
      @Nonnull String aspectName, @Nonnull Class<? extends RecordTemplate> aspectClass) {}

  @Nonnull
  private List<MirrorAspectPolicy> enabledMirrorPolicies() {
    List<MirrorAspectPolicy> policies = new ArrayList<>();
    if (domainEnabled) {
      policies.add(new MirrorAspectPolicy(DOMAINS_ASPECT_NAME, Domains.class));
    }
    if (ownershipEnabled) {
      policies.add(new MirrorAspectPolicy(OWNERSHIP_ASPECT_NAME, Ownership.class));
    }
    return policies;
  }

  @Override
  protected Stream<ChangeMCP> applyMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.of();
  }

  /**
   * Handle delete of dataset schema metadata
   *
   * @param mclItems MCL items generated from committing the MCP
   * @param retrieverContext accessors for aspect and graph data
   * @return
   */
  @Override
  protected Stream<MCPItem> postMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<MCLItem> mclItems,
      @Nonnull RetrieverContext retrieverContext) {

    final Map<Boolean, List<MCLItem>> bySnapshot =
        mclItems.stream().collect(Collectors.partitioningBy(SchemaFieldSideEffect::isSnapshotItem));
    final List<MCLItem> liveItems = bySnapshot.get(false);

    // fetch existing aspects, if not already in the batch just committed
    Map<Urn, Map<String, Aspect>> aspectData =
        fetchRequiredAspects(
            operationContext, liveItems, requiredAspects(), retrieverContext.getAspectRetriever());

    return Stream.of(
            processUpserts(liveItems, aspectData, retrieverContext),
            processDelete(liveItems, aspectData, retrieverContext),
            mirrorSnapshotStatus(
                operationContext, bySnapshot.get(true), retrieverContext.getAspectRetriever()))
        .flatMap(s -> s);
  }

  /**
   * Version snapshots opt in for {@code status} only (see {@link #mirrorSnapshotStatus}): the other
   * aspects of a snapshot's columns were copied when it was created and never change.
   */
  @Override
  protected boolean appliesToVersionSnapshots() {
    return true;
  }

  private static boolean isSnapshotItem(@Nonnull final MCLItem item) {
    return VersionSnapshotMarker.isSnapshotEvent(
        item.getUrn(), item.getSystemMetadata(), item.getPreviousSystemMetadata());
  }

  /**
   * Soft-deletes or restores a dataset snapshot's column copies along with it. Only columns that
   * already have a copy are written: a snapshot must not gain columns. Restoring the snapshot
   * restores every copy, also one that was soft-deleted on its own.
   */
  private static Stream<ChangeMCP> mirrorSnapshotStatus(
      @Nonnull final OperationFingerprint operationContext,
      @Nonnull final List<MCLItem> snapshotItems,
      @Nonnull final AspectRetriever aspectRetriever) {
    return snapshotItems.stream()
        .filter(SchemaFieldSideEffect::changesSnapshotStatus)
        .flatMap(
            item ->
                columnCopies(operationContext, item.getUrn(), aspectRetriever).stream()
                    .map(
                        columnCopy ->
                            buildSchemaFieldStatusMCPs(
                                columnCopy,
                                isRemoved(item),
                                item.getAuditStamp(),
                                withoutMarker(item.getSystemMetadata()),
                                aspectRetriever)));
  }

  /** False for the first, live status of a new snapshot: its column copies are live already. */
  private static boolean changesSnapshotStatus(@Nonnull final MCLItem item) {
    final boolean isDatasetStatus =
        DATASET_ENTITY_NAME.equals(item.getUrn().getEntityType())
            && STATUS_ASPECT_NAME.equals(item.getAspectName());
    return isDatasetStatus && (isRemoved(item) || item.getPreviousRecordTemplate() != null);
  }

  /** A deleted status aspect means the dataset is live again. */
  private static boolean isRemoved(@Nonnull final MCLItem statusItem) {
    return statusItem.getRecordTemplate() != null && statusItem.getAspect(Status.class).isRemoved();
  }

  /**
   * The dataset snapshot's system metadata for a write to one of its columns. A marker names the
   * URN of its own row, so the snapshot's would be rejected on a column; the column's own marker is
   * put back from its key row when the write is applied.
   */
  @Nonnull
  private static SystemMetadata withoutMarker(@Nullable final SystemMetadata snapshotMetadata) {
    if (snapshotMetadata == null) {
      return SystemMetadataUtils.createDefaultSystemMetadata();
    }
    return VersionSnapshotMarker.strip(
        GenericRecordUtils.copy(snapshotMetadata, SystemMetadata.class));
  }

  /** The columns of a dataset snapshot that have a copy, told by the marker on their key row. */
  @Nonnull
  private static Set<Urn> columnCopies(
      @Nonnull final OperationFingerprint operationContext,
      @Nonnull final Urn snapshotUrn,
      @Nonnull final AspectRetriever aspectRetriever) {
    final Aspect schemaMetadata =
        aspectRetriever.getLatestAspectObject(
            operationContext, snapshotUrn, SCHEMA_METADATA_ASPECT_NAME);
    if (schemaMetadata == null) {
      return Set.of();
    }
    final Map<Urn, Set<String>> keyRows =
        SchemaFieldUtils.namedSchemaFieldUrns(snapshotUrn, schemaMetadata.data()).stream()
            .collect(Collectors.toMap(column -> column, column -> Set.of(SCHEMA_FIELD_KEY_ASPECT)));
    if (keyRows.isEmpty()) {
      return Set.of();
    }
    final Map<Urn, Map<String, SystemAspect>> stored =
        aspectRetriever.getLatestSystemAspects(operationContext, keyRows);
    return keyRows.keySet().stream()
        .filter(
            column -> {
              final SystemAspect key =
                  stored.getOrDefault(column, Map.of()).get(SCHEMA_FIELD_KEY_ASPECT);
              return key != null
                  && VersionSnapshotMarker.isSnapshotWrite(column, key.getSystemMetadata());
            })
        .collect(Collectors.toSet());
  }

  @Nonnull
  private Set<String> requiredAspects() {
    Set<String> aspects = new HashSet<>();
    aspects.add(SCHEMA_METADATA_ASPECT_NAME);
    aspects.add(STATUS_ASPECT_NAME);
    enabledMirrorPolicies().forEach(policy -> aspects.add(policy.aspectName()));
    return aspects;
  }

  private Stream<MCPItem> processDelete(
      Collection<MCLItem> mclItems,
      Map<Urn, Map<String, Aspect>> aspectData,
      @Nonnull RetrieverContext retrieverContext) {

    List<MCLItem> schemaMetadataDeletes =
        mclItems.stream()
            .filter(
                item ->
                    ChangeType.DELETE.equals(item.getChangeType())
                        && DATASET_ENTITY_NAME.equals(item.getUrn().getEntityType())
                        && SCHEMA_METADATA_ASPECT_NAME.equals(item.getAspectName()))
            .collect(Collectors.toList());

    Stream<MCPItem> schemaMetadataSchemaFieldMCPs =
        schemaMetadataDeletes.stream()
            .flatMap(
                item ->
                    buildSchemaMetadataSchemaFieldDeleteMCPs(
                        item, retrieverContext.getAspectRetriever()));

    List<MCLItem> statusDeletes =
        mclItems.stream()
            .filter(
                item ->
                    ChangeType.DELETE.equals(item.getChangeType())
                        && DATASET_ENTITY_NAME.equals(item.getUrn().getEntityType())
                        && STATUS_ASPECT_NAME.equals(item.getAspectName()))
            .collect(Collectors.toList());

    final Stream<MCPItem> statusSchemaFieldMCPs;
    if (statusDeletes.isEmpty()) {
      statusSchemaFieldMCPs = Stream.empty();
    } else {
      statusSchemaFieldMCPs =
          statusDeletes.stream()
              .flatMap(
                  item ->
                      buildStatusSchemaFieldDeleteMCPs(
                          item,
                          Optional.ofNullable(
                                  aspectData
                                      .getOrDefault(item.getUrn(), Map.of())
                                      .get(SCHEMA_METADATA_ASPECT_NAME))
                              .map(aspect -> new SchemaMetadata(aspect.data()))
                              .orElse(null),
                          retrieverContext.getAspectRetriever()));
    }

    Stream<MCPItem> mirroredAspectDeletes =
        enabledMirrorPolicies().stream()
            .flatMap(
                policy ->
                    buildMirroredAspectDeleteMCPs(
                        mclItems,
                        aspectData,
                        policy.aspectName(),
                        retrieverContext.getAspectRetriever()));

    return Stream.of(schemaMetadataSchemaFieldMCPs, statusSchemaFieldMCPs, mirroredAspectDeletes)
        .flatMap(s -> s);
  }

  private Stream<ChangeMCP> processUpserts(
      Collection<MCLItem> mclItems,
      Map<Urn, Map<String, Aspect>> aspectData,
      @Nonnull RetrieverContext retrieverContext) {

    Map<Urn, Set<String>> batchMCPAspectNames =
        mclItems.stream()
            .filter(item -> item.getChangeType() != ChangeType.DELETE)
            .collect(
                Collectors.groupingBy(
                    MCLItem::getUrn,
                    Collectors.mapping(MCLItem::getAspectName, Collectors.toSet())));

    Stream<ChangeMCP> schemaFieldSideEffects =
        mclItems.stream()
            .filter(
                changeMCP ->
                    changeMCP.getChangeType() != ChangeType.DELETE
                        && DATASET_ENTITY_NAME.equals(changeMCP.getUrn().getEntityType())
                        && Constants.SCHEMA_METADATA_ASPECT_NAME.equals(changeMCP.getAspectName()))
            .flatMap(
                // Build schemaField Keys and Aliases
                item ->
                    optimizedKeyAspectMCPsConcat(
                        buildSchemaFieldKeyMCPs(
                            item, aspectData, retrieverContext.getAspectRetriever()),
                        buildSchemaFieldAliasesMCPs(item, retrieverContext.getAspectRetriever())));

    Stream<ChangeMCP> statusSideEffects =
        mclItems.stream()
            .filter(
                changeMCP ->
                    changeMCP.getChangeType() != ChangeType.DELETE
                        && DATASET_ENTITY_NAME.equals(changeMCP.getUrn().getEntityType())
                        && Constants.STATUS_ASPECT_NAME.equals(changeMCP.getAspectName())
                        // if present, already computed above
                        && !batchMCPAspectNames
                            .getOrDefault(changeMCP.getUrn(), Set.of())
                            .contains(Constants.SCHEMA_METADATA_ASPECT_NAME))
            .flatMap(
                item ->
                    mirrorStatusAspect(item, aspectData, retrieverContext.getAspectRetriever()));

    Stream<ChangeMCP> changedFieldStatusSideEffects =
        mclItems.stream()
            .filter(
                changeMCP ->
                    changeMCP.getChangeType() != ChangeType.DELETE
                        && DATASET_ENTITY_NAME.equals(changeMCP.getUrn().getEntityType())
                        && SCHEMA_METADATA_ASPECT_NAME.equals(changeMCP.getAspectName())
                        && changeMCP.getPreviousRecordTemplate() != null)
            .flatMap(
                item ->
                    buildChangedSchemaFieldStatusAspects(
                        item, aspectData, retrieverContext.getAspectRetriever()));

    Stream<ChangeMCP> mirroredAspectSideEffects =
        enabledMirrorPolicies().stream()
            .flatMap(
                policy ->
                    mirrorAspectUpserts(
                        mclItems,
                        aspectData,
                        policy.aspectName(),
                        policy.aspectClass(),
                        retrieverContext.getAspectRetriever()));

    return optimizedKeyAspectMCPsConcat(
        Stream.of(schemaFieldSideEffects, statusSideEffects, mirroredAspectSideEffects)
            .flatMap(s -> s),
        changedFieldStatusSideEffects);
  }

  /**
   * Copy aspect from dataset to schema fields
   *
   * @param parentDatasetStatusItem dataset mcp item
   * @param aspectRetriever aspectRetriever context
   * @return side effect schema field aspects
   */
  private static Stream<ChangeMCP> mirrorStatusAspect(
      BatchItem parentDatasetStatusItem,
      Map<Urn, Map<String, Aspect>> aspectData,
      @Nonnull AspectRetriever aspectRetriever) {

    SchemaMetadata schemaMetadata =
        Optional.ofNullable(
                aspectData
                    .getOrDefault(parentDatasetStatusItem.getUrn(), Map.of())
                    .getOrDefault(Constants.SCHEMA_METADATA_ASPECT_NAME, null))
            .map(aspect -> new SchemaMetadata(aspect.data()))
            .orElse(null);

    if (schemaMetadata != null) {
      return schemaMetadata.getFields().stream()
          .map(
              schemaField -> {
                Boolean removed =
                    parentDatasetStatusItem.getRecordTemplate() != null
                        ? parentDatasetStatusItem.getAspect(Status.class).isRemoved()
                        : null;
                return buildSchemaFieldStatusMCPs(
                    SchemaFieldUtils.generateSchemaFieldUrn(
                        parentDatasetStatusItem.getUrn(), schemaField),
                    removed,
                    parentDatasetStatusItem.getAuditStamp(),
                    parentDatasetStatusItem.getSystemMetadata(),
                    aspectRetriever);
              });
    }

    return Stream.empty();
  }

  /**
   * Build a schema field status MCP based on the input status from the dataset
   *
   * @param schemaFieldUrn schema fields's urn
   * @param removed removed status
   * @param datasetAuditStamp origin audit stamp
   * @param datasetSystemMetadata origin system metadata
   * @param aspectRetriever aspect retriever
   * @return stream of status aspects for schema fields
   */
  public static ChangeMCP buildSchemaFieldStatusMCPs(
      Urn schemaFieldUrn,
      @Nullable Boolean removed,
      AuditStamp datasetAuditStamp,
      SystemMetadata datasetSystemMetadata,
      @Nonnull AspectRetriever aspectRetriever) {
    return ChangeItemImpl.builder()
        .urn(schemaFieldUrn)
        .changeType(ChangeType.UPSERT)
        .aspectName(STATUS_ASPECT_NAME)
        .recordTemplate(new Status().setRemoved(removed != null ? removed : false))
        .auditStamp(datasetAuditStamp)
        .systemMetadata(GenericRecordUtils.copy(datasetSystemMetadata, SystemMetadata.class))
        .build(aspectRetriever);
  }

  /**
   * Soft-delete every schemaField whose URN the previous schemaMetadata produced but the new one no
   * longer does, and un-delete fields that reappear when the dataset has no stored status.
   *
   * <p>This compares the exact (case-sensitive) schemaField URNs of both versions instead of using
   * timeline change events: the timeline reports a renamed field, a case-only change ({@code
   * CUSTOMER_ID} to {@code customer_id}) or a v2 field path that moved with a type change as a
   * MODIFY, so the old schemaField entity would otherwise stay live next to the new one. Field
   * paths that differ only by case are distinct columns in several databases (quoted identifiers),
   * so they must never be matched case-insensitively here.
   *
   * <p>The v1 (downgraded) URN of every current field counts as present, because {@link
   * SchemaFieldUtils#getSchemaFieldAliases} keeps it as an alias of the v2 field and lineage often
   * refers to it.
   */
  private static Stream<ChangeMCP> buildChangedSchemaFieldStatusAspects(
      @Nonnull final MCLItem parentDatasetSchemaMetadataItem,
      @Nonnull final Map<Urn, Map<String, Aspect>> aspectData,
      @Nonnull AspectRetriever aspectRetriever) {
    final Urn datasetUrn = parentDatasetSchemaMetadataItem.getUrn();
    final SchemaFieldArray currentFields =
        parentDatasetSchemaMetadataItem.getAspect(SchemaMetadata.class).getFields();
    final Set<Urn> previousFieldUrns =
        parentDatasetSchemaMetadataItem.getPreviousAspect(SchemaMetadata.class).getFields().stream()
            .map(field -> SchemaFieldUtils.generateSchemaFieldUrn(datasetUrn, field))
            .collect(Collectors.toCollection(LinkedHashSet::new));
    final Set<Urn> currentFieldUrns = new HashSet<>();
    currentFields.forEach(
        field -> {
          currentFieldUrns.add(SchemaFieldUtils.generateSchemaFieldUrn(datasetUrn, field));
          currentFieldUrns.add(
              SchemaFieldUtils.generateSchemaFieldUrn(
                  datasetUrn, SchemaFieldUtils.downgradeFieldPath(field)));
        });

    final Stream<Urn> removedFieldUrns =
        previousFieldUrns.stream().filter(fieldUrn -> !currentFieldUrns.contains(fieldUrn));

    // When the dataset has a status aspect, buildSchemaFieldKeyMCPsStatic mirrors it onto every
    // current field. Without one nothing would reset a field that was soft-deleted when it left
    // the schema and has now come back (A -> a -> A), so mark newly present fields live here.
    final boolean datasetHasStatus =
        aspectData.getOrDefault(datasetUrn, Map.of()).containsKey(STATUS_ASPECT_NAME);
    final Stream<Urn> reappearedFieldUrns =
        datasetHasStatus
            ? Stream.empty()
            : currentFields.stream()
                .map(field -> SchemaFieldUtils.generateSchemaFieldUrn(datasetUrn, field))
                .filter(fieldUrn -> !previousFieldUrns.contains(fieldUrn))
                .distinct();

    return Stream.concat(
        removedFieldUrns.map(
            fieldUrn ->
                buildSchemaFieldStatusMCPs(
                    fieldUrn,
                    true,
                    parentDatasetSchemaMetadataItem.getAuditStamp(),
                    parentDatasetSchemaMetadataItem.getSystemMetadata(),
                    aspectRetriever)),
        reappearedFieldUrns.map(
            fieldUrn ->
                buildSchemaFieldStatusMCPs(
                    fieldUrn,
                    false,
                    parentDatasetSchemaMetadataItem.getAuditStamp(),
                    parentDatasetSchemaMetadataItem.getSystemMetadata(),
                    aspectRetriever)));
  }

  /**
   * Expand dataset schemaMetadata to schemaFields, and when domain/ownership inheritance is on,
   * also apply already-stored parent domains/ownership (same pattern as status-before-schema).
   */
  private Stream<ChangeMCP> buildSchemaFieldKeyMCPs(
      MCLItem parentDatasetMetadataSchemaItem,
      Map<Urn, Map<String, Aspect>> aspectData,
      @Nonnull AspectRetriever aspectRetriever) {

    Stream<ChangeMCP> base =
        buildSchemaFieldKeyMCPsStatic(parentDatasetMetadataSchemaItem, aspectData, aspectRetriever);

    Stream<ChangeMCP> mirroredFromStored =
        enabledMirrorPolicies().stream()
            .flatMap(
                policy ->
                    mirrorStoredAspectOntoFields(
                        parentDatasetMetadataSchemaItem,
                        aspectData,
                        policy.aspectName(),
                        aspectRetriever));

    return Stream.concat(base, mirroredFromStored);
  }

  private static Stream<ChangeMCP> buildSchemaFieldKeyMCPsStatic(
      MCLItem parentDatasetMetadataSchemaItem,
      Map<Urn, Map<String, Aspect>> aspectData,
      @Nonnull AspectRetriever aspectRetriever) {

    Stream<ChangeMCP> schemaFieldKeys =
        buildSchemaFieldKeyMCPs(parentDatasetMetadataSchemaItem, aspectRetriever);

    // Handle case where dataset status created before schema metadata
    final Stream<ChangeMCP> statusSideEffects;
    if (aspectData
        .getOrDefault(parentDatasetMetadataSchemaItem.getUrn(), Map.of())
        .containsKey(STATUS_ASPECT_NAME)) {
      Status status =
          new Status(
              aspectData
                  .get(parentDatasetMetadataSchemaItem.getUrn())
                  .get(STATUS_ASPECT_NAME)
                  .data());

      ChangeItemImpl datasetStatusItem =
          ChangeItemImpl.builder()
              .changeType(ChangeType.UPSERT)
              .urn(parentDatasetMetadataSchemaItem.getUrn())
              .aspectName(STATUS_ASPECT_NAME)
              .entitySpec(parentDatasetMetadataSchemaItem.getEntitySpec())
              .aspectSpec(
                  parentDatasetMetadataSchemaItem.getEntitySpec().getAspectSpec(STATUS_ASPECT_NAME))
              .recordTemplate(status)
              .auditStamp(parentDatasetMetadataSchemaItem.getAuditStamp())
              .systemMetadata(
                  GenericRecordUtils.copy(
                      parentDatasetMetadataSchemaItem.getSystemMetadata(), SystemMetadata.class))
              .build(aspectRetriever);
      statusSideEffects = mirrorStatusAspect(datasetStatusItem, aspectData, aspectRetriever);
    } else {
      statusSideEffects = Stream.empty();
    }

    return optimizedKeyAspectMCPsConcat(schemaFieldKeys, statusSideEffects);
  }

  /**
   * Given a dataset's metadata schema item, generate schema field key aspects
   *
   * @param parentDatasetMetadataSchemaItem dataset's metadata schema MCP
   * @param aspectRetriever retriever
   * @return stream of schema field MCPs for its key aspect
   */
  private static Stream<ChangeMCP> buildSchemaFieldKeyMCPs(
      @Nonnull MCLItem parentDatasetMetadataSchemaItem, @Nonnull AspectRetriever aspectRetriever) {

    SystemMetadata systemMetadata = parentDatasetMetadataSchemaItem.getSystemMetadata();
    SchemaMetadata schemaMetadata = parentDatasetMetadataSchemaItem.getAspect(SchemaMetadata.class);
    SchemaMetadata previousSchemaMetadata =
        parentDatasetMetadataSchemaItem.getPreviousRecordTemplate() != null
            ? parentDatasetMetadataSchemaItem.getPreviousAspect(SchemaMetadata.class)
            : null;

    return schemaMetadata.getFields().stream()
        .filter(
            schemaField ->
                shouldProcessFieldOnSchemaMetadataChange(
                    parentDatasetMetadataSchemaItem.getChangeType(),
                    previousSchemaMetadata,
                    schemaField,
                    systemMetadata))
        .map(
            schemaField ->
                ChangeItemImpl.builder()
                    .urn(
                        SchemaFieldUtils.generateSchemaFieldUrn(
                            parentDatasetMetadataSchemaItem.getUrn(), schemaField))
                    .changeType(ChangeType.UPSERT)
                    .aspectName(SCHEMA_FIELD_KEY_ASPECT)
                    .recordTemplate(
                        new SchemaFieldKey()
                            .setFieldPath(schemaField.getFieldPath())
                            .setParent(parentDatasetMetadataSchemaItem.getUrn()))
                    .auditStamp(parentDatasetMetadataSchemaItem.getAuditStamp())
                    .systemMetadata(
                        GenericRecordUtils.copy(
                            parentDatasetMetadataSchemaItem.getSystemMetadata(),
                            SystemMetadata.class))
                    .build(aspectRetriever));
  }

  /**
   * Given a dataset's metadata schema item, generate schema field alias aspects
   *
   * @param parentDatasetMetadataSchemaItem dataset's metadata schema MCP
   * @param aspectRetriever retriever
   * @return stream of schema field aliases for its key aspect
   */
  private static Stream<ChangeMCP> buildSchemaFieldAliasesMCPs(
      @Nonnull MCLItem parentDatasetMetadataSchemaItem, @Nonnull AspectRetriever aspectRetriever) {

    SystemMetadata systemMetadata = parentDatasetMetadataSchemaItem.getSystemMetadata();
    SchemaMetadata schemaMetadata = parentDatasetMetadataSchemaItem.getAspect(SchemaMetadata.class);
    SchemaMetadata previousSchemaMetadata =
        parentDatasetMetadataSchemaItem.getPreviousRecordTemplate() != null
            ? parentDatasetMetadataSchemaItem.getPreviousAspect(SchemaMetadata.class)
            : null;

    return schemaMetadata.getFields().stream()
        .filter(
            schemaField ->
                ChangeType.RESTATE.equals(parentDatasetMetadataSchemaItem.getChangeType())
                    || previousSchemaMetadata == null
                    || !previousSchemaMetadata.getFields().equals(schemaMetadata.getFields())
                    // system update pass through
                    || isSystemUpdate(systemMetadata))
        .map(
            schemaField -> {
              Set<Urn> currentAliases =
                  SchemaFieldUtils.getSchemaFieldAliases(
                      parentDatasetMetadataSchemaItem.getUrn(), schemaMetadata, schemaField);
              Set<Urn> previousAliases =
                  previousSchemaMetadata == null
                      ? Set.of()
                      : SchemaFieldUtils.getSchemaFieldAliases(
                          parentDatasetMetadataSchemaItem.getUrn(),
                          previousSchemaMetadata,
                          schemaField);

              boolean forceUpdate =
                  isSystemUpdate(systemMetadata)
                      || ChangeType.RESTATE.equals(parentDatasetMetadataSchemaItem.getChangeType());
              if (!previousAliases.equals(currentAliases) || forceUpdate) {
                return ChangeItemImpl.builder()
                    .urn(
                        SchemaFieldUtils.generateSchemaFieldUrn(
                            parentDatasetMetadataSchemaItem.getUrn(), schemaField))
                    .changeType(ChangeType.UPSERT)
                    .aspectName(SCHEMA_FIELD_ALIASES_ASPECT)
                    .recordTemplate(
                        new SchemaFieldAliases().setAliases(new UrnArray(currentAliases)))
                    .auditStamp(parentDatasetMetadataSchemaItem.getAuditStamp())
                    .systemMetadata(
                        GenericRecordUtils.copy(
                            parentDatasetMetadataSchemaItem.getSystemMetadata(),
                            SystemMetadata.class))
                    .build(aspectRetriever);
              }

              return (ChangeMCP) null;
            })
        .filter(Objects::nonNull);
  }

  /**
   * Given a delete MCL for a dataset's schema metadata, generate delete MCPs for the schemaField
   * aspects
   *
   * @param parentDatasetSchemaMetadataDelete the dataset's MCL from a metadata schema delete
   * @param aspectRetriever retriever context
   * @return follow-up deletes for the schema field
   */
  public static Stream<MCPItem> buildSchemaMetadataSchemaFieldDeleteMCPs(
      @Nonnull MCLItem parentDatasetSchemaMetadataDelete,
      @Nonnull AspectRetriever aspectRetriever) {

    EntityRegistry entityRegistry = aspectRetriever.getEntityRegistry();
    Urn datasetUrn = parentDatasetSchemaMetadataDelete.getUrn();
    SchemaMetadata parentDatasetSchemaMetadata =
        parentDatasetSchemaMetadataDelete.getPreviousAspect(SchemaMetadata.class);

    return parentDatasetSchemaMetadata.getFields().stream()
        .flatMap(
            schemaField ->
                entityRegistry.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME).getAspectSpecs().stream()
                    .map(
                        aspectSpec ->
                            DeleteItemImpl.builder()
                                .urn(
                                    SchemaFieldUtils.generateSchemaFieldUrn(
                                        datasetUrn, schemaField))
                                .aspectName(aspectSpec.getName())
                                .auditStamp(parentDatasetSchemaMetadataDelete.getAuditStamp())
                                .entitySpec(entityRegistry.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                                .aspectSpec(aspectSpec)
                                .build(aspectRetriever)));
  }

  public static Stream<MCPItem> buildStatusSchemaFieldDeleteMCPs(
      @Nonnull MCLItem parentDatasetStatusDelete,
      @Nullable SchemaMetadata parentDatasetSchemaMetadata,
      @Nonnull AspectRetriever aspectRetriever) {

    if (parentDatasetSchemaMetadata == null) {
      return Stream.empty();
    } else {
      EntityRegistry entityRegistry = aspectRetriever.getEntityRegistry();
      return parentDatasetSchemaMetadata.getFields().stream()
          .map(
              schemaField ->
                  DeleteItemImpl.builder()
                      .urn(
                          SchemaFieldUtils.generateSchemaFieldUrn(
                              parentDatasetStatusDelete.getUrn(), schemaField))
                      .aspectName(STATUS_ASPECT_NAME)
                      .auditStamp(parentDatasetStatusDelete.getAuditStamp())
                      .entitySpec(entityRegistry.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                      .aspectSpec(parentDatasetStatusDelete.getAspectSpec())
                      .build(aspectRetriever));
    }
  }

  private static Stream<ChangeMCP> mirrorAspectUpserts(
      Collection<MCLItem> mclItems,
      Map<Urn, Map<String, Aspect>> aspectData,
      @Nonnull String aspectName,
      @Nonnull Class<? extends RecordTemplate> aspectClass,
      @Nonnull AspectRetriever aspectRetriever) {

    // Always fan out parent domains/ownership upserts to every current field. Do not skip when
    // schemaMetadata is co-batched: the schemaMetadata path only mirrors onto new fields (or
    // RESTATE/system-update), so skipping here would leave existing fields with stale mirrors.
    return mclItems.stream()
        .filter(
            changeMCP ->
                changeMCP.getChangeType() != ChangeType.DELETE
                    && DATASET_ENTITY_NAME.equals(changeMCP.getUrn().getEntityType())
                    && aspectName.equals(changeMCP.getAspectName()))
        .flatMap(
            item ->
                mirrorRecordAspectOntoFields(
                    item.getUrn(),
                    item.getAspect(aspectClass),
                    aspectName,
                    aspectData,
                    item.getAuditStamp(),
                    item.getSystemMetadata(),
                    aspectRetriever));
  }

  private static Stream<ChangeMCP> mirrorStoredAspectOntoFields(
      MCLItem parentDatasetMetadataSchemaItem,
      Map<Urn, Map<String, Aspect>> aspectData,
      @Nonnull String aspectName,
      @Nonnull AspectRetriever aspectRetriever) {

    Aspect stored =
        aspectData.getOrDefault(parentDatasetMetadataSchemaItem.getUrn(), Map.of()).get(aspectName);
    if (stored == null) {
      return Stream.empty();
    }
    RecordTemplate record = toRecordTemplate(aspectName, stored);
    if (record == null) {
      return Stream.empty();
    }

    // Prefer the schema from the schemaMetadata MCL itself (same as key generation). Fall back to
    // aspectData when the item is not a schemaMetadata MCL.
    SchemaMetadata schemaMetadata =
        SCHEMA_METADATA_ASPECT_NAME.equals(parentDatasetMetadataSchemaItem.getAspectName())
            ? parentDatasetMetadataSchemaItem.getAspect(SchemaMetadata.class)
            : Optional.ofNullable(
                    aspectData
                        .getOrDefault(parentDatasetMetadataSchemaItem.getUrn(), Map.of())
                        .getOrDefault(SCHEMA_METADATA_ASPECT_NAME, null))
                .map(aspect -> new SchemaMetadata(aspect.data()))
                .orElse(null);
    if (schemaMetadata == null || !schemaMetadata.hasFields()) {
      return Stream.empty();
    }

    SchemaMetadata previousSchemaMetadata =
        parentDatasetMetadataSchemaItem.getPreviousRecordTemplate() != null
            ? parentDatasetMetadataSchemaItem.getPreviousAspect(SchemaMetadata.class)
            : null;
    SystemMetadata systemMetadata = parentDatasetMetadataSchemaItem.getSystemMetadata();

    // Match key-aspect filtering: only new fields on routine upserts; full fan-out on RESTATE /
    // system update (enable backfill).
    return schemaMetadata.getFields().stream()
        .filter(
            schemaField ->
                shouldProcessFieldOnSchemaMetadataChange(
                    parentDatasetMetadataSchemaItem.getChangeType(),
                    previousSchemaMetadata,
                    schemaField,
                    systemMetadata))
        .map(
            schemaField ->
                ChangeItemImpl.builder()
                    .urn(
                        SchemaFieldUtils.generateSchemaFieldUrn(
                            parentDatasetMetadataSchemaItem.getUrn(), schemaField))
                    .changeType(ChangeType.UPSERT)
                    .aspectName(aspectName)
                    .recordTemplate(copyAspectRecord(aspectName, record))
                    .auditStamp(parentDatasetMetadataSchemaItem.getAuditStamp())
                    .systemMetadata(GenericRecordUtils.copy(systemMetadata, SystemMetadata.class))
                    .build(aspectRetriever));
  }

  /**
   * Whether a schemaMetadata change should process this field for key materialization or
   * stored-aspect mirroring: skip unchanged fields on routine upserts; process all on RESTATE /
   * system update.
   */
  private static boolean shouldProcessFieldOnSchemaMetadataChange(
      ChangeType changeType,
      @Nullable SchemaMetadata previousSchemaMetadata,
      SchemaField schemaField,
      @Nullable SystemMetadata systemMetadata) {
    return ChangeType.RESTATE.equals(changeType)
        || previousSchemaMetadata == null
        || !previousSchemaMetadata.getFields().contains(schemaField)
        || isSystemUpdate(systemMetadata);
  }

  @Nullable
  private static RecordTemplate toRecordTemplate(
      @Nonnull String aspectName, @Nonnull Aspect stored) {
    Function<DataMap, RecordTemplate> factory = MIRROR_FACTORIES.get(aspectName);
    return factory == null ? null : factory.apply(new DataMap(stored.data()));
  }

  /**
   * Per-field copy of a mirrored aspect. Mutation hooks (e.g. DomainsSyncMutationHook,
   * OwnershipOwnerTypes) mutate RecordTemplates in place; sharing one instance across field MCPs
   * would let processing field N corrupt field N+1 (and the parent proposal).
   */
  @Nullable
  private static RecordTemplate copyAspectRecord(
      @Nonnull String aspectName, @Nonnull RecordTemplate aspectRecord) {
    Function<DataMap, RecordTemplate> factory = MIRROR_FACTORIES.get(aspectName);
    return factory == null ? aspectRecord : factory.apply(new DataMap(aspectRecord.data()));
  }

  private static Stream<ChangeMCP> mirrorRecordAspectOntoFields(
      @Nonnull Urn parentUrn,
      @Nullable RecordTemplate aspectRecord,
      @Nonnull String aspectName,
      Map<Urn, Map<String, Aspect>> aspectData,
      AuditStamp auditStamp,
      SystemMetadata systemMetadata,
      @Nonnull AspectRetriever aspectRetriever) {

    if (aspectRecord == null) {
      return Stream.empty();
    }

    SchemaMetadata schemaMetadata =
        Optional.ofNullable(
                aspectData
                    .getOrDefault(parentUrn, Map.of())
                    .getOrDefault(SCHEMA_METADATA_ASPECT_NAME, null))
            .map(aspect -> new SchemaMetadata(aspect.data()))
            .orElse(null);

    if (schemaMetadata == null) {
      return Stream.empty();
    }

    // Parent domains/ownership change: fan out to every current field (aspect content changed).
    return schemaMetadata.getFields().stream()
        .map(
            schemaField ->
                ChangeItemImpl.builder()
                    .urn(SchemaFieldUtils.generateSchemaFieldUrn(parentUrn, schemaField))
                    .changeType(ChangeType.UPSERT)
                    .aspectName(aspectName)
                    .recordTemplate(copyAspectRecord(aspectName, aspectRecord))
                    .auditStamp(auditStamp)
                    .systemMetadata(GenericRecordUtils.copy(systemMetadata, SystemMetadata.class))
                    .build(aspectRetriever));
  }

  private static Stream<MCPItem> buildMirroredAspectDeleteMCPs(
      Collection<MCLItem> mclItems,
      Map<Urn, Map<String, Aspect>> aspectData,
      @Nonnull String aspectName,
      @Nonnull AspectRetriever aspectRetriever) {

    return mclItems.stream()
        .filter(
            item ->
                ChangeType.DELETE.equals(item.getChangeType())
                    && DATASET_ENTITY_NAME.equals(item.getUrn().getEntityType())
                    && aspectName.equals(item.getAspectName()))
        .flatMap(
            item -> {
              SchemaMetadata schemaMetadata =
                  Optional.ofNullable(
                          aspectData
                              .getOrDefault(item.getUrn(), Map.of())
                              .get(SCHEMA_METADATA_ASPECT_NAME))
                      .map(aspect -> new SchemaMetadata(aspect.data()))
                      .orElse(null);
              if (schemaMetadata == null) {
                return Stream.empty();
              }
              EntityRegistry entityRegistry = aspectRetriever.getEntityRegistry();
              AspectSpec aspectSpec =
                  entityRegistry.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME).getAspectSpec(aspectName);
              if (aspectSpec == null) {
                return Stream.empty();
              }
              return schemaMetadata.getFields().stream()
                  .map(
                      schemaField ->
                          (MCPItem)
                              DeleteItemImpl.builder()
                                  .urn(
                                      SchemaFieldUtils.generateSchemaFieldUrn(
                                          item.getUrn(), schemaField))
                                  .aspectName(aspectName)
                                  .auditStamp(item.getAuditStamp())
                                  .entitySpec(
                                      entityRegistry.getEntitySpec(SCHEMA_FIELD_ENTITY_NAME))
                                  .aspectSpec(aspectSpec)
                                  .build(aspectRetriever));
            });
  }

  /**
   * Fetch missing aspects if not already in the batch
   *
   * @param mclItems batch mcps
   * @param aspectRetriever aspect retriever
   * @return required aspects for the side effect processing
   */
  private static Map<Urn, Map<String, Aspect>> fetchRequiredAspects(
      OperationFingerprint operationContext,
      Collection<MCLItem> mclItems,
      Set<String> requiredAspectNames,
      AspectRetriever aspectRetriever) {
    Map<Urn, Map<String, Aspect>> aspectData = new HashMap<>();

    // Aspects included data in batch
    mclItems.stream()
        .filter(item -> item.getRecordTemplate() != null)
        .forEach(
            item ->
                aspectData
                    .computeIfAbsent(item.getUrn(), k -> new HashMap<>())
                    .put(item.getAspectName(), new Aspect(item.getRecordTemplate().data())));

    // Aspect to fetch
    Map<Urn, Set<String>> missingAspectData =
        mclItems.stream()
            .flatMap(
                item ->
                    requiredAspectNames.stream()
                        .filter(
                            aspectName ->
                                !aspectData
                                    .getOrDefault(item.getUrn(), Map.of())
                                    .containsKey(aspectName))
                        .map(aspectName -> Pair.of(item.getUrn(), aspectName)))
            .collect(
                Collectors.groupingBy(
                    Pair::getKey, Collectors.mapping(Pair::getValue, Collectors.toSet())));

    // Fetch missing
    missingAspectData.forEach(
        (urn, aspectNames) -> {
          Map<String, Aspect> fetchedData =
              aspectRetriever
                  .getLatestAspectObjects(operationContext, Set.of(urn), aspectNames)
                  .get(urn);
          if (fetchedData != null) {
            fetchedData.forEach(
                (aspectName, aspectValue) ->
                    aspectData
                        .computeIfAbsent(urn, k -> new HashMap<>())
                        .put(aspectName, aspectValue));
          }
        });

    return aspectData;
  }

  /**
   * We can reduce the number of MCPs sent via kafka by 1/2 to 1/3 because key aspects are
   * automatically created if they don't exist. The only case where there needs to be an explicit
   * key aspect is when there are no other aspects being generated.
   *
   * @param keyMCPs stream of MCPs which *may* contain key aspects
   * @param otherMCPs stream of MCPs which are not expected to contain key aspects
   * @return reduced stream of MCPs
   */
  private static <T extends MCPItem> Stream<T> optimizedKeyAspectMCPsConcat(
      Stream<T> keyMCPs, Stream<T> otherMCPs) {
    List<T> other = otherMCPs.collect(Collectors.toList());
    Set<Urn> otherUrns = other.stream().map(T::getUrn).collect(Collectors.toSet());
    return Stream.concat(
        keyMCPs.filter(
            item ->
                !item.getAspectName().equals(item.getEntitySpec().getKeyAspectName())
                    || !otherUrns.contains(item.getUrn())),
        other.stream());
  }

  private static boolean isSystemUpdate(@Nullable SystemMetadata systemMetadata) {
    return systemMetadata != null
        && systemMetadata.getProperties() != null
        && SYSTEM_UPDATE_SOURCE.equals(systemMetadata.getProperties().get(APP_SOURCE));
  }
}
