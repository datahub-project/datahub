package com.linkedin.metadata.entity;

import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SCHEMA_METADATA_ASPECT_NAME;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotWriters;
import com.linkedin.metadata.utils.SchemaFieldUtils;
import com.linkedin.mxe.SystemMetadata;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.Set;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * The schemaField entities of a dataset, and their removal with it. They are separate entities, so
 * a hard delete of the dataset's own rows leaves them behind. The schemaField side effect cannot be
 * relied on to remove them: it is off by default and ignores a hard delete of the whole dataset.
 */
@Slf4j
public final class DatasetColumns {

  private DatasetColumns() {}

  /**
   * The schemaField entities the dataset's stored schemaMetadata names, soft-deleted ones included.
   *
   * @param entityService reads the dataset and its columns
   * @param opContext the caller's context
   * @param datasetUrn a dataset, or one of its version snapshots
   * @return the columns that have an entity; empty for any other entity type
   */
  @Nonnull
  public static Set<Urn> existing(
      @Nonnull final EntityService<?> entityService,
      @Nonnull OperationContext opContext,
      @Nonnull final Urn datasetUrn) {
    if (!DATASET_ENTITY_NAME.equals(datasetUrn.getEntityType())) {
      return Set.of();
    }
    final OperationContext primary = opContext.withReadPreference(ReadPreference.PRIMARY);
    final RecordTemplate schemaMetadata =
        entityService
            .getLatestAspectsForUrn(primary, datasetUrn, Set.of(SCHEMA_METADATA_ASPECT_NAME), false)
            .get(SCHEMA_METADATA_ASPECT_NAME);
    if (schemaMetadata == null) {
      return Set.of();
    }
    final Set<Urn> named = SchemaFieldUtils.namedSchemaFieldUrns(datasetUrn, schemaMetadata.data());
    return named.isEmpty() ? Set.of() : entityService.exists(primary, named, true);
  }

  /**
   * {@link #existing} for a dataset about to be hard-deleted: a failed read is logged and leaves
   * the columns in place, so it never fails a delete that would otherwise work.
   */
  @Nonnull
  static Set<Urn> existingBeforeDelete(
      @Nonnull final EntityService<?> entityService,
      @Nonnull OperationContext opContext,
      @Nonnull final Urn datasetUrn) {
    try {
      return existing(entityService, opContext, datasetUrn);
    } catch (RuntimeException e) {
      log.warn(
          "Could not read the columns of {} before its hard delete; its schemaField entities are"
              + " left in place",
          datasetUrn,
          e);
      return Set.of();
    }
  }

  /**
   * Hard-deletes the columns of a dataset whose own delete has committed. A failure is logged and
   * does not undo that delete.
   *
   * @param entityService deletes the columns
   * @param opContext the context of the dataset's delete
   * @param datasetUrn the deleted dataset
   * @param datasetKeyMetadata system metadata of its deleted key row, which tells a snapshot
   * @param columns what {@link #existingBeforeDelete} found
   */
  static void deleteWithDataset(
      @Nonnull final EntityService<?> entityService,
      @Nonnull OperationContext opContext,
      @Nonnull final Urn datasetUrn,
      @Nullable final SystemMetadata datasetKeyMetadata,
      @Nonnull final Set<Urn> columns) {
    if (columns.isEmpty()) {
      return;
    }
    // Column copies of a snapshot are as read-only as the snapshot itself.
    final boolean isSnapshot =
        VersionSnapshotMarker.isSnapshotWrite(datasetUrn, datasetKeyMetadata);
    final OperationContext deleteContext =
        isSnapshot
            ? VersionSnapshotWriters.markExempt(
                opContext, VersionSnapshotWriters.DELETE_SNAPSHOT_COLUMNS_WRITER)
            : opContext;
    for (Urn column : columns) {
      try {
        entityService.deleteUrn(deleteContext, column);
      } catch (RuntimeException e) {
        log.warn("Failed to delete column {} of hard-deleted dataset {}", column, datasetUrn, e);
      }
    }
  }
}
