package com.linkedin.metadata.entity;

import static com.linkedin.metadata.Constants.DATASET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.SCHEMA_METADATA_ASPECT_NAME;

import com.datahub.util.exception.ModelConversionException;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.utils.SchemaFieldUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.Set;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * The schemaField entities of a dataset. They are separate entities, so a hard delete of the
 * dataset's own rows leaves them behind: whoever hard-deletes a dataset deletes them first ({@link
 * HardDeleteService}, the version set delete), while the dataset still names them. The schemaField
 * side effect does not do it: it is off by default and ignores a hard delete of the whole dataset.
 */
@Slf4j
public final class DatasetColumns {

  private DatasetColumns() {}

  /**
   * The schemaField entities the dataset's stored schemaMetadata names, soft-deleted ones included.
   * A schema that can't be read as one names none, so it can't block the dataset's delete; a
   * storage failure is thrown.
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
    final Set<Urn> named = namedColumns(entityService, primary, datasetUrn);
    return named.isEmpty() ? Set.of() : entityService.exists(primary, named, true);
  }

  @Nonnull
  private static Set<Urn> namedColumns(
      @Nonnull final EntityService<?> entityService,
      @Nonnull OperationContext primary,
      @Nonnull final Urn datasetUrn) {
    final RecordTemplate schemaMetadata;
    try {
      schemaMetadata =
          entityService
              .getLatestAspectsForUrn(
                  primary, datasetUrn, Set.of(SCHEMA_METADATA_ASPECT_NAME), false)
              .get(SCHEMA_METADATA_ASPECT_NAME);
    } catch (ModelConversionException e) {
      return noColumns(datasetUrn, e);
    }
    if (schemaMetadata == null) {
      return Set.of();
    }
    try {
      // Works on data already read, so whatever fails here is the schema's fault.
      return SchemaFieldUtils.namedSchemaFieldUrns(datasetUrn, schemaMetadata.data());
    } catch (RuntimeException e) {
      return noColumns(datasetUrn, e);
    }
  }

  private static Set<Urn> noColumns(
      @Nonnull final Urn datasetUrn, @Nonnull final RuntimeException malformed) {
    log.warn(
        "The schemaMetadata of {} is malformed; its schemaField entities can't be found and stay",
        datasetUrn,
        malformed);
    return Set.of();
  }
}
