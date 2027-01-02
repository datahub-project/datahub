package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.aspect.consistency.fix.DeleteIndexDocumentsFix;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.HardDeleteService;
import com.linkedin.metadata.entity.TransactionContext;
import com.linkedin.metadata.entity.TransactionResult;
import com.linkedin.metadata.models.EntitySpecUtils;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Objects;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Deletes a record by its urn from each store, without the entity service: its timeseries values,
 * its rows, then its search documents, graph node and system metadata (see {@link
 * DeleteIndexDocumentsFix#deleteFromEveryIndex}). Used for records whose urn holds a urn of the
 * retired type in its key, such as a schema field of an entity of the type. The entity service
 * checks every urn in a key against the entity registry, so it refuses to delete them once the
 * registry no longer has the type.
 *
 * <p>No change log is written, so none of the record's delete hooks run, and references other
 * records hold to it are left as they are.
 *
 * <p>Rows go before the indices, so a run that fails before them finds the record again. Deleting a
 * record whose rows are already gone deletes what is left of it in the indices. A failed delete in
 * any one index fails the record, so the tombstone stays pending and a later run scans again.
 */
@Slf4j
public class RetiredRecordStoreDeleter implements RetiredRecordDeleter {

  private final AspectDao aspectDao;
  private final TimeseriesAspectService timeseriesAspectService;
  private final DeleteIndexDocumentsFix indexDocuments;

  public RetiredRecordStoreDeleter(
      @Nonnull final AspectDao aspectDao,
      @Nonnull final TimeseriesAspectService timeseriesAspectService,
      @Nonnull final DeleteIndexDocumentsFix indexDocuments) {
    this.aspectDao = Objects.requireNonNull(aspectDao, "aspectDao");
    this.timeseriesAspectService =
        Objects.requireNonNull(timeseriesAspectService, "timeseriesAspectService");
    this.indexDocuments = Objects.requireNonNull(indexDocuments, "indexDocuments");
  }

  @Override
  public void delete(OperationContext opContext, @Nonnull final Urn record) {
    final String entityType = record.getEntityType();
    final Filter ofRecord = HardDeleteService.timeseriesFilter(record, null, null);
    for (final String aspectName :
        EntitySpecUtils.getEntityTimeseriesAspectNames(opContext.getEntityRegistry(), entityType)) {
      timeseriesAspectService.deleteAspectValues(opContext, entityType, aspectName, ofRecord);
    }
    final int rows =
        aspectDao
            .runInTransactionWithRetry(
                opContext,
                txContext ->
                    TransactionResult.commit(
                        aspectDao.deleteUrn(opContext, txContext, record.toString())),
                TransactionContext.DEFAULT_MAX_TRANSACTION_RETRY)
            .orElse(0);
    indexDocuments.deleteFromEveryIndex(opContext, record, entityType);
    log.info("Deleted {} from each store by its urn ({} rows)", record, rows);
  }
}
