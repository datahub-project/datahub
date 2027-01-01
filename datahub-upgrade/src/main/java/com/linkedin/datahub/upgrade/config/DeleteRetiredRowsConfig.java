package com.linkedin.datahub.upgrade.config;

import static com.linkedin.datahub.upgrade.config.DeleteRetiredEntitiesConfig.SETTINGS;
import static com.linkedin.datahub.upgrade.config.DeleteRetiredEntitiesConfig.atLeast;

import com.linkedin.datahub.upgrade.conditions.PreUpgradeCleanupAnalysisCondition;
import com.linkedin.datahub.upgrade.system.retired.DeleteRetiredRowsHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredAspectRows;
import com.linkedin.datahub.upgrade.system.retired.RetiredTombstoneHandler;
import com.linkedin.datahub.upgrade.system.retired.RetiredUrnRows;
import com.linkedin.datahub.upgrade.system.retired.RolloutFinishedCheck;
import com.linkedin.metadata.entity.AspectDao;
import javax.annotation.Nonnull;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.annotation.Order;

/**
 * The retired-entity cleanup's handlers for primary storage, beans of type {@link
 * RetiredTombstoneHandler} that {@link DeleteRetiredEntitiesConfig} runs in {@code @Order}: a
 * retired type's aspect rows, every version, at 200.
 */
@Configuration
@Conditional(PreUpgradeCleanupAnalysisCondition.RetiredCleanupBeansCondition.class)
public class DeleteRetiredRowsConfig {

  static final String BATCH_SIZE_SETTING = "primaryStorageBatchSize";
  static final int DEFAULT_BATCH_SIZE = 500;

  /** Pause between two batches, so the deletes don't hold the database. */
  static final long BATCH_DELAY_MS = 100;

  static final String ROWS_HANDLER_ID = "deleteRows";

  @Bean
  @Order(200)
  public RetiredTombstoneHandler deleteRetiredAspectRows(
      final AspectDao aspectDao,
      final RolloutFinishedCheck rolloutFinishedCheck,
      @Value("${" + SETTINGS + BATCH_SIZE_SETTING + "}") final int batchSize) {
    return handler(
        ROWS_HANDLER_ID, new RetiredAspectRows(aspectDao), rolloutFinishedCheck, batchSize);
  }

  @Nonnull
  static DeleteRetiredRowsHandler handler(
      @Nonnull final String id,
      @Nonnull final RetiredUrnRows rows,
      @Nonnull final RolloutFinishedCheck rolloutFinishedCheck,
      final int batchSize) {
    // An out-of-range value only changes the pace. Correct it rather than fail the whole job for a
    // step that never fails it.
    final int size = (int) atLeast(BATCH_SIZE_SETTING, batchSize, 1, DEFAULT_BATCH_SIZE);
    return new DeleteRetiredRowsHandler(
        id, rows, rolloutFinishedCheck::requireStillFinished, size, BATCH_DELAY_MS, Thread::sleep);
  }
}
