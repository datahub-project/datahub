package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.common.urn.Urn;
import io.datahubproject.metadata.context.OperationContext;
import javax.annotation.Nonnull;

/**
 * Hard deletes one record of a kind: the way the product's API does, so its delete hooks run, or by
 * its urn from each store when the entity service refuses its urn ({@link
 * RetiredRecordStoreDeleter}).
 */
@FunctionalInterface
public interface RetiredRecordDeleter {

  /**
   * @throws Exception if the delete fails; {@link DeleteRetiredRecordsHandler} and {@link
   *     RemoveRetiredReferencesHandler} count it and carry on
   */
  void delete(@Nonnull OperationContext opContext, @Nonnull Urn record) throws Exception;
}
