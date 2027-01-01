package com.linkedin.datahub.upgrade.system.retired;

import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * A table that holds a retired entity type's rows by urn, read and deleted by the urn prefix {@code
 * urn:li:<entityType>:} without the entity registry; for an aspect tombstone, only that aspect's
 * rows, if the table keeps rows per aspect. {@link DeleteRetiredRowsHandler} deletes from it in
 * batches.
 */
public interface RetiredUrnRows {

  /**
   * The store's name in the tombstone's record: {@code count.<store>.<outcome>} and {@code
   * <store>.<detail>}. A fixed name, never a catalog or tenant: it becomes a metric tag.
   */
  @Nonnull
  String store();

  /**
   * Why the store leaves the tombstone alone, such as a table that doesn't exist in the operation's
   * catalog; empty when it may hold rows to delete. When there is a reason, nothing else is called.
   */
  @Nonnull
  Optional<String> skipReason(
      @Nonnull OperationContext opContext, @Nonnull RetiredTombstone tombstone);

  /**
   * The tombstone's rows, every version, before anything is deleted; empty when counting would read
   * the whole table.
   */
  @Nonnull
  OptionalLong count(@Nonnull OperationContext opContext, @Nonnull RetiredTombstone tombstone);

  /**
   * Up to {@code limit} urns with rows of the tombstone after {@code afterUrn} ({@code null} for
   * the first page). An empty page means none is left.
   */
  @Nonnull
  List<String> listUrns(
      @Nonnull OperationContext opContext,
      @Nonnull RetiredTombstone tombstone,
      @Nullable String afterUrn,
      int limit);

  /** Deletes the tombstone's rows of {@code urns}, every version, returning how many. */
  int delete(
      @Nonnull OperationContext opContext,
      @Nonnull RetiredTombstone tombstone,
      @Nonnull List<String> urns);
}
