package com.linkedin.datahub.upgrade.system.retired;

import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * A table that holds a retired entity type's rows by urn, read and deleted by the urn prefix {@code
 * urn:li:<entityType>:} without the entity registry. {@link DeleteRetiredRowsHandler} deletes from
 * it in batches.
 */
public interface RetiredUrnRows {

  /**
   * The store's name in the tombstone's record: {@code count.<store>.<outcome>} and {@code
   * <store>.<detail>}. A fixed name, never a catalog or tenant: it becomes a metric tag.
   */
  @Nonnull
  String store();

  /**
   * Why the store holds nothing to delete in the operation's catalog, such as a table that doesn't
   * exist; empty when it may hold rows.
   */
  @Nonnull
  Optional<String> missingReason(@Nonnull OperationContext opContext);

  /**
   * The type's rows, before anything is deleted; empty when counting would read the whole table.
   */
  @Nonnull
  OptionalLong count(@Nonnull OperationContext opContext, @Nonnull String entityType);

  /**
   * Up to {@code limit} of the type's urns after {@code afterUrn} ({@code null} for the first
   * page). An empty page means none is left.
   */
  @Nonnull
  List<String> listUrns(
      @Nonnull OperationContext opContext,
      @Nonnull String entityType,
      @Nullable String afterUrn,
      int limit);

  /** Deletes every row of {@code urns}, returning how many. */
  int delete(@Nonnull OperationContext opContext, @Nonnull List<String> urns);
}
