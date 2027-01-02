package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.metadata.entity.AspectDao;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/** A retired entity type's aspect rows in primary storage, every aspect and every version. */
public final class RetiredAspectRows implements RetiredUrnRows {

  public static final String STORE = "rows";

  private final AspectDao aspectDao;

  public RetiredAspectRows(@Nonnull final AspectDao aspectDao) {
    this.aspectDao = aspectDao;
  }

  @Nonnull
  @Override
  public String store() {
    return STORE;
  }

  @Nonnull
  @Override
  public Optional<String> missingReason(@Nonnull OperationContext opContext) {
    return Optional.empty();
  }

  @Nonnull
  @Override
  public OptionalLong count(@Nonnull OperationContext opContext, @Nonnull final String entityType) {
    return aspectDao.countStoredRows(opContext, entityType, null);
  }

  @Nonnull
  @Override
  public List<String> listUrns(
      @Nonnull OperationContext opContext,
      @Nonnull final String entityType,
      @Nullable final String afterUrn,
      final int limit) {
    return aspectDao.listStoredUrns(opContext, entityType, null, afterUrn, limit);
  }

  @Override
  public int delete(@Nonnull OperationContext opContext, @Nonnull final List<String> urns) {
    return aspectDao.deleteStoredRows(opContext, urns, null);
  }
}
