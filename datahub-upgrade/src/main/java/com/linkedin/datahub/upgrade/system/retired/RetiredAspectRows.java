package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.models.EntitySpec;
import io.datahubproject.metadata.context.OperationContext;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * A retired entity type's aspect rows in primary storage, every aspect and every version; for an
 * aspect tombstone, every version of that aspect's rows on urns of its entity type.
 */
public final class RetiredAspectRows implements RetiredUrnRows {

  public static final String STORE = "rows";

  static final String KEY_ASPECT_REASON =
      "the entity registry names this aspect as its entity type's key aspect, which is never"
          + " deleted on its own; nothing was looked up or deleted";
  static final String UNKNOWN_ENTITY_TYPE_REASON =
      "the entity registry doesn't have this entity type, so it can't tell whether this aspect is"
          + " the type's key aspect; nothing was looked up or deleted";

  private final AspectDao aspectDao;

  public RetiredAspectRows(@Nonnull final AspectDao aspectDao) {
    this.aspectDao = aspectDao;
  }

  @Nonnull
  @Override
  public String store() {
    return STORE;
  }

  /**
   * Leaves an aspect tombstone alone if it names its entity type's key aspect: without the key row,
   * the urn's other rows would no longer make an entity. The registry rejects such a tombstone;
   * this keeps the delete safe if one gets through. It compares names in any case, as the registry
   * matches retired aspect names, so a spelling in another case can't get by.
   */
  @Nonnull
  @Override
  public Optional<String> skipReason(
      @Nonnull OperationContext opContext, @Nonnull final RetiredTombstone tombstone) {
    if (!tombstone.isAspect()) {
      return Optional.empty();
    }
    final Optional<EntitySpec> entitySpec =
        opContext.getEntityRegistry().findEntitySpec(tombstone.entityType());
    if (entitySpec.isEmpty()) {
      // A whole retired type isn't in the registry; its own tombstone deletes all its rows.
      return Optional.of(UNKNOWN_ENTITY_TYPE_REASON);
    }
    if (entitySpec.get().getKeyAspectName().equalsIgnoreCase(tombstone.aspectName())) {
      return Optional.of(KEY_ASPECT_REASON);
    }
    return Optional.empty();
  }

  @Nonnull
  @Override
  public OptionalLong count(
      @Nonnull OperationContext opContext, @Nonnull final RetiredTombstone tombstone) {
    return aspectDao.countStoredRows(opContext, tombstone.entityType(), tombstone.aspectName());
  }

  @Nonnull
  @Override
  public List<String> listUrns(
      @Nonnull OperationContext opContext,
      @Nonnull final RetiredTombstone tombstone,
      @Nullable final String afterUrn,
      final int limit) {
    return aspectDao.listStoredUrns(
        opContext, tombstone.entityType(), tombstone.aspectName(), afterUrn, limit);
  }

  @Override
  public int delete(
      @Nonnull OperationContext opContext,
      @Nonnull final RetiredTombstone tombstone,
      @Nonnull final List<String> urns) {
    return aspectDao.deleteStoredRows(opContext, urns, tombstone.aspectName());
  }
}
