package com.linkedin.datahub.upgrade.system.retired;

import com.datahub.util.RecordUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Finds the stored records of one kind whose filter or entity-type list names a retired entity
 * type, such as policies, saved views or form assignments. Each is a Stop place: removing a value
 * can widen what a filter matches, and an empty type list there means every type. So the cleanup
 * never edits the record; an admin changes or deletes it, and the next run carries on.
 *
 * <p>Where the record holds a search filter, it also finds, for an aspect tombstone, the filters
 * that name a search field of the retired aspect, as {@link StoredFilterMatching} decides. These
 * are Stop places too: the cleanup clears the field, and the filter would quietly match nothing
 * there. A subclass says whether its place holds one with {@link #looksUpAspects()}.
 *
 * <p>It reads every record of the kind from primary storage, soft-deleted ones included, since a
 * record can be restored later. The rows are read as stored: a normal read removes urns of entity
 * types the registry doesn't know, a retired one included, so it would hide the references this
 * looks for. Search isn't used either: it can lag behind a recent edit. These record sets are
 * small.
 *
 * <p>Each place in a record that names the type is one reference, sampled as the record's urn and
 * the place, such as {@code dataHubViewInfo.definition.filter.or[0].and[1]: _entityType NOT EQUAL
 * oldThing}. A record that can't be read counts as failed.
 *
 * @param <T> the aspect that holds the filter or type list
 */
@Slf4j
public abstract class StoredFilterReferenceLookup<T extends RecordTemplate>
    implements RetiredReferenceLookup {

  /** Renews the cleanup lock after this many records. */
  static final int RENEW_LOCK_EVERY = 500;

  protected final AspectDao aspectDao;
  private final String entityName;
  private final String aspectName;
  private final Class<T> aspectClass;

  protected StoredFilterReferenceLookup(
      @Nonnull final AspectDao aspectDao,
      @Nonnull final String entityName,
      @Nonnull final String aspectName,
      @Nonnull final Class<T> aspectClass) {
    this.aspectDao = Objects.requireNonNull(aspectDao, "aspectDao");
    this.entityName = Objects.requireNonNull(entityName, "entityName");
    this.aspectName = Objects.requireNonNull(aspectName, "aspectName");
    this.aspectClass = Objects.requireNonNull(aspectClass, "aspectClass");
  }

  /**
   * {@link Level#STOP}: an admin deletes the record in the UI. A place whose records the UI can't
   * delete overrides this with {@link Level#SUPPORT}.
   */
  @Nonnull
  @Override
  public Level level() {
    return Level.STOP;
  }

  @Nonnull
  @Override
  public RetiredReferenceFindings find(@Nonnull final RetiredTombstoneRun run) {
    final RetiredTombstone tombstone = run.getTombstone();
    final StoredFilterMatching.Target target =
        StoredFilterMatching.Target.of(tombstone, run.getOpContext().getEntityRegistry());
    final RetiredReferenceFindings.Collector collector = RetiredReferenceFindings.collector();
    long read = 0;
    try (Stream<EntityAspect> rows = aspectDao.streamAspects(entityName, aspectName)) {
      final Iterator<EntityAspect> iterator = rows.iterator();
      while (iterator.hasNext()) {
        final EntityAspect row = iterator.next();
        if (++read % RENEW_LOCK_EVERY == 0) {
          run.renewLock();
        }
        final List<String> places;
        try {
          places =
              placesNaming(RecordUtils.toRecordTemplate(aspectClass, row.getMetadata()), target);
        } catch (RuntimeException e) {
          log.warn(
              "Couldn't read {} {} while looking for references to {}",
              aspectName,
              row.getUrn(),
              tombstone.key(),
              e);
          collector.failed();
          continue;
        }
        for (String place : places) {
          collector.found(row.getUrn(), place);
        }
      }
    }
    return collector.build();
  }

  /**
   * Each place in {@code aspect} that names {@code target}, as {@code <aspect>.<field>: <what names
   * it>}. Throws if the aspect can't be read, which counts the record as failed.
   */
  @Nonnull
  abstract List<String> placesNaming(
      @Nonnull T aspect, @Nonnull StoredFilterMatching.Target target);
}
