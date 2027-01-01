package com.linkedin.datahub.upgrade.system.retired;

import com.google.common.collect.Lists;
import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.upgrade.system.retired.RetiredReferencePlace.AspectRef;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Finds, for a place no index can narrow, the stored aspects of one name that may hold a urn of a
 * retired type: reads every row of the aspect from primary storage, as stored, soft-deleted
 * entities included, and keeps each whose JSON holds {@code urn:li:<type>:}, ignoring case. The
 * place then reads each one again and decides.
 *
 * <p>It collects the matching aspects before passing any on, so no database cursor stays open while
 * the handler writes.
 */
@Slf4j
final class StoredAspectScan {

  private StoredAspectScan() {}

  /**
   * Passes the {@code aspectName} aspects of {@code entityName} that hold the run's type's urn
   * prefix to {@code consumer}, {@code pageSize} at a time. Renews the lock every {@value
   * StoredFilterReferenceLookup#RENEW_LOCK_EVERY} rows read and before each page.
   */
  static void forEachPage(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final AspectDao aspectDao,
      @Nonnull final String entityName,
      @Nonnull final String aspectName,
      final int pageSize,
      @Nonnull final Consumer<List<AspectRef>> consumer) {
    final Pattern prefix =
        Pattern.compile(
            Pattern.quote(RetiredRecordLookup.urnPrefix(run.getTombstone().entityType())),
            Pattern.CASE_INSENSITIVE);
    final List<AspectRef> found = new ArrayList<>();
    forEachRow(
        run,
        aspectDao,
        entityName,
        aspectName,
        row -> {
          if (row.getMetadata() == null || !prefix.matcher(row.getMetadata()).find()) {
            return;
          }
          try {
            found.add(new AspectRef(Urn.createFromString(row.getUrn()), aspectName));
          } catch (URISyntaxException e) {
            log.warn("Skipping {} row of {}, which isn't a urn", aspectName, row.getUrn());
          }
        });
    for (List<AspectRef> page : Lists.partition(found, pageSize)) {
      run.renewLock();
      consumer.accept(page);
    }
  }

  /**
   * Passes every stored {@code aspectName} row of {@code entityName} to {@code consumer}, as
   * stored, soft-deleted entities included, and closes the stream once read. Renews the lock every
   * {@value StoredFilterReferenceLookup#RENEW_LOCK_EVERY} rows read, before passing that row on.
   */
  static void forEachRow(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final AspectDao aspectDao,
      @Nonnull final String entityName,
      @Nonnull final String aspectName,
      @Nonnull final Consumer<EntityAspect> consumer) {
    long read = 0;
    try (Stream<EntityAspect> rows = aspectDao.streamAspects(entityName, aspectName)) {
      final Iterator<EntityAspect> iterator = rows.iterator();
      while (iterator.hasNext()) {
        final EntityAspect row = iterator.next();
        if (++read % StoredFilterReferenceLookup.RENEW_LOCK_EVERY == 0) {
          run.renewLock();
        }
        consumer.accept(row);
      }
    }
  }
}
