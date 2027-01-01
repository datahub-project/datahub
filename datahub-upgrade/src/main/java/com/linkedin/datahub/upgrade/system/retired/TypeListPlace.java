package com.linkedin.datahub.upgrade.system.retired;

import com.datahub.util.RecordUtils;
import com.google.common.collect.Lists;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * A Warn place for the entity-type lists of one kind of definition, such as the types a structured
 * property applies to or a lifecycle stage covers. {@link TypeListReferenceLookup}, with the same
 * id, counts them.
 *
 * <p>A value in a list names the type when it is the type's name, compared as search compares
 * names, or a urn of the type, such as {@code urn:li:entityType:datahub.<type>} (see {@link
 * StoredFilterMatching}). The place removes such values from their list and leaves the list, even
 * empty: each subclass lists only the lists where an empty list narrows the definition. A list
 * where the cleanup may not remove the value, such as one where an empty list means every type, is
 * {@link Removal#LEAVE}, with the reason, and the whole definition is left: an admin changes it,
 * and the next run carries on.
 *
 * <p>It reads every definition of the kind from primary storage, soft-deleted ones included, as
 * stored: a normal read removes urns of entity types the registry doesn't know, a retired one
 * included. {@link #resolve} reads each candidate again with {@link StoredCandidates}. The scan
 * collects the definitions that name the type and closes the stream before handing them out a page
 * at a time, so no stream stays open while the handler writes. These record sets are small.
 *
 * @param <T> the aspect that holds the lists
 */
@Slf4j
public abstract class TypeListPlace<T extends RecordTemplate> implements RetiredReferencePlace {

  /**
   * One list in a stored aspect that names the type.
   *
   * @param field where it sits, as {@code <aspect>.<field>}
   * @param path where it sits, as a {@link com.linkedin.data.schema.PathSpec} string
   * @param list the list itself, in the stored data, from which the edit removes the values that
   *     name the type; null only when the list is left
   * @param leaveReason why the cleanup may not remove the value here, or null when it may
   */
  protected record Hit(
      @Nonnull String field,
      @Nonnull String path,
      @Nullable DataList list,
      @Nullable String leaveReason) {
    public Hit {
      Objects.requireNonNull(field, "field");
      Objects.requireNonNull(path, "path");
      if (list == null && leaveReason == null) {
        throw new IllegalArgumentException("A list the cleanup edits must be given: " + field);
      }
    }
  }

  /** The definitions of a scan that name the type, and how many rows couldn't be read. */
  record Scan(@Nonnull List<AspectRef> naming, long unreadable) {}

  private final String id;
  private final String description;
  private final AspectDao aspectDao;
  private final String entityName;
  private final String aspectName;
  private final Class<T> aspectClass;
  private final Set<String> alsoRead;

  /**
   * @param id the place's id and store; one lowerCamel word
   * @param alsoRead other aspects of the same entity that {@link #leaveReason} needs, read with the
   *     definition
   */
  protected TypeListPlace(
      @Nonnull final String id,
      @Nonnull final String description,
      @Nonnull final AspectDao aspectDao,
      @Nonnull final String entityName,
      @Nonnull final String aspectName,
      @Nonnull final Class<T> aspectClass,
      @Nonnull final Set<String> alsoRead) {
    this.id = Objects.requireNonNull(id, "id");
    this.description = Objects.requireNonNull(description, "description");
    this.aspectDao = Objects.requireNonNull(aspectDao, "aspectDao");
    this.entityName = Objects.requireNonNull(entityName, "entityName");
    this.aspectName = Objects.requireNonNull(aspectName, "aspectName");
    this.aspectClass = Objects.requireNonNull(aspectClass, "aspectClass");
    this.alsoRead = Set.copyOf(alsoRead);
  }

  @Nonnull
  @Override
  public String id() {
    return id;
  }

  /** Where the references sit, for people: logs and the admin report. */
  @Nonnull
  public String description() {
    return description;
  }

  /** Each list of {@code data}, the aspect as stored, that names {@code entityType}. */
  @Nonnull
  protected abstract List<Hit> hits(@Nonnull DataMap data, @Nonnull String entityType);

  /**
   * Why the whole definition is left, judging by its other aspects, or null when nothing there
   * stops the edit. The base class reads none.
   *
   * @param others the stored rows of the {@code alsoRead} aspects of the definition, by aspect
   *     name; empty during the scan, which only decides whether the definition names the type
   */
  @Nullable
  protected String leaveReason(@Nonnull final Map<String, EntityAspect> others) {
    return null;
  }

  @Override
  public void forEachCandidatePage(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Consumer<List<AspectRef>> consumer) {
    forEachPage(run, scan(run), consumer);
  }

  /** Passes the definitions of {@code scan} to {@code consumer} a page at a time. */
  static void forEachPage(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final Scan scan,
      @Nonnull final Consumer<List<AspectRef>> consumer) {
    for (List<AspectRef> page : Lists.partition(scan.naming(), RetiredPaging.PAGE_SIZE)) {
      run.renewLock();
      consumer.accept(page);
    }
  }

  @Nonnull
  @Override
  public List<Referrer> resolve(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final List<AspectRef> candidates) {
    final String entityType = run.getTombstone().entityType();
    return StoredCandidates.resolve(
        run,
        aspectDao,
        candidates.stream().filter(candidate -> candidate.aspectName().equals(aspectName)).toList(),
        candidate -> false,
        alsoRead,
        (candidate, spec, row, others) ->
            decide(candidate, Objects.requireNonNull(row).getMetadata(), others, entityType));
  }

  /**
   * Removes the values that name the type from each list of the referrer, as the aspect is when
   * written. Throws, and changes nothing, when one of those lists is now one the cleanup may not
   * change, such as one whose only value is the type. It looks at the aspect's lists only: what
   * {@link #leaveReason} read in the other aspects, such as whether the definition is soft-deleted,
   * isn't read again.
   */
  @Nonnull
  @Override
  public RetiredReferenceRemover.Edit edit(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Referrer referrer) {
    final String entityType = run.getTombstone().entityType();
    return stored -> {
      final List<Hit> hits = hits(stored.data(), entityType);
      final List<String> reasons =
          hits.stream().map(Hit::leaveReason).filter(Objects::nonNull).distinct().toList();
      if (!reasons.isEmpty()) {
        throw new IllegalStateException(
            "Not removing " + entityType + " from " + referrer.aspect() + ": " + reasons);
      }
      boolean changed = false;
      for (Hit hit : hits) {
        changed |= removeNaming(Objects.requireNonNull(hit.list()), entityType);
      }
      return changed;
    };
  }

  /**
   * Reads every stored definition and keeps the ones that name the type. Renews the lock every
   * {@value StoredFilterReferenceLookup#RENEW_LOCK_EVERY} rows.
   */
  @Nonnull
  Scan scan(@Nonnull final RetiredTombstoneRun run) {
    final String entityType = run.getTombstone().entityType();
    final List<AspectRef> naming = new ArrayList<>();
    final long[] unreadable = {0};
    StoredAspectScan.forEachRow(
        run,
        aspectDao,
        entityName,
        aspectName,
        row -> {
          try {
            final Urn urn = UrnUtils.getUrn(row.getUrn());
            if (!hits(parse(row.getMetadata()).data(), entityType).isEmpty()) {
              naming.add(new AspectRef(urn, aspectName));
            }
          } catch (RuntimeException e) {
            log.warn(
                "Couldn't read {} {} while looking for entity type {}",
                aspectName,
                row.getUrn(),
                entityType,
                e);
            unreadable[0]++;
          }
        });
    return new Scan(naming, unreadable[0]);
  }

  /**
   * What to do with {@code candidate}, given its aspect as stored and its other aspects, or null
   * when no list names the type.
   */
  @Nullable
  Referrer decide(
      @Nonnull final AspectRef candidate,
      @Nonnull final String metadata,
      @Nonnull final Map<String, EntityAspect> others,
      @Nonnull final String entityType) {
    final List<Hit> hits;
    try {
      hits = hits(parse(metadata).data(), entityType);
    } catch (RuntimeException e) {
      return Referrer.unreadable(candidate, "the aspect", e);
    }
    if (hits.isEmpty()) {
      return null;
    }
    final List<String> fields = hits.stream().map(Hit::field).distinct().toList();
    final List<String> paths = hits.stream().map(Hit::path).distinct().toList();
    final List<String> reasons = new ArrayList<>();
    hits.stream().map(Hit::leaveReason).filter(Objects::nonNull).distinct().forEach(reasons::add);
    final String other = leaveReason(others);
    if (other != null) {
      reasons.add(other);
    }
    return reasons.isEmpty()
        ? new Referrer(candidate, fields, paths, Removal.EDIT, null, null)
        : new Referrer(candidate, fields, paths, Removal.LEAVE, String.join("; ", reasons), null);
  }

  /**
   * Whether {@code value} names {@code entityType}: its name, as search compares names, or a urn of
   * it, such as {@code urn:li:entityType:datahub.<type>}.
   */
  static boolean namesType(@Nullable final Object value, @Nonnull final String entityType) {
    return value instanceof String string
        && (StoredFilterMatching.isTypeName(string, entityType)
            || StoredFilterMatching.isUrnOf(string, entityType));
  }

  /** Whether any value of {@code list} names {@code entityType}. */
  static boolean anyNaming(@Nullable final DataList list, @Nonnull final String entityType) {
    return list != null && list.stream().anyMatch(value -> namesType(value, entityType));
  }

  /** Whether every value of {@code list} names {@code entityType}, so removing them empties it. */
  static boolean onlyNaming(@Nonnull final DataList list, @Nonnull final String entityType) {
    return list.stream().allMatch(value -> namesType(value, entityType));
  }

  /** The list under {@code key}, or null when {@code map} holds none. */
  @Nullable
  static DataList list(@Nullable final DataMap map, @Nonnull final String key) {
    return map != null && map.get(key) instanceof DataList list ? list : null;
  }

  /** The record under {@code key}, or null when {@code map} holds none. */
  @Nullable
  static DataMap map(@Nullable final DataMap map, @Nonnull final String key) {
    return map != null && map.get(key) instanceof DataMap child ? child : null;
  }

  /** The records of the list under {@code key}; empty when {@code map} holds none. */
  @Nonnull
  static List<DataMap> records(@Nullable final DataMap map, @Nonnull final String key) {
    final DataList list = list(map, key);
    if (list == null) {
      return List.of();
    }
    return list.stream().filter(DataMap.class::isInstance).map(DataMap.class::cast).toList();
  }

  /** Removes the values of {@code list} that name {@code entityType}, leaving the list. */
  private static boolean removeNaming(
      @Nonnull final DataList list, @Nonnull final String entityType) {
    return list.removeIf(value -> namesType(value, entityType));
  }

  @Nonnull
  private T parse(@Nonnull final String metadata) {
    return RecordUtils.toRecordTemplate(aspectClass, metadata);
  }
}
