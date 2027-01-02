package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.metadata.entity.RetiredReferenceRemover;
import java.util.List;
import javax.annotation.Nonnull;

/**
 * Finds the references to a retired entity type in one place where a reference can sit, such as
 * graph edges into the type or the filters of saved views, and, where the place can hold one, the
 * references to a retired aspect's search fields. {@link RetiredReferenceLookupsCheck} runs the
 * lookups for each tombstone, before any handler writes, and records what each one found. The
 * cleanup deletes the records that exist only for entities of the type ({@link Level#DELETE}, see
 * {@link RetiredRecordLookup}), and removes the references of a {@link Level#WARN} lookup that a
 * {@link RetiredReferencePlace} with the same id removes, when a {@link RetiredReferenceRemover}
 * exists. A reference found at {@link Level#STOP} stops the tombstone, which then deletes nothing
 * and is looked up again on the next run. Any other reference the cleanup can't remove is left in
 * place and reported at {@link Level#SUPPORT}.
 *
 * <h2>Adding a lookup</h2>
 *
 * <ol>
 *   <li>Implement this interface. {@link #find} reads the place and returns what it found; it never
 *       writes to the place. Count every reference, and add each referrer with {@link
 *       RetiredReferenceFindings.Collector#found}, which keeps the first {@value
 *       RetiredRecordKeys#MAX_SAMPLES} as samples. Count each record it can't read with {@link
 *       RetiredReferenceFindings.Collector#failed}: the tombstone then fails rather than passes.
 *   <li>If the place can't be read on this deployment at all, such as a backend the lookup doesn't
 *       support, return {@link RetiredReferenceFindings#notLooked} with the reason rather than
 *       guess. The tombstone is skipped, because nothing shows it is unreferenced.
 *   <li>A lookup that reads in pages calls {@link RetiredTombstoneRun#renewLock()} between pages,
 *       or a run that goes longer than the lock TTL loses the lock.
 *   <li>Register it as a Spring bean of this type in {@code DeleteRetiredEntitiesConfig}. The
 *       lookups check picks up every such bean, in {@code @Order}.
 * </ol>
 *
 * <p>The check calls a lookup for an aspect tombstone only when {@link #looksUpAspects()} says so.
 *
 * <h2>The record</h2>
 *
 * <p>The check writes the findings into the tombstone's record under {@link #id()}, which names the
 * lookup's store. The keys follow {@link RetiredRecordKeys}, which every check, lookup and handler
 * of the cleanup shares:
 *
 * <ul>
 *   <li>{@code count.<id>.found}, {@code count.<id>.skipped} and {@code count.<id>.failed}: the
 *       counts, as non-negative decimal integers;
 *   <li>{@code <id>.level}: {@link Level#STOP}, {@link Level#SUPPORT}, {@link Level#DELETE} or
 *       {@link Level#WARN};
 *   <li>{@code <id>.sample.<i>}, {@code <i>} from 0 to {@value RetiredRecordKeys#MAX_SAMPLES} - 1:
 *       a referrer urn, and {@code <id>.sample.<i>.field}: {@code <aspect>.<field>} or the policy
 *       criterion, when known;
 *   <li>{@code <id>.skipReason} when the lookup didn't look, or the tombstone is an aspect and the
 *       lookup doesn't look up aspects;
 *   <li>{@code <id>.error} when the lookup threw.
 * </ul>
 *
 * <p>For a {@link Level#DELETE} lookup, {@code found} counts the records to delete, and the records
 * it keeps because they also name an entity of another type go under the store {@code <id>Kept},
 * with the same keys and level {@link Level#SUPPORT}. In a run that deletes, {@link
 * DeleteRetiredRecordsHandler} adds {@code count.<id>.deleted} and replaces {@code
 * count.<id>.failed} with the deletes that failed.
 *
 * <p>A lookup that reads the type's own data along the way, which isn't a reference, may report its
 * count itself with {@link RetiredTombstoneRun#report} under a store of its own, such as {@code
 * count.outgoingEdges.found}. Don't log a summary of the findings per tombstone: they go in the
 * record.
 */
public interface RetiredReferenceLookup {

  /** What the cleanup does with a reference in a place, per the design's references table. */
  enum Level {
    /**
     * The reference decides what a record grants, matches, scopes or triggers, or removing it would
     * leave a value that means "all", and an admin can delete the record in the UI. The cleanup
     * never edits the record; the admin deletes it.
     */
    STOP,
    /**
     * A reference the cleanup can't remove safely and no UI deletes. It's left in place and doesn't
     * stop the tombstone; the report lists it, with samples, so it can be tidied through the API.
     */
    SUPPORT,
    /** The record exists only for an entity of the type, and is deleted with the type's data. */
    DELETE,
    /** Removing the reference only narrows the record, so it can be removed without an admin. */
    WARN
  }

  /**
   * Names the lookup and its store in the record: one lowerCamel word without dots, fixed in code
   * and unique among lookups, checks and the data deletes' stores (see {@link
   * RetiredRecordKeys#DATA_STORES}). It becomes a metric tag.
   */
  @Nonnull
  String id();

  /** Where the references sit, for people, such as readers of the admin report. */
  @Nonnull
  String place();

  @Nonnull
  Level level();

  /**
   * Whether the place can reference an aspect tombstone: a stored search filter can name a search
   * field the retired aspect wrote, which the cleanup clears. When false, the check doesn't call
   * {@link #find} for an aspect tombstone and records why under {@code <id>.skipReason}; graph
   * edges, for one, point at entities, not at aspects.
   */
  boolean looksUpAspects();

  /**
   * The catalog fields whose references to a retired type this lookup decides, so {@link
   * CatalogFieldReferenceLookup} doesn't read them again. Empty when it reads none, or only graph
   * edge or timeseries fields, which that lookup leaves anyway.
   */
  @Nonnull
  List<CoveredField> coveredFields();

  /**
   * Finds the references to {@code run.getTombstone()}: to its entity type, or, for an aspect
   * tombstone, to the aspect's search fields. Only reads. Returns the same findings in report-only
   * mode.
   *
   * @throws RuntimeException if the place can't be read; the check records the error, runs the
   *     other lookups and fails the tombstone
   */
  @Nonnull
  RetiredReferenceFindings find(@Nonnull RetiredTombstoneRun run);
}
