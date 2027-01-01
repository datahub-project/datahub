package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.common.urn.Urn;
import com.linkedin.metadata.entity.EntityAspectIdentifier;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import java.net.URISyntaxException;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * One place where other entities hold references to a retired entity type at {@link
 * RetiredReferenceLookup.Level#WARN}: removing the reference only narrows the referring record, so
 * the cleanup removes it without an admin. {@link RemoveRetiredReferencesHandler} runs every place
 * after the records at Delete are deleted and before the type's own data.
 *
 * <p>Each place has a {@link RetiredReferenceLookup} with the same {@link #id()}, which counts the
 * references in the lookups check. The check lets those findings through, instead of stopping the
 * tombstone, only when a {@link RetiredReferenceRemover} bean exists and a place with that id is
 * registered.
 *
 * <p>A referrer the handler doesn't remove, because the removal failed or the place left it, is
 * kept in the tombstone's record as pending (see {@link RetiredRecordKeys#pending}), since it may
 * no longer be found once the type's data is deleted. The next run passes the pending referrers to
 * {@link #resolve} before the candidates, and the Warn lookup resolves them too (see {@link
 * PlaceReferrers}).
 *
 * <h2>Adding a place</h2>
 *
 * <ol>
 *   <li>Implement this interface, and a Warn lookup with the same id.
 *   <li>{@link #forEachCandidatePage} finds the referring aspects that may hold the type's urns,
 *       such as through graph edges or a search, a page at a time. It only reads, and renews the
 *       lock between pages.
 *   <li>{@link #resolve} reads each candidate's stored aspect, as stored, and returns the ones that
 *       still hold the type's urns, with where they sit and what the cleanup does with each.
 *   <li>{@link #edit} returns the edit that removes them.
 *   <li>Register it as a Spring bean of this type in {@code DeleteRetiredEntitiesConfig}.
 * </ol>
 */
public interface RetiredReferencePlace {

  /** What the cleanup does with one referring aspect. */
  enum Removal {
    /** Removes the references with the place's {@link #edit} through the writer. */
    EDIT,
    /**
     * Hard-deletes the referring aspect: the reference sits in a required single field and the
     * tombstone sets {@code cascade}. Only while the aspect is at the version the place read (see
     * {@link Referrer#version()}).
     */
    DELETE_ASPECT,
    /**
     * Hard-deletes the referring entity: the reference sits in its key aspect and the tombstone
     * sets {@code cascade}.
     */
    DELETE_ENTITY,
    /**
     * Leaves the reference and reports it: the cleanup may not remove it, for example because it
     * changed since the lookups check. The tombstone isn't done while it is left.
     */
    LEAVE
  }

  /** A stored aspect of another entity that may hold references to the type. */
  record AspectRef(@Nonnull Urn urn, @Nonnull String aspectName) {
    public AspectRef {
      Objects.requireNonNull(urn, "urn");
      Objects.requireNonNull(aspectName, "aspectName");
    }

    /** {@code <urn> <aspect>}, the form the record keeps it in. */
    @Nonnull
    @Override
    public String toString() {
      return urn + " " + aspectName;
    }

    /** The key of its latest stored row. */
    @Nonnull
    public EntityAspectIdentifier identifier() {
      return new EntityAspectIdentifier(urn.toString(), aspectName, 0);
    }

    /**
     * Reads back what {@link #toString()} wrote. Splits at the last space, since a urn may hold
     * spaces and an aspect name doesn't.
     *
     * @return null if {@code entry} isn't a urn, a space and an aspect name
     */
    @Nullable
    public static AspectRef parse(@Nonnull final String entry) {
      final int space = entry.lastIndexOf(' ');
      if (space <= 0 || space == entry.length() - 1) {
        return null;
      }
      try {
        return new AspectRef(
            Urn.createFromString(entry.substring(0, space)), entry.substring(space + 1));
      } catch (URISyntaxException e) {
        return null;
      }
    }
  }

  /**
   * A stored aspect that holds references to the type, and what to do with it.
   *
   * @param fields the fields of the aspect that hold the references, as {@code <aspect>.<field>}
   * @param paths where they sit in the aspect, as {@link com.linkedin.data.schema.PathSpec}
   *     strings, which {@link #edit} receives
   * @param reason for {@link Removal#LEAVE}, why the reference is left
   * @param version the version of the stored aspect the removal was decided on, as {@link
   *     com.linkedin.metadata.aspect.validation.ConditionalWriteValidator#resolveAspectVersion}
   *     reads it. Required for {@link Removal#DELETE_ASPECT}, which deletes the aspect only while
   *     it is still at this version; null when the removal doesn't need it.
   */
  record Referrer(
      @Nonnull AspectRef aspect,
      @Nonnull List<String> fields,
      @Nonnull List<String> paths,
      @Nonnull Removal removal,
      @Nullable String reason,
      @Nullable Long version) {
    public Referrer {
      Objects.requireNonNull(aspect, "aspect");
      Objects.requireNonNull(removal, "removal");
      if (removal == Removal.DELETE_ASPECT && version == null) {
        throw new IllegalArgumentException(
            "Deleting " + aspect + " needs the version it was decided on");
      }
      fields = List.copyOf(fields);
      paths = List.copyOf(paths);
    }

    /** {@code aspect}, left for {@code reason}, with no field or path. */
    @Nonnull
    public static Referrer leave(@Nonnull final AspectRef aspect, @Nonnull final String reason) {
      return new Referrer(aspect, List.of(), List.of(), Removal.LEAVE, reason, null);
    }

    /** {@code aspect}, left because {@code what} couldn't be read. */
    @Nonnull
    public static Referrer unreadable(
        @Nonnull final AspectRef aspect,
        @Nonnull final String what,
        @Nonnull final RuntimeException e) {
      return leave(aspect, "couldn't read " + what + ": " + DeleteRetiredEntitiesStep.describe(e));
    }

    /** {@code aspect}, left because this version's entity registry doesn't have its aspect. */
    @Nonnull
    public static Referrer notInRegistry(@Nonnull final AspectRef aspect) {
      return leave(
          aspect,
          aspect.urn().getEntityType()
              + "."
              + aspect.aspectName()
              + " isn't in this version's entity registry");
    }
  }

  /**
   * Names the place and its store in the record, as {@link RetiredReferenceLookup#id()} does. Its
   * Warn lookup has the same id.
   */
  @Nonnull
  String id();

  /**
   * Finds the stored aspects that may hold references to {@code run.getTombstone().entityType()}
   * and passes them to {@code consumer} a page at a time. Only reads; renews the lock between
   * pages. An aspect may be passed more than once.
   *
   * @throws RuntimeException if the place can't be read; the handler fails the tombstone
   */
  void forEachCandidatePage(
      @Nonnull RetiredTombstoneRun run, @Nonnull Consumer<List<AspectRef>> consumer);

  /**
   * Reads the stored aspect of each candidate, as stored, and returns one referrer for each that
   * still holds references to the type. Leaves out a candidate that holds none or isn't stored.
   *
   * @throws RuntimeException if the aspects can't be read; the handler fails the tombstone
   */
  @Nonnull
  List<Referrer> resolve(@Nonnull RetiredTombstoneRun run, @Nonnull List<AspectRef> candidates);

  /** The edit that removes the references of {@code referrer}, for {@link Removal#EDIT}. */
  @Nonnull
  RetiredReferenceRemover.Edit edit(@Nonnull RetiredTombstoneRun run, @Nonnull Referrer referrer);

  /**
   * The catalog fields whose references to a retired type this place decides, so {@link
   * CatalogFieldReferenceLookup} doesn't read them again. Empty when it reads none, or only graph
   * edge or timeseries fields, which that lookup leaves anyway.
   */
  @Nonnull
  List<CoveredField> coveredFields();
}
