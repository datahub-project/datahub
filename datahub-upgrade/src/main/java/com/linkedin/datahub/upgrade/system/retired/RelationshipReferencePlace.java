package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.upgrade.system.retired.IncomingEdgeIndex.IncomingEdge;
import com.linkedin.datahub.upgrade.system.retired.RelationshipFields.Field;
import com.linkedin.datahub.upgrade.system.retired.RelationshipFields.Shape;
import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.utils.EntityKeyUtils;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Removes the urns of a retired entity type from other entities' {@code @Relationship} fields, the
 * way a normal hard delete removes a reference to the entity it deletes. {@link
 * RelationshipReferenceLookup}, with the same id, counts them.
 *
 * <p>It pages through every graph edge into the type of a relationship the cleanup removes (see
 * {@link RelationshipFields}), in order of source urn, and passes each source's aspects that have a
 * field for those relationships as candidates. For each candidate it reads the stored aspect, as
 * stored, or for the key aspect the key the urn spells, and looks at every {@code @Relationship}
 * field of the aspect for urns of the type:
 *
 * <ul>
 *   <li>none: nothing to remove;
 *   <li>one in a field the cleanup may not change, such as a field where empty means "all": {@link
 *       Removal#LEAVE}, with the reason. The edge was classified when the lookups check ran, so
 *       this happens only when the aspect changed since, or the graph lacked the edge;
 *   <li>one in the key aspect: {@link Removal#DELETE_ENTITY}, as the tombstone sets {@code
 *       cascade};
 *   <li>one in a required single field: {@link Removal#DELETE_ASPECT}, likewise, with the version
 *       of the row it read;
 *   <li>otherwise {@link Removal#EDIT}, with the paths that hold them, and {@link #edit} removes
 *       them with {@link RetiredUrnStrip}.
 * </ul>
 *
 * <p>It reads the candidates with {@link StoredCandidates}: an aspect it can't read is left, with
 * the reason, rather than fail the whole place.
 */
@Slf4j
public class RelationshipReferencePlace implements RetiredReferencePlace {

  private final IncomingEdgeIndex index;
  private final RelationshipFields fields;
  private final AspectDao aspectDao;

  /**
   * @param index the graph edges into the type; when the graph isn't stored in the search index,
   *     the place finds nothing, and the lookup has already skipped the tombstone
   */
  public RelationshipReferencePlace(
      @Nonnull final IncomingEdgeIndex index,
      @Nonnull final RelationshipFields fields,
      @Nonnull final AspectDao aspectDao) {
    this.index = Objects.requireNonNull(index, "index");
    this.fields = Objects.requireNonNull(fields, "fields");
    this.aspectDao = Objects.requireNonNull(aspectDao, "aspectDao");
  }

  @Nonnull
  @Override
  public String id() {
    return RelationshipReferenceLookup.ID;
  }

  @Override
  public void forEachCandidatePage(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Consumer<List<AspectRef>> consumer) {
    if (!index.canRead()) {
      return;
    }
    final Map<String, Set<String>> removed =
        fields.warnPairs(index.count(run).byPair(), run.getTombstone().cascade());
    run.renewLock();
    // A source's edges can run over two pages, so its candidates wait until the next source.
    final Map<String, Source> open = new LinkedHashMap<>();
    index.forEachPage(
        run,
        removed,
        RetiredPaging.PAGE_SIZE,
        page -> {
          if (page.isEmpty()) {
            return;
          }
          for (IncomingEdge edge : page) {
            open.computeIfAbsent(
                    edge.sourceUrn(), urn -> new Source(edge.sourceType(), new TreeSet<>()))
                .relationships()
                .add(edge.relationshipType());
          }
          final String last = page.get(page.size() - 1).sourceUrn();
          final List<AspectRef> candidates = new ArrayList<>();
          final Iterator<Map.Entry<String, Source>> sources = open.entrySet().iterator();
          while (sources.hasNext()) {
            final Map.Entry<String, Source> source = sources.next();
            if (!source.getKey().equals(last)) {
              candidates.addAll(candidates(source.getKey(), source.getValue()));
              sources.remove();
            }
          }
          consumer.accept(candidates);
        });
    final List<AspectRef> rest = new ArrayList<>();
    open.forEach((urn, source) -> rest.addAll(candidates(urn, source)));
    if (!rest.isEmpty()) {
      consumer.accept(rest);
    }
  }

  @Nonnull
  @Override
  public List<Referrer> resolve(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final List<AspectRef> candidates) {
    return StoredCandidates.resolve(
        run,
        aspectDao,
        candidates,
        this::isKey,
        Set.of(),
        (candidate, spec, row, others) -> resolve(run, candidate, spec, row));
  }

  @Nonnull
  @Override
  public RetiredReferenceRemover.Edit edit(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Referrer referrer) {
    return RetiredUrnStrip.edit(run.getTombstone().entityType(), referrer.paths());
  }

  /**
   * What to do with {@code candidate}, given its {@code fields} and its value as {@code stored}, or
   * null when it holds no urn of {@code entityType}.
   *
   * @param version the stored row's version; null for a key aspect, which is read from the urn
   */
  @Nullable
  static Referrer decide(
      @Nonnull final AspectRef candidate,
      @Nonnull final RecordTemplate stored,
      @Nullable final Long version,
      @Nonnull final List<Field> fields,
      @Nonnull final String entityType,
      final boolean cascade) {
    final List<Field> holding =
        fields.stream()
            .filter(
                field ->
                    !RetiredUrnStrip.urnsOfType(
                            stored, RetiredUrnStrip.components(field.path()), entityType)
                        .isEmpty())
            .toList();
    if (holding.isEmpty()) {
      return null;
    }
    final List<String> names = holding.stream().map(Field::name).distinct().toList();
    final List<String> paths = holding.stream().map(Field::path).distinct().toList();
    for (Field field : holding) {
      final String reason = field.stopReason(cascade);
      if (reason != null) {
        return new Referrer(candidate, names, paths, Removal.LEAVE, reason, version);
      }
    }
    final Removal removal;
    if (holding.stream().anyMatch(field -> field.shape() == Shape.KEY)) {
      removal = Removal.DELETE_ENTITY;
    } else if (holding.stream().anyMatch(field -> field.shape() == Shape.REQUIRED)) {
      removal = Removal.DELETE_ASPECT;
    } else {
      removal = Removal.EDIT;
    }
    return new Referrer(candidate, names, paths, removal, null, version);
  }

  /**
   * @param row the stored row; null for a key aspect, which is read from the urn
   * @throws RuntimeException if the aspect can't be read
   */
  @Nullable
  private Referrer resolve(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final AspectRef candidate,
      @Nonnull final AspectSpec spec,
      @Nullable final EntityAspect row) {
    final Urn urn = candidate.urn();
    final RecordTemplate stored;
    final Long version;
    if (row == null) {
      stored = EntityKeyUtils.convertUrnToEntityKey(urn, spec);
      version = null;
    } else {
      // Read as the entity service reads a row, so the version is the one a delete bounded by it
      // compares with.
      final EntityAspect.EntitySystemAspect read =
          EntityAspect.EntitySystemAspect.builder()
              .forUpdate(
                  // Found with the aspect spec.
                  run.getOpContext()
                      .getEntityRegistry()
                      .findEntitySpec(urn.getEntityType())
                      .orElseThrow(),
                  spec,
                  row);
      stored = read.getRecordTemplate();
      version = ConditionalWriteValidator.resolveAspectVersion(read);
    }
    return decide(
        candidate,
        stored,
        version,
        fields.fieldsOfAspect(urn.getEntityType(), candidate.aspectName()),
        run.getTombstone().entityType(),
        run.getTombstone().cascade());
  }

  @Nonnull
  private List<AspectRef> candidates(
      @Nonnull final String sourceUrn, @Nonnull final Source source) {
    final Urn urn;
    try {
      urn = Urn.createFromString(sourceUrn);
    } catch (URISyntaxException e) {
      log.warn("Skipping graph edge from {}, which isn't a urn", sourceUrn);
      return List.of();
    }
    return fields.aspects(source.type(), source.relationships()).stream()
        .map(aspect -> new AspectRef(urn, aspect))
        .toList();
  }

  private boolean isKey(@Nonnull final AspectRef candidate) {
    return fields.fieldsOfAspect(candidate.urn().getEntityType(), candidate.aspectName()).stream()
        .anyMatch(field -> field.shape() == Shape.KEY);
  }

  /** One source entity of edges into the type, and the relationships of its edges. */
  private record Source(@Nonnull String type, @Nonnull Set<String> relationships) {}

  /** Graph edge fields, which the catalog lookup leaves to the graph edge lookups. */
  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of();
  }
}
