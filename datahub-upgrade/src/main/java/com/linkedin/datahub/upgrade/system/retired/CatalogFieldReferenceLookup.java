package com.linkedin.datahub.upgrade.system.retired;

import com.datahub.util.RecordUtils;
import com.linkedin.data.DataMap;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.utils.retired.ReferenceCatalog;
import com.linkedin.metadata.utils.retired.ReferenceField;
import com.linkedin.metadata.utils.retired.ReferenceLookup;
import com.linkedin.metadata.utils.retired.ReferenceRule;
import com.linkedin.metadata.utils.retired.ReferenceValues;
import com.linkedin.metadata.utils.retired.RetiredReferenceValues;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * The Stop lookup for the catalog fields no other lookup reads whose rule is {@link
 * ReferenceRule#STOP}: the reference scopes or grants something, and an admin deletes the record in
 * the UI. Each reference found stops the tombstone; its sample names the field and the UI page
 * where the admin deletes the record. The catalog's other fields with a rule are {@link
 * CatalogFieldPlace}'s, which removes what it can and leaves the rest for support.
 *
 * <p>It leaves out {@link ReferenceLookup#EDGE} fields, which the graph edge lookups count, fields
 * another lookup reads, as its {@link RetiredReferenceLookup#coveredFields()} says, and fields that
 * can't hold the type (see {@link CatalogFields#toRead}). Of the rest it reads each stored row
 * whose JSON mentions the type, in any case, once per aspect and entity type, and checks each of
 * its fields with {@link RetiredReferenceValues}, as the write check does. A row that can't be
 * parsed fails the lookup, and the first {@value RetiredRecordKeys#MAX_SAMPLES} are named under
 * {@code catalogFields.unreadable.<i>} as {@code <urn> <aspect>}.
 */
@Slf4j
public class CatalogFieldReferenceLookup implements RetiredReferenceLookup {

  static final String ID = "catalogFields";
  static final String UNREADABLE = "unreadable";

  private final ReferenceCatalog catalog;
  private final AspectDao aspectDao;
  private final Supplier<List<RetiredReferenceLookup>> otherLookups;

  /**
   * @param otherLookups the other lookups the check runs, read on each run so this bean doesn't
   *     depend on them when it's built
   */
  public CatalogFieldReferenceLookup(
      @Nonnull final ReferenceCatalog catalog,
      @Nonnull final AspectDao aspectDao,
      @Nonnull final Supplier<List<RetiredReferenceLookup>> otherLookups) {
    this.catalog = Objects.requireNonNull(catalog, "catalog");
    this.aspectDao = Objects.requireNonNull(aspectDao, "aspectDao");
    this.otherLookups = Objects.requireNonNull(otherLookups, "otherLookups");
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Nonnull
  @Override
  public String place() {
    return "schema catalog fields with a Stop rule that no other lookup reads";
  }

  @Nonnull
  @Override
  public Level level() {
    return Level.STOP;
  }

  /** No: the fields hold urns and type names, not search field names. */
  @Override
  public boolean looksUpAspects() {
    return false;
  }

  /** None: it reads what the others leave. */
  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of();
  }

  /**
   * @throws RuntimeException if primary storage can't be read
   */
  @Nonnull
  @Override
  public RetiredReferenceFindings find(@Nonnull final RetiredTombstoneRun run) {
    final String entityType = run.getTombstone().entityType();
    final EntityRegistry registry = run.getOpContext().getEntityRegistry();
    final RetiredNames retiredType = CatalogFields.retiredType(entityType);
    final RetiredReferenceFindings.Collector found = RetiredReferenceFindings.collector();
    final List<String> unreadable = new ArrayList<>();
    for (Map.Entry<String, List<ReferenceField>> aspect :
        fieldsToRead(registry, entityType).entrySet()) {
      CatalogFields.forEachRowMentioningType(
          run,
          aspectDao,
          aspect.getKey(),
          row -> {
            final DataMap data;
            try {
              data = RecordUtils.toDataMap(row.getMetadata());
            } catch (RuntimeException e) {
              log.warn("Can't parse {} of {}", aspect.getKey(), row.getUrn(), e);
              found.failed();
              if (unreadable.size() < RetiredRecordKeys.MAX_SAMPLES) {
                unreadable.add(row.getUrn() + " " + aspect.getKey());
              }
              return;
            }
            for (ReferenceField field : aspect.getValue()) {
              for (ReferenceValues.Value value : ReferenceValues.read(data, field.path())) {
                if (RetiredReferenceValues.retiredReference(field, value, registry, retiredType)
                    != null) {
                  found.found(row.getUrn(), sampleField(field, value));
                }
              }
            }
          });
    }
    for (int i = 0; i < unreadable.size(); i++) {
      run.report(
          RetiredRecordKeys.detail(ID, UNREADABLE + "." + i),
          RetiredRecordKeys.cut(unreadable.get(i)));
    }
    return found.build();
  }

  /**
   * The {@link ReferenceRule#STOP} catalog fields this lookup reads for {@code entityType}, by
   * aspect, in aspect and path order.
   */
  @Nonnull
  Map<String, List<ReferenceField>> fieldsToRead(
      @Nonnull final EntityRegistry registry, @Nonnull final String entityType) {
    return CatalogFields.toRead(
        catalog,
        otherLookups.get().stream()
            .filter(lookup -> !(lookup instanceof CatalogFieldReferenceLookup))
            .toList(),
        registry,
        entityType,
        Set.of(ReferenceRule.STOP));
  }

  /**
   * {@code <aspect>.<path>}, then the UI page where an admin deletes the record, or the rule when
   * the catalog names no page.
   */
  @Nonnull
  private static String sampleField(
      @Nonnull final ReferenceField field, @Nonnull final ReferenceValues.Value value) {
    final String where = field.aspect() + "." + value.path().substring(1);
    return field.fix() == null
        ? where + " (rule " + field.rule() + ")"
        : where + " (delete in " + field.fix().page() + ")";
  }
}
