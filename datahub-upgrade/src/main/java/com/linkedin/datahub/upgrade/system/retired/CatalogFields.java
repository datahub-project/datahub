package com.linkedin.datahub.upgrade.system.retired;

import com.linkedin.metadata.aspect.EntityAspect;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RegistryKnowledge;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.models.registry.TombstoneOrigin;
import com.linkedin.metadata.models.registry.config.Retired;
import com.linkedin.metadata.models.registry.config.RetiredEntity;
import com.linkedin.metadata.utils.RetiredReferences;
import com.linkedin.metadata.utils.retired.ReferenceCatalog;
import com.linkedin.metadata.utils.retired.ReferenceField;
import com.linkedin.metadata.utils.retired.ReferenceLookup;
import com.linkedin.metadata.utils.retired.ReferenceRule;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;

/**
 * The schema catalog fields that no dedicated lookup or place reads, which {@link
 * CatalogFieldReferenceLookup} and {@link CatalogFieldPlace} share by rule, and the stored rows
 * that may hold the retired type in them.
 */
final class CatalogFields {

  /** Rules whose fields neither reads: not references, or timeseries that expire. */
  static final Set<ReferenceRule> SKIPPED_RULES =
      Set.of(ReferenceRule.NOT_A_REFERENCE, ReferenceRule.EXPIRE);

  private CatalogFields() {}

  /**
   * The catalog fields with one of {@code rules} that can hold {@code entityType}, by aspect, in
   * aspect and path order. Leaves out {@link ReferenceLookup#EDGE} fields, which the graph edge
   * lookups count, and the fields {@code otherLookups} cover.
   */
  @Nonnull
  static Map<String, List<ReferenceField>> toRead(
      @Nonnull final ReferenceCatalog catalog,
      @Nonnull final List<RetiredReferenceLookup> otherLookups,
      @Nonnull final EntityRegistry registry,
      @Nonnull final String entityType,
      @Nonnull final Set<ReferenceRule> rules) {
    final List<CoveredField> covered =
        otherLookups.stream().flatMap(lookup -> lookup.coveredFields().stream()).toList();
    final String typeKey = RetiredNames.key(entityType);
    return catalog.fields().stream()
        .filter(field -> rules.contains(field.rule()))
        .filter(field -> field.lookup() != ReferenceLookup.EDGE)
        .filter(field -> canHold(field, typeKey, registry))
        .filter(field -> covered.stream().noneMatch(coverage -> coverage.covers(field)))
        .collect(Collectors.groupingBy(ReferenceField::aspect, TreeMap::new, Collectors.toList()));
  }

  /**
   * Passes each stored {@code aspectName} row whose JSON mentions the run's type, in any case, to
   * {@code consumer}. Leaves out the type's own rows, which are deleted with it, and the rows of
   * entities whose urn nests one of the type, such as its schema fields: they go with it, or can't
   * be resolved once it is gone.
   */
  static void forEachRowMentioningType(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final AspectDao aspectDao,
      @Nonnull final String aspectName,
      @Nonnull final Consumer<EntityAspect> consumer) {
    final String entityType = run.getTombstone().entityType();
    final EntityRegistry registry = run.getOpContext().getEntityRegistry();
    final RetiredNames retiredType = retiredType(entityType);
    final Pattern mentionsType =
        Pattern.compile(Pattern.quote(entityType), Pattern.CASE_INSENSITIVE);
    for (String entityName : StoredAspectPlace.entityNamesWith(run, aspectName)) {
      if (RetiredNames.key(entityName).equals(RetiredNames.key(entityType))) {
        continue;
      }
      StoredAspectScan.forEachRow(
          run,
          aspectDao,
          entityName,
          aspectName,
          row -> {
            if (row.getMetadata() != null
                && mentionsType.matcher(row.getMetadata()).find()
                && !RetiredReferences.isRetiredReference(registry, retiredType, row.getUrn())) {
              consumer.accept(row);
            }
          });
    }
  }

  /** The run's type as retired names, for {@link RetiredReferences} checks. */
  @Nonnull
  static RetiredNames retiredType(@Nonnull final String entityType) {
    return RetiredNames.of(
        new Retired(List.of(RetiredEntity.fromName(entityType)), List.of()), TombstoneOrigin.CORE);
  }

  /**
   * Like {@link ReferenceField#canHold}, without regard to case, as tombstones match, and true too
   * for a field typed to an entity type whose urns can nest another urn in their key.
   */
  private static boolean canHold(
      @Nonnull final ReferenceField field,
      @Nonnull final String key,
      @Nonnull final EntityRegistry registry) {
    return field.holds().stream()
        .anyMatch(
            held ->
                held.equals(ReferenceField.ANY_TYPE)
                    || held.equals(ReferenceField.ENTITY_TYPE_ENTITY)
                    || RetiredNames.key(held).equals(key)
                    || registry
                        .findEntitySpec(held)
                        .filter(RegistryKnowledge::keyCanNestUrn)
                        .isPresent());
  }
}
