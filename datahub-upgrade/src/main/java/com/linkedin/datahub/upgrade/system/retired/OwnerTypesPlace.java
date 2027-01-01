package com.linkedin.datahub.upgrade.system.retired;

import static com.linkedin.metadata.Constants.DEFAULT_OWNERSHIP_TYPE_URN;
import static com.linkedin.metadata.Constants.OWNERSHIP_ASPECT_NAME;
import static com.linkedin.metadata.Constants.OWNERSHIP_TYPE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.OWNERSHIP_TYPE_INFO_ASPECT_NAME;
import static com.linkedin.metadata.search.utils.QueryUtils.newFilter;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;

import com.linkedin.common.OwnershipType;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.metadata.aspect.hooks.OwnershipOwnerTypes;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.entity.RetiredReferenceRemover;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.SearchService;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import javax.annotation.Nonnull;

/**
 * Removes the urns of a retired entity type from {@code ownership.ownerTypes}, the owners grouped
 * by ownership type, and drops an ownership type whose list it empties.
 *
 * <p>The map is derived: a write of {@code ownership} that has owners rebuilds it from them. So
 * this place runs after {@link RelationshipReferencePlace}, which removes the owners; before it,
 * its own write would get the urn back from the owners and fail. What it finds is what no rebuild
 * removes, such as the urns left when the last owner went.
 *
 * <p>The candidates come from a search on {@code ownerTypes.<ownership type urn>}, the field the
 * map is indexed under, for the stored ownership types and the system ones, over every entity type
 * with the aspect.
 */
public class OwnerTypesPlace extends StoredAspectPlace {

  static final String ID = "ownerTypes";

  static final String OWNER_TYPES = "ownerTypes";
  static final String FIELD = OWNERSHIP_ASPECT_NAME + "." + OWNER_TYPES;
  static final String PATH = "/ownerTypes/*/*";

  static final String SYSTEM_TYPE_PREFIX = "urn:li:ownershipType:__system__";

  /** Ownership types searched at once, far below the search's limit on clauses. */
  static final int TYPES_PER_SEARCH = 100;

  private final SearchService searchService;

  public OwnerTypesPlace(
      @Nonnull final SearchService searchService, @Nonnull final AspectDao aspectDao) {
    super(aspectDao, Map.of(OWNERSHIP_ASPECT_NAME, Map.of(PATH, FIELD)));
    this.searchService = Objects.requireNonNull(searchService, "searchService");
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Override
  public void forEachCandidatePage(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Consumer<List<AspectRef>> consumer) {
    final List<String> entityNames = entityNamesWith(run, OWNERSHIP_ASPECT_NAME);
    if (entityNames.isEmpty()) {
      return;
    }
    final String prefix = RetiredRecordLookup.urnPrefix(run.getTombstone().entityType());
    final List<String> ownershipTypes = new ArrayList<>(ownershipTypes(run));
    for (int start = 0; start < ownershipTypes.size(); start += TYPES_PER_SEARCH) {
      run.renewLock();
      RetiredRecordLookup.scroll(
          run,
          searchService,
          entityNames,
          anyOwnerOfType(
              ownershipTypes.subList(
                  start, Math.min(ownershipTypes.size(), start + TYPES_PER_SEARCH)),
              prefix),
          urns -> consumer.accept(candidates(urns, OWNERSHIP_ASPECT_NAME)));
    }
  }

  /** Removes the urns of the type from each list, and each list it empties. */
  @Nonnull
  @Override
  public RetiredReferenceRemover.Edit edit(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Referrer referrer) {
    final String entityType = run.getTombstone().entityType();
    return stored -> {
      if (!(stored.data().get(OWNER_TYPES) instanceof DataMap byType)) {
        return false;
      }
      boolean changed = false;
      for (String ownershipType : List.copyOf(byType.keySet())) {
        if (!(byType.get(ownershipType) instanceof DataList owners)) {
          continue;
        }
        final boolean removed =
            owners.removeIf(
                owner ->
                    owner instanceof String string && RetiredUrnStrip.isOfType(string, entityType));
        if (removed && owners.isEmpty()) {
          byType.remove(ownershipType);
        }
        changed |= removed;
      }
      return changed;
    };
  }

  /**
   * The ownership types the map may be keyed by: the system ones, which owners without a type urn
   * fall back to, and every stored one, soft-deleted ones included.
   */
  @Nonnull
  Set<String> ownershipTypes(@Nonnull final RetiredTombstoneRun run) {
    final Set<String> types = new TreeSet<>();
    types.add(DEFAULT_OWNERSHIP_TYPE_URN.toString());
    for (OwnershipType type : OwnershipType.values()) {
      if (type != OwnershipType.$UNKNOWN) {
        types.add(SYSTEM_TYPE_PREFIX + type.name().toLowerCase(Locale.ROOT));
      }
    }
    StoredAspectScan.forEachRow(
        run,
        aspectDao,
        OWNERSHIP_TYPE_ENTITY_NAME,
        OWNERSHIP_TYPE_INFO_ASPECT_NAME,
        row -> types.add(row.getUrn()));
    return types;
  }

  /** Entities with an owner whose urn starts with {@code prefix} under any of {@code types}. */
  @Nonnull
  static Filter anyOwnerOfType(@Nonnull final List<String> types, @Nonnull final String prefix) {
    final ConjunctiveCriterionArray anyType = new ConjunctiveCriterionArray();
    for (String type : types) {
      anyType.addAll(
          newFilter(
                  buildCriterion(
                      OWNER_TYPES + "." + OwnershipOwnerTypes.encodeFieldName(type),
                      Condition.START_WITH,
                      prefix))
              .getOr());
    }
    return new Filter().setOr(anyType);
  }

  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of(CoveredField.field("ownership", "/ownerTypes"));
  }
}
