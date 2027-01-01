package com.linkedin.datahub.upgrade.system.retired;

import com.google.common.collect.Lists;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.entity.AspectDao;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.utils.retired.ReferenceCatalog;
import com.linkedin.metadata.utils.retired.ReferenceField;
import com.linkedin.metadata.utils.retired.ReferenceKind;
import com.linkedin.metadata.utils.retired.ReferenceRule;
import com.linkedin.metadata.utils.retired.ReferenceValues;
import com.linkedin.metadata.utils.retired.RetiredReferenceValues;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Removes the retired type's urns from the schema catalog fields no dedicated lookup or place
 * reads, as each field's rule says, and leaves the rest for support. For an aspect that holds the
 * type in one of these fields:
 *
 * <ul>
 *   <li>{@link ReferenceRule#STRIP}: the urns of the type go, the way a normal hard delete removes
 *       them ({@link RetiredUrnStrip});
 *   <li>{@link ReferenceRule#STRIP_IF_OTHERS_REMAIN}: the same, unless a list would be left with no
 *       entry, which would widen what the record means;
 *   <li>any other rule ({@link ReferenceRule#SUPPORT}, {@link ReferenceRule#CASCADE}, {@link
 *       ReferenceRule#DELETE_RECORD}, {@link ReferenceRule#UNCLASSIFIED}), a type name, a urn that
 *       nests one of the type, or a urn only deleting the whole aspect removes: the aspect is left
 *       as it is, with the reason, and the reference stops the tombstone at {@link
 *       RetiredReferenceLookup.Level#SUPPORT}.
 * </ul>
 *
 * <p>An aspect with any reference it leaves isn't edited at all. {@link ReferenceRule#STOP} fields
 * are {@link CatalogFieldReferenceLookup}'s, since an admin deletes those records in the UI.
 */
@Slf4j
public class CatalogFieldPlace extends StoredAspectPlace {

  static final String ID = "catalogFieldStrips";

  /** Every rule but the ones no one reads and {@link ReferenceRule#STOP}. */
  static final Set<ReferenceRule> RULES = rules();

  private final ReferenceCatalog catalog;
  private final Supplier<List<RetiredReferenceLookup>> otherLookups;

  /**
   * @param otherLookups the lookups the check runs, read on each run so this bean doesn't depend on
   *     them when it's built; the fields they cover are left to them
   */
  public CatalogFieldPlace(
      @Nonnull final ReferenceCatalog catalog,
      @Nonnull final AspectDao aspectDao,
      @Nonnull final Supplier<List<RetiredReferenceLookup>> otherLookups) {
    super(aspectDao, Map.of());
    this.catalog = Objects.requireNonNull(catalog, "catalog");
    this.otherLookups = Objects.requireNonNull(otherLookups, "otherLookups");
  }

  @Nonnull
  @Override
  public String id() {
    return ID;
  }

  @Override
  public void forEachCandidatePage(
      @Nonnull final RetiredTombstoneRun run, @Nonnull final Consumer<List<AspectRef>> consumer) {
    for (String aspectName : fields(run).keySet()) {
      final List<AspectRef> found = new ArrayList<>();
      CatalogFields.forEachRowMentioningType(
          run,
          aspectDao,
          aspectName,
          row -> {
            try {
              found.add(new AspectRef(Urn.createFromString(row.getUrn()), aspectName));
            } catch (URISyntaxException e) {
              log.warn("Skipping {} row of {}, which isn't a urn", aspectName, row.getUrn());
            }
          });
      for (List<AspectRef> page : Lists.partition(found, RetiredPaging.PAGE_SIZE)) {
        run.renewLock();
        consumer.accept(page);
      }
    }
  }

  @Nonnull
  @Override
  List<Referrer> decide(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final Map<AspectRef, RecordTemplate> stored) {
    final Map<String, List<ReferenceField>> fields = fields(run);
    final List<Referrer> referrers = new ArrayList<>();
    stored.forEach(
        (candidate, aspect) -> {
          final Referrer referrer =
              decide(
                  run, candidate, aspect, fields.getOrDefault(candidate.aspectName(), List.of()));
          if (referrer != null) {
            referrers.add(referrer);
          }
        });
    return referrers;
  }

  /**
   * An edit of the fields that hold the type, when every one can be edited; otherwise {@link
   * Removal#LEAVE} with the fields it can't edit and the first reason. Null when none holds it.
   */
  @Nullable
  private static Referrer decide(
      @Nonnull final RetiredTombstoneRun run,
      @Nonnull final AspectRef candidate,
      @Nonnull final RecordTemplate aspect,
      @Nonnull final List<ReferenceField> fields) {
    final String entityType = run.getTombstone().entityType();
    final EntityRegistry registry = run.getOpContext().getEntityRegistry();
    final RetiredNames retiredType = CatalogFields.retiredType(entityType);
    final List<String> editFields = new ArrayList<>();
    final List<String> editPaths = new ArrayList<>();
    final List<String> leftFields = new ArrayList<>();
    final List<String> leftPaths = new ArrayList<>();
    String reason = null;
    for (ReferenceField field : fields) {
      final boolean holdsType =
          ReferenceValues.read(aspect.data(), field.path()).stream()
              .anyMatch(
                  value ->
                      RetiredReferenceValues.retiredReference(field, value, registry, retiredType)
                          != null);
      if (!holdsType) {
        continue;
      }
      final String named = name(field);
      final String left = whyLeft(registry, aspect, field, entityType);
      if (left == null) {
        editFields.add(named);
        editPaths.add(field.path());
      } else {
        leftFields.add(named);
        leftPaths.add(field.path());
        reason = reason == null ? left : reason;
      }
    }
    if (!leftFields.isEmpty()) {
      return new Referrer(candidate, leftFields, leftPaths, Removal.LEAVE, reason, null);
    }
    return editFields.isEmpty()
        ? null
        : new Referrer(candidate, editFields, editPaths, Removal.EDIT, null, null);
  }

  /** Why the type's reference in {@code field} can't be removed here, or null when it can. */
  @Nullable
  static String whyLeft(
      @Nonnull final EntityRegistry registry,
      @Nonnull final RecordTemplate aspect,
      @Nonnull final ReferenceField field,
      @Nonnull final String entityType) {
    if (field.rule() != ReferenceRule.STRIP
        && field.rule() != ReferenceRule.STRIP_IF_OTHERS_REMAIN) {
      return "the catalog's rule for " + name(field) + " is " + field.rule();
    }
    if (field.kind() == ReferenceKind.TYPE_NAME) {
      return name(field) + " holds the type's name, which the cleanup doesn't edit";
    }
    final List<String> components = RetiredUrnStrip.components(field.path());
    if (!RetiredUrnStrip.urnsNesting(registry, aspect, components, entityType).isEmpty()) {
      return RetiredUrnStrip.NESTED_REASON;
    }
    if (RetiredUrnStrip.urnsOfType(aspect, components, entityType).isEmpty()) {
      return name(field) + " names the type another way than by a urn of it";
    }
    if (RetiredUrnStrip.removalAt(aspect.schema(), components) == RetiredUrnStrip.Removal.NONE) {
      return name(field) + " is required all the way up: only deleting the aspect removes it";
    }
    if (field.rule() == ReferenceRule.STRIP_IF_OTHERS_REMAIN
        && leavesAListEmpty(aspect.data(), field.path(), entityType)) {
      return name(field) + " would be left with no entry, which widens the record";
    }
    return null;
  }

  /**
   * Whether removing the type's urns at {@code path}, which ends in a list's {@code *}, would leave
   * one of the lists there with no entry.
   */
  static boolean leavesAListEmpty(
      @Nonnull final DataMap data, @Nonnull final String path, @Nonnull final String entityType) {
    if (!path.endsWith("/*")) {
      return false;
    }
    final List<DataList> lists = new ArrayList<>();
    collectLists(data, RetiredUrnStrip.components(path.substring(0, path.length() - 2)), 0, lists);
    return lists.stream()
        .anyMatch(
            list ->
                !list.isEmpty()
                    && list.stream()
                        .allMatch(
                            element ->
                                element instanceof String string
                                    && RetiredUrnStrip.isOfType(string, entityType)));
  }

  private static void collectLists(
      @Nullable final Object node,
      @Nonnull final List<String> components,
      final int index,
      @Nonnull final List<DataList> lists) {
    if (node == null) {
      return;
    }
    if (index == components.size()) {
      if (node instanceof DataList list) {
        lists.add(list);
      }
      return;
    }
    final String component = components.get(index);
    if ("*".equals(component)) {
      if (node instanceof DataList list) {
        list.forEach(element -> collectLists(element, components, index + 1, lists));
      } else if (node instanceof DataMap map) {
        map.values().forEach(value -> collectLists(value, components, index + 1, lists));
      }
    } else if (node instanceof DataMap map) {
      collectLists(map.get(component), components, index + 1, lists);
    }
  }

  /** {@code <aspect>.<path>}, as the record names a field. */
  @Nonnull
  static String name(@Nonnull final ReferenceField field) {
    return field.aspect() + "." + field.path().substring(1);
  }

  @Nonnull
  private Map<String, List<ReferenceField>> fields(@Nonnull final RetiredTombstoneRun run) {
    return CatalogFields.toRead(
        catalog,
        otherLookups.get().stream().filter(CatalogFieldPlace::isOther).toList(),
        run.getOpContext().getEntityRegistry(),
        run.getTombstone().entityType(),
        RULES);
  }

  /** Whether {@code lookup} is one whose fields this place leaves to it. */
  static boolean isOther(@Nonnull final RetiredReferenceLookup lookup) {
    return !(lookup instanceof CatalogFieldReferenceLookup) && !lookup.id().equals(ID);
  }

  /** None: the fields it reads depend on the other lookups, and no other lookup reads them. */
  @Nonnull
  @Override
  public List<CoveredField> coveredFields() {
    return List.of();
  }

  @Nonnull
  private static Set<ReferenceRule> rules() {
    final Set<ReferenceRule> rules = EnumSet.allOf(ReferenceRule.class);
    rules.removeAll(CatalogFields.SKIPPED_RULES);
    rules.remove(ReferenceRule.STOP);
    return Set.copyOf(rules);
  }
}
