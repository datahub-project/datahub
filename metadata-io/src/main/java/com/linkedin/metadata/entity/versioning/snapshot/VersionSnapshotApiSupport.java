package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_ENTITY_NAME;
import static com.linkedin.metadata.Constants.VERSION_SET_PROPERTIES_ASPECT_NAME;

import com.linkedin.common.VersionProperties;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.featureflags.FeatureFlags;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.versioning.BatchResolveItem;
import com.linkedin.metadata.entity.versioning.BatchResolveResult;
import com.linkedin.metadata.entity.versioning.CurrentVersionsPage;
import com.linkedin.metadata.entity.versioning.EntityVersioningService;
import com.linkedin.metadata.entity.versioning.ResolvedVersion;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRequest;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.versionset.VersionSetProperties;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * The parts of the version snapshot APIs that GraphQL and REST share: the feature gate, the version
 * set a create must also be authorized on, and resolve, batch resolve and list with the {@link
 * VersionSnapshotVisibility} rules already applied. Each API keeps only argument binding, its own
 * API authorization and response mapping.
 */
public final class VersionSnapshotApiSupport {

  /** Page size of listCurrentVersions when the caller does not give one. */
  public static final int DEFAULT_LIST_COUNT = 100;

  public static final String INVALID_URN_ERROR = "INVALID_URN";

  private VersionSnapshotApiSupport() {}

  /** One requested (urn, version) pair as the caller sent it; version defaults to latest. */
  public record RequestedVersion(@Nullable String urn, @Nullable String version) {}

  /**
   * The outcome of one requested pair, in request order: either {@code resolved} (with a null
   * entity when there is nothing the caller may see) or an error code and message.
   */
  public record BatchItemResult(
      @Nullable String urn,
      @Nonnull String requestedVersion,
      @Nullable ResolvedVersion resolved,
      @Nullable String errorCode,
      @Nullable String errorMessage) {}

  public static void requireEnabled(@Nonnull final FeatureFlags featureFlags) {
    if (!featureFlags.isEntityVersioning()) {
      throw new VersionSnapshotException(
          VersionSnapshotException.Code.FEATURE_DISABLED,
          "Entity versioning is disabled; set ENTITY_VERSIONING_ENABLED=true to use version snapshots.");
    }
    if (!featureFlags.isEntitySnapshotting()) {
      throw new VersionSnapshotException(
          VersionSnapshotException.Code.FEATURE_DISABLED,
          "Version snapshots are disabled; set ENTITY_SNAPSHOTTING_ENABLED=true to use them.");
    }
  }

  /**
   * The version set {@code liveUrn} already belongs to, which a create must also be authorized to
   * UPDATE on the set's own URN; null before the first snapshot, when the set is new.
   *
   * <p>Pass the result to the create as {@link VersionSnapshotRequest#authorizedVersionSet()}: the
   * create refuses with HEAD_MODIFIED when HEAD's set changed after this read (for example a
   * concurrent first snapshot started it), so it never extends a set the caller was not checked
   * against.
   */
  @Nullable
  public static Urn versionSetToAuthorize(
      @Nonnull OperationContext opContext, @Nonnull final Urn liveUrn) {
    final Aspect aspect =
        opContext
            .getAspectRetriever()
            .getLatestAspectObject(opContext, liveUrn, VERSION_PROPERTIES_ASPECT_NAME);
    return aspect == null ? null : new VersionProperties(aspect.data()).getVersionSet();
  }

  /**
   * Whether the caller may delete a version set: they need DELETE on the set and on its recorded
   * HEAD, whose history goes with it. A HEAD that was hard-deleted has nothing left to authorize
   * on, so then it is the set alone. A failed lookup is thrown, never taken for a missing HEAD.
   *
   * <p>A set that records no HEAD is refused here, not left to the delete: a first snapshot created
   * in between would give it a HEAD that the caller was not checked on.
   *
   * @param mayDelete the API's own check of DELETE on every URN given
   * @throws IllegalArgumentException when the URN isn't a version set
   * @throws VersionSnapshotException NOT_FOUND or NOT_SNAPSHOT_SET, to a caller who may delete the
   *     set, when it does not exist or records no HEAD
   */
  public static boolean mayDeleteVersionSet(
      @Nonnull OperationContext opContext,
      @Nonnull final Urn versionSetUrn,
      @Nonnull final Predicate<Set<Urn>> mayDelete) {
    if (!VERSION_SET_ENTITY_NAME.equals(versionSetUrn.getEntityType())) {
      throw new IllegalArgumentException(versionSetUrn + " is not a version set");
    }
    // A lagging replica could miss a new set's HEAD and skip its check.
    final OperationContext primary = opContext.withReadPreference(ReadPreference.PRIMARY);
    final AspectRetriever retriever = opContext.getAspectRetriever();
    final Aspect aspect =
        retriever.getLatestAspectObject(primary, versionSetUrn, VERSION_SET_PROPERTIES_ASPECT_NAME);
    final VersionSetProperties set =
        aspect == null ? null : new VersionSetProperties(aspect.data());
    final Urn head = set == null ? null : set.getHead();
    final boolean headExists = head != null && !isGone(primary, retriever, head);
    if (!mayDelete.test(headExists ? Set.of(versionSetUrn, head) : Set.of(versionSetUrn))) {
      return false;
    }
    VersionSnapshotSupport.requireHead(versionSetUrn, set);
    return true;
  }

  /** True only when the lookup answered that {@code urn} has no rows; soft-deleted still counts. */
  private static boolean isGone(
      @Nonnull OperationContext primary,
      @Nonnull final AspectRetriever retriever,
      @Nonnull final Urn urn) {
    // An entity type this build doesn't know is always reported as missing.
    final boolean isKnownType =
        primary.getEntityRegistry().findEntitySpec(urn.getEntityType()).isPresent();
    return isKnownType
        && Boolean.FALSE.equals(retriever.entityExists(primary, Set.of(urn)).get(urn));
  }

  /**
   * Resolves one pair. The live URN is checked first, so a caller who may not view it learns
   * nothing from the service and gets what a missing URN gets (no label, no entity). A target the
   * caller may not view is answered as if it had never been created ({@link
   * VersionSnapshotVisibility#hiddenVersion}): a label is echoed with no entity, and latest is HEAD
   * in a snapshot set and absent in an append-only one.
   */
  @Nonnull
  public static ResolvedVersion resolve(
      @Nonnull OperationContext opContext,
      @Nonnull final EntityVersioningService service,
      @Nonnull final Urn liveUrn,
      @Nonnull final String version) {
    if (!VersionSnapshotVisibility.canView(opContext, liveUrn)) {
      return VersionSnapshotVisibility.absent(liveUrn);
    }
    final ResolvedVersion resolved = service.resolveVersion(opContext, liveUrn, version);
    final Urn target = resolved.entityUrn();
    return target == null
            || target.equals(liveUrn)
            || VersionSnapshotVisibility.canView(opContext, target)
        ? resolved
        : VersionSnapshotVisibility.hiddenVersion(opContext, liveUrn, version, target);
  }

  /**
   * The URNs of a batch that parse, for API-level authorization before resolving.
   *
   * @throws IllegalArgumentException for more than {@link
   *     EntityVersioningService#MAX_BATCH_RESOLVE_ITEMS} items, before any of them is parsed
   */
  @Nonnull
  public static Set<Urn> parseableUrns(@Nonnull final List<RequestedVersion> items) {
    requireBatchSize(items);
    return items.stream()
        .filter(Objects::nonNull)
        .map(item -> parseOrNull(item.urn()))
        .filter(Objects::nonNull)
        .collect(Collectors.toCollection(LinkedHashSet::new));
  }

  /**
   * Resolves many pairs, one result per item in request order. A malformed URN fails only its item
   * with {@link #INVALID_URN_ERROR}; an item whose live URN or target the caller may not view looks
   * the same as one that does not exist.
   *
   * @throws IllegalArgumentException for a null item or more than {@link
   *     EntityVersioningService#MAX_BATCH_RESOLVE_ITEMS} items
   */
  @Nonnull
  public static List<BatchItemResult> batchResolve(
      @Nonnull OperationContext opContext,
      @Nonnull final EntityVersioningService service,
      @Nonnull final List<RequestedVersion> items) {
    requireBatchSize(items);
    if (items.stream().anyMatch(Objects::isNull)) {
      throw new IllegalArgumentException("Batch resolve items must not be null");
    }
    final List<BatchItemResult> out = new ArrayList<>(Collections.nCopies(items.size(), null));
    final List<BatchResolveItem> toResolve = new ArrayList<>();
    final List<Integer> positions = new ArrayList<>();
    for (int i = 0; i < items.size(); i++) {
      final RequestedVersion item = items.get(i);
      final String version =
          item.version() != null ? item.version() : VersionSnapshotMarker.LATEST_LABEL;
      final Urn liveUrn = parseOrNull(item.urn());
      if (liveUrn == null) {
        out.set(
            i, new BatchItemResult(item.urn(), version, null, INVALID_URN_ERROR, "Invalid urn"));
      } else if (VersionSnapshotVisibility.canView(opContext, liveUrn)) {
        toResolve.add(new BatchResolveItem(liveUrn, version));
        positions.add(i);
      } else {
        // Not shown to the service at all: it would answer NOT_LIVE for a snapshot URN.
        out.set(i, resolved(liveUrn, version, VersionSnapshotVisibility.absent(liveUrn)));
      }
    }
    final List<BatchResolveResult> results =
        toResolve.isEmpty() ? List.of() : service.batchResolveVersions(opContext, toResolve);
    for (int k = 0; k < results.size(); k++) {
      final BatchResolveResult r = results.get(k);
      final Urn liveUrn = r.item().liveUrn();
      out.set(
          positions.get(k),
          r.resolved() != null
              ? resolved(
                  liveUrn,
                  r.item().version(),
                  VersionSnapshotVisibility.visibleOrAbsent(
                      opContext, r.resolved(), r.item().version()))
              : new BatchItemResult(
                  liveUrn.toString(),
                  r.item().version(),
                  null,
                  r.errorCode() != null ? r.errorCode().name() : null,
                  r.errorMessage()));
    }
    return out;
  }

  /**
   * The registry name of the snapshottable type {@code entityType} names. The name matches in any
   * case, and the GraphQL {@code EntityType} form ({@code DATA_PRODUCT}) is accepted too, so both
   * APIs take the same strings. The name as given is tried first; dropping underscores only then
   * keeps a registry name that has underscores reachable.
   *
   * @throws IllegalArgumentException when no type has that name, or the type has no {@code
   *     versionProperties} aspect; the message lists the snapshottable types
   */
  @Nonnull
  public static String snapshottableEntityName(
      @Nonnull final EntityRegistry registry, @Nonnull final String entityType) {
    return registry
        .findEntitySpec(entityType)
        .or(() -> registry.findEntitySpec(entityType.replace("_", "")))
        .filter(VersionSnapshotApiSupport::isSnapshottable)
        .map(EntitySpec::getName)
        .orElseThrow(
            () ->
                new IllegalArgumentException(
                    "Unknown or unversioned entity type '"
                        + entityType
                        + "'; snapshottable types are "
                        + snapshottableEntityNames(registry)));
  }

  private static boolean isSnapshottable(@Nonnull final EntitySpec spec) {
    return spec.hasAspect(VERSION_PROPERTIES_ASPECT_NAME);
  }

  @Nonnull
  private static List<String> snapshottableEntityNames(@Nonnull final EntityRegistry registry) {
    return registry.getEntitySpecs().values().stream()
        .filter(VersionSnapshotApiSupport::isSnapshottable)
        .map(EntitySpec::getName)
        .sorted()
        .collect(Collectors.toList());
  }

  /**
   * A page of live entities of a type with their latest version, leaving out the ones whose live
   * URN or latest version the caller may not view. {@code count} defaults to {@link
   * #DEFAULT_LIST_COUNT} and is clamped to 1..{@link
   * EntityVersioningService#MAX_LIST_CURRENT_VERSIONS_COUNT}.
   */
  @Nonnull
  public static CurrentVersionsPage listCurrentVersions(
      @Nonnull OperationContext opContext,
      @Nonnull final EntityVersioningService service,
      @Nonnull final String entityType,
      @Nullable final Integer count,
      @Nullable final String scrollId) {
    final int capped =
        Math.max(
            1,
            Math.min(
                count != null ? count : DEFAULT_LIST_COUNT,
                EntityVersioningService.MAX_LIST_CURRENT_VERSIONS_COUNT));
    final CurrentVersionsPage page =
        service.listCurrentVersions(opContext, entityType, capped, scrollId);
    return new CurrentVersionsPage(
        page.results().stream()
            .filter(r -> VersionSnapshotVisibility.canSee(opContext, r.liveUrn(), r.entityUrn()))
            .collect(Collectors.toList()),
        page.nextScrollId());
  }

  private static void requireBatchSize(@Nonnull final List<RequestedVersion> items) {
    if (items.size() > EntityVersioningService.MAX_BATCH_RESOLVE_ITEMS) {
      throw new IllegalArgumentException(
          "At most " + EntityVersioningService.MAX_BATCH_RESOLVE_ITEMS + " items per call");
    }
  }

  @Nonnull
  private static BatchItemResult resolved(
      @Nonnull final Urn liveUrn,
      @Nonnull final String version,
      @Nonnull final ResolvedVersion resolved) {
    return new BatchItemResult(liveUrn.toString(), version, resolved, null, null);
  }

  @Nullable
  private static Urn parseOrNull(@Nullable final String urn) {
    if (urn == null) {
      return null;
    }
    try {
      return UrnUtils.getUrn(urn);
    } catch (RuntimeException e) {
      return null;
    }
  }
}
