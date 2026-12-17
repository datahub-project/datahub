package com.linkedin.metadata.entity.versioning.snapshot;

import static com.linkedin.metadata.Constants.INITIAL_VERSION_SORT_ID;
import static com.linkedin.metadata.Constants.SNAPSHOT_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STATUS_ASPECT_NAME;
import static com.linkedin.metadata.Constants.VERSION_PROPERTIES_ASPECT_NAME;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;
import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.UNVERSIONED_ASPECT_VERSION;
import static com.linkedin.metadata.utils.SystemMetadataUtils.createDefaultSystemMetadata;

import com.linkedin.common.AuditStamp;
import com.linkedin.common.MetadataAttribution;
import com.linkedin.common.Status;
import com.linkedin.common.VersionProperties;
import com.linkedin.common.VersionTag;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.DataMap;
import com.linkedin.data.schema.DataSchema;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.data.template.StringMap;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.plugins.validation.ValidationSubType;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.entity.versioning.AlphanumericSortIdGenerator;
import com.linkedin.metadata.entity.versioning.PinnedReference;
import com.linkedin.metadata.entity.versioning.SnapshotRule;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException.Code;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRequest;
import com.linkedin.metadata.entity.versioning.VersionSnapshotResult;
import com.linkedin.metadata.entity.versioning.VersionSnapshotRules;
import com.linkedin.metadata.entity.versioning.sideeffects.VersioningSideEffectSupport;
import com.linkedin.metadata.entity.versioning.snapshot.VersionSnapshotSupport.Snapshot;
import com.linkedin.metadata.entity.versioning.validation.VersionSnapshotWriters;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.utils.EntityKeyUtils;
import com.linkedin.metadata.utils.GenericRecordUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.versionset.VersionSetProperties;
import com.linkedin.versionset.VersioningScheme;
import io.datahubproject.metadata.context.OperationContext;
import java.net.URISyntaxException;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Creates version snapshots: copies HEAD into a new snapshot in one synchronous batch (one
 * transaction).
 *
 * <p>Writes run as the system actor (the caller authorizes the user first) so that only the server
 * can set the snapshot marker; audit stamps keep the user and name the system as impersonator.
 * Concurrent creates of the same HEAD are safe across pods without a lock: the set and the snapshot
 * key are written create-only and the set row is compare-and-set, so a loser fails or returns the
 * winner's snapshot.
 */
@Slf4j
final class VersionSnapshotCreator {

  /** sortId of HEAD in a set with caller-supplied labels; sorts below any useful sortId. */
  static final String CALLER_MODE_HEAD_SORT_ID = "0";

  private static final Pattern SORT_ID_PATTERN = Pattern.compile("^[A-Za-z0-9._+\\-]{1,64}$");

  /** The URL-encoded URN is the search document id; DataHub rejects longer ones. */
  private static final int MAX_URN_BYTES = 512;

  /** Server labels already taken (squatted) that a create skips before giving up. */
  private static final int MAX_LABEL_SKIPS = 100;

  /**
   * Rows a create writes besides the copies of HEAD's aspects and columns: HEAD's
   * versionProperties, and the snapshot's key and versionProperties.
   */
  private static final int FIXED_ROWS = 3;

  /**
   * Rows each named column is assumed to write when write permits are reserved, its key and
   * snapshot flags included. Most columns write fewer (many have no copy at all), a few write more;
   * the reservation is an estimate, not a bound.
   */
  private static final int ESTIMATED_ROWS_PER_COLUMN = 5;

  /**
   * System metadata property on a new snapshot's versionProperties row: a random id per create
   * call, so a call whose write threw can tell whether the stored snapshot is its own.
   */
  static final String REQUEST_ID_KEY = "versionSnapshotRequest";

  private final EntityService<?> entityService;
  private final VersionSnapshotRules snapshotRules;
  private final VersionSnapshotLimits limits;
  private final VersionSnapshotSupport support;

  /**
   * Permits for the aspect rows creates on this server are writing, taken from an estimate of each
   * create's rows (see {@link WritePermits}); waiters queue fairly.
   */
  private final Semaphore writePermits;

  /**
   * @param entityService reads HEAD and writes the snapshot
   * @param snapshotRules the per-type snapshot rules
   * @param limits size and load limits
   * @param support shared reads and naming
   */
  VersionSnapshotCreator(
      @Nonnull EntityService<?> entityService,
      @Nonnull VersionSnapshotRules snapshotRules,
      @Nonnull VersionSnapshotLimits limits,
      @Nonnull VersionSnapshotSupport support) {
    this.entityService = entityService;
    this.snapshotRules = snapshotRules;
    this.limits = limits;
    this.support = support;
    this.writePermits = new Semaphore(limits.maxConcurrentAspectWrites(), true);
  }

  /** HEAD's versioning state as the create found it; both null before the first snapshot. */
  private record LiveState(
      @Nullable VersionProperties headProperties, @Nullable VersionSetProperties set) {}

  /**
   * The snapshot being created.
   *
   * @param callerMode true when the set takes caller-supplied labels
   * @param versionSetUrn the set, existing or about to be created
   * @param urnKeyField the key field naming the set's snapshots
   * @param latest the set's latest snapshot, or null when it has none
   * @param label the new snapshot's label
   * @param sortId the new snapshot's sortId
   * @param snapshotUrn the new snapshot's URN
   * @param checkedLatest with expectedLatest, the set's latest as read when it was checked (HEAD
   *     when the set has none yet), which the write checks again; null without it
   */
  private record Target(
      boolean callerMode,
      @Nonnull Urn versionSetUrn,
      @Nonnull String urnKeyField,
      @Nullable Snapshot latest,
      @Nullable String latestSortId,
      @Nonnull String label,
      @Nonnull String sortId,
      @Nonnull Urn snapshotUrn,
      @Nonnull String requestId,
      @Nullable Urn checkedLatest) {}

  /**
   * HEAD's copied aspects, and its columns.
   *
   * @param namedColumns every column HEAD's schemaMetadata names, with the v1 alias of each v2 path
   * @param columns the columns copied (those with metadata to copy), with their aspects
   */
  private record HeadCopy(
      @Nonnull EntityResponse entity,
      @Nonnull Set<Urn> namedColumns,
      @Nonnull Map<Urn, EntityResponse> columns) {}

  /** The built proposals and what the result reports. */
  private record Prepared(
      @Nonnull SnapshotWrites writes,
      @Nonnull List<Urn> liveColumns,
      @Nonnull Set<PinnedReference> pins) {}

  /**
   * Creates a snapshot of HEAD.
   *
   * @param userContext the caller's context; the caller has authorized the create
   * @param liveUrn HEAD
   * @param request label, sortId and preconditions
   * @return the new snapshot, or the existing one when a caller-labelled create is retried
   */
  @Nonnull
  VersionSnapshotResult create(
      @Nonnull OperationContext userContext,
      @Nonnull Urn liveUrn,
      @Nonnull VersionSnapshotRequest request) {
    requireSupportedCall(userContext);
    final long start = System.nanoTime();
    final OperationContext primary = support.primary();
    final EntitySpec spec = support.entitySpec(liveUrn);
    final SnapshotRule rule = rule(spec);
    final LiveState live = readLiveState(primary, liveUrn, spec);
    checkAuthorizedVersionSet(liveUrn, live, request.authorizedVersionSet());
    final boolean callerMode = checkLabelMode(live, request);

    final Target target = target(primary, liveUrn, spec, rule, live, request, callerMode);
    if (callerMode && exists(primary, target.snapshotUrn())) {
      // Caller labels are the idempotency key: a retry of a call that succeeded returns its
      // snapshot. Checked before the staleness and ordering rules, which that call already moved
      // past.
      return existing(primary, target);
    }
    checkAgainstLatest(target, request.expectedLatest());

    final AuditStamp userStamp = userContext.getAuditStamp();
    try (WritePermits permits = new WritePermits()) {
      final Prepared prepared =
          prepare(primary, liveUrn, spec, rule, live, target, request, userStamp, permits);
      permits.trimTo(prepared.writes().proposals().size());
      return ingest(userContext, primary, liveUrn, target, prepared, userStamp, start);
    }
  }

  private void requireSupportedCall(@Nonnull OperationContext userContext) {
    if (limits.cassandra()) {
      throw new VersionSnapshotException(
          Code.UNSUPPORTED_BACKEND,
          "Version snapshots need single-transaction writes, which Cassandra can't give");
    }
    if (userContext.getRequestContext() == null) {
      throw new IllegalStateException(
          "createVersionSnapshot needs a request context; it can't run as an internal call");
    }
  }

  /** The type's rules; NOT_SNAPSHOTTABLE when no policy covers it. */
  @Nonnull
  private SnapshotRule rule(@Nonnull EntitySpec spec) {
    return snapshotRules
        .rule(spec.getName())
        .orElseThrow(
            () ->
                new VersionSnapshotException(
                    Code.NOT_SNAPSHOTTABLE,
                    spec.getName() + " is not snapshottable under the version snapshot policy"));
  }

  /**
   * Reads HEAD. Rejects snapshots (NOT_LIVE), a removed HEAD (HEAD_REMOVED) and members of sets
   * that aren't snapshot sets (NOT_SNAPSHOTTABLE): an entity with versionProperties is snapshotted
   * only when it is HEAD.
   */
  @Nonnull
  private LiveState readLiveState(
      @Nonnull OperationContext primary, @Nonnull Urn liveUrn, @Nonnull EntitySpec spec) {
    final Map<String, SystemAspect> aspects =
        support.systemAspects(
            primary,
            liveUrn,
            Set.of(spec.getKeyAspectName(), VERSION_PROPERTIES_ASPECT_NAME, STATUS_ASPECT_NAME));
    final SystemAspect key = aspects.get(spec.getKeyAspectName());
    if (key == null) {
      throw new VersionSnapshotException(Code.NOT_FOUND, liveUrn + " does not exist");
    }
    if (VersionSnapshotSupport.isSnapshotKey(key)) {
      throw new VersionSnapshotException(Code.NOT_LIVE, liveUrn + " is a version snapshot");
    }
    final SystemAspect status = aspects.get(STATUS_ASPECT_NAME);
    if (status != null
        && Boolean.TRUE.equals(new Status(status.getRecordTemplate().data()).isRemoved())) {
      throw new VersionSnapshotException(
          Code.HEAD_REMOVED, liveUrn + " is soft-deleted; restore it before taking a snapshot");
    }
    final SystemAspect vpAspect = aspects.get(VERSION_PROPERTIES_ASPECT_NAME);
    if (vpAspect == null) {
      return new LiveState(null, null);
    }
    final VersionProperties vp = new VersionProperties(vpAspect.getRecordTemplate().data());
    if (VersioningSideEffectSupport.isSnapshot(vp)) {
      throw new VersionSnapshotException(Code.NOT_LIVE, liveUrn + " is a version snapshot");
    }
    if (!VersionSnapshotMarker.hasHeadLabel(vp)) {
      throw notSnapshottable(liveUrn, vp);
    }
    final VersionSetProperties set = support.versionSetProperties(primary, vp.getVersionSet());
    if (set == null) {
      // HEAD keeps its label but its set row is gone (the set was hard-deleted on its own). A
      // create would try to start the set again and fail its create-only precondition every time.
      throw new VersionSnapshotException(
          Code.HEAD_REMOVED,
          String.format(
              "%s is labelled HEAD but its version set %s no longer exists",
              liveUrn, vp.getVersionSet()));
    }
    // A HEAD label in a set without snapshots is an ordinary version's free-text label.
    if (!VersionSnapshotMarker.isHead(liveUrn, set)) {
      throw notSnapshottable(liveUrn, vp);
    }
    return new LiveState(vp, set);
  }

  @Nonnull
  private static VersionSnapshotException notSnapshottable(
      @Nonnull Urn liveUrn, @Nonnull VersionProperties vp) {
    return new VersionSnapshotException(
        Code.NOT_SNAPSHOTTABLE,
        String.format(
            "%s is version %s of %s, not its HEAD",
            liveUrn, vp.getVersion().getVersionTag(), vp.getVersionSet()));
  }

  /**
   * Refuses the create when HEAD's version set is not the one the API authorized, e.g. a concurrent
   * first snapshot started the set after the check. From here on the set row is written create-only
   * or compare-and-set, so it can't change under this create unnoticed.
   */
  private static void checkAuthorizedVersionSet(
      @Nonnull Urn liveUrn,
      @Nonnull LiveState live,
      @Nullable VersionSnapshotRequest.AuthorizedVersionSet authorized) {
    if (authorized == null) {
      return;
    }
    final Urn current =
        live.headProperties() != null ? live.headProperties().getVersionSet() : null;
    if (!Objects.equals(current, authorized.urn())) {
      throw new VersionSnapshotException(
          Code.HEAD_MODIFIED,
          String.format(
              "the version set of %s changed after the create was authorized; retry", liveUrn));
    }
  }

  /**
   * Checks the request against the set's labelling mode: an existing set keeps the mode of its
   * first snapshot; a new one takes caller labels when the request supplies one.
   *
   * @return true for caller-supplied labels, false for server-assigned ones
   */
  private static boolean checkLabelMode(
      @Nonnull LiveState live, @Nonnull VersionSnapshotRequest request) {
    if ((request.label() == null) != (request.sortId() == null)) {
      throw new VersionSnapshotException(
          Code.INVALID_LABEL, "Supply both a label and a sortId, or neither");
    }
    final boolean supplied = request.label() != null;
    final boolean callerMode =
        live.headProperties() != null
            ? live.headProperties().getVersioningScheme()
                != VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB
            : supplied;
    if (callerMode != supplied) {
      throw new VersionSnapshotException(
          Code.LABEL_MODE_MISMATCH,
          callerMode
              ? "This version set takes caller-supplied labels; pass a label and sortId"
              : "This version set takes server-assigned labels; omit the label and sortId");
    }
    if (callerMode) {
      validateCallerLabel(request.label(), request.sortId());
    }
    return callerMode;
  }

  private static void validateCallerLabel(@Nonnull String label, @Nonnull String sortId) {
    if (VersionSnapshotMarker.isReservedLabel(label)) {
      throw new VersionSnapshotException(Code.RESERVED_LABEL, label + " is reserved");
    }
    if (!VersionSnapshotSupport.LABEL_PATTERN.matcher(label).matches()) {
      throw new VersionSnapshotException(
          Code.INVALID_LABEL, "Labels are 1-64 characters of letters, digits and . + -");
    }
    if (!SORT_ID_PATTERN.matcher(sortId).matches()) {
      throw new VersionSnapshotException(
          Code.INVALID_SORT_ID, "sortId is 1-64 characters of letters, digits and . _ + -");
    }
  }

  /** Works out the set, the naming rule, the label, the sortId and the snapshot's URN. */
  @Nonnull
  private Target target(
      @Nonnull OperationContext primary,
      @Nonnull Urn liveUrn,
      @Nonnull EntitySpec spec,
      @Nonnull SnapshotRule rule,
      @Nonnull LiveState live,
      @Nonnull VersionSnapshotRequest request,
      boolean callerMode) {
    final Urn versionSetUrn =
        live.headProperties() != null
            ? live.headProperties().getVersionSet()
            : VersionSnapshotSupport.versionSetUrnFor(liveUrn);
    // The naming rule stored on the set wins over the current policy, so old snapshots stay
    // resolvable after a policy change.
    final String urnKeyField =
        live.set() != null && live.set().hasUrnKeyField()
            ? live.set().getUrnKeyField()
            : rule.urnKeyField();
    // expectedLatest is checked against the latest snapshot (as resolve reports it), but the new
    // snapshot must sort above whatever member is latest, regular or not, to supersede it.
    final Snapshot member = support.latestMember(primary, liveUrn, live.set());
    final Snapshot latest = VersionSnapshotSupport.snapshotOnly(member);
    final String latestSortId = member == null ? null : member.properties().getSortId();
    // With expectedLatest, the write re-checks that the set's latest is still the one read here.
    final Urn checkedLatest;
    if (request.expectedLatest() == null) {
      checkedLatest = null;
    } else if (live.set() == null || !live.set().hasLatest()) {
      checkedLatest = liveUrn;
    } else {
      checkedLatest = live.set().getLatest();
    }
    if (callerMode) {
      return new Target(
          true,
          versionSetUrn,
          urnKeyField,
          latest,
          latestSortId,
          request.label(),
          request.sortId(),
          VersionSnapshotSupport.snapshotUrnFor(liveUrn, spec, urnKeyField, request.label()),
          UUID.randomUUID().toString(),
          checkedLatest);
    }
    final String label = nextServerLabel(primary, liveUrn, spec, urnKeyField, live.set(), latest);
    final long labelNumber = Long.parseLong(label);
    if (labelNumber > AlphanumericSortIdGenerator.MAX_NUMBER) {
      throw new VersionSnapshotException(
          Code.LABEL_EXISTS, "Server label " + label + " is past the largest sortId");
    }
    // Label N's id (base-26 of N) unless that is not above every member of the set (hidden,
    // soft-deleted and regular ones included, as the index and the primary store show them) and
    // the stored latest (which the index may not show yet). In a pure snapshot set the label's id
    // is already the highest, so ~N keeps sorting at base-26 of N. A latest sortId not in the
    // generated form is not raised past; checkAgainstLatest refuses the create if it sorts above.
    final String fromLabel = AlphanumericSortIdGenerator.fromNumber(labelNumber);
    final String aboveLatest =
        AlphanumericSortIdGenerator.increment(
            AlphanumericSortIdGenerator.isGenerated(latestSortId)
                ? latestSortId
                : INITIAL_VERSION_SORT_ID);
    final String aboveMembers =
        VersioningSideEffectSupport.highestSortId(
                primary, versionSetUrn, liveUrn.getEntityType(), primary.getRetrieverContext())
            .map(AlphanumericSortIdGenerator::increment)
            .orElse(INITIAL_VERSION_SORT_ID);
    final String sortId =
        Stream.of(fromLabel, aboveLatest, aboveMembers)
            .max(Comparator.naturalOrder())
            .orElseThrow();
    return new Target(
        false,
        versionSetUrn,
        urnKeyField,
        latest,
        latestSortId,
        label,
        sortId,
        VersionSnapshotSupport.snapshotUrnFor(liveUrn, spec, urnKeyField, label),
        UUID.randomUUID().toString(),
        checkedLatest);
  }

  /**
   * The next server label: above the set's high-water mark and the latest label. A label whose URN
   * is taken (squatted, or left by a hard delete) is skipped, not reused.
   */
  @Nonnull
  private String nextServerLabel(
      @Nonnull OperationContext primary,
      @Nonnull Urn liveUrn,
      @Nonnull EntitySpec spec,
      @Nonnull String urnKeyField,
      @Nullable VersionSetProperties set,
      @Nullable Snapshot latest) {
    long next = 1;
    if (set != null && set.hasLastServerLabel()) {
      next = set.getLastServerLabel() + 1;
    }
    final Long latestNumber =
        latest == null ? null : VersioningSideEffectSupport.serverLabel(latest.properties());
    if (latestNumber != null) {
      next = Math.max(next, latestNumber + 1);
    }
    for (int skips = 0;
        exists(
            primary,
            VersionSnapshotSupport.snapshotUrnFor(liveUrn, spec, urnKeyField, Long.toString(next)));
        skips++) {
      if (skips >= MAX_LABEL_SKIPS) {
        throw new VersionSnapshotException(
            Code.LABEL_EXISTS,
            "Could not find a free server label after " + MAX_LABEL_SKIPS + " tries");
      }
      next++;
    }
    return Long.toString(next);
  }

  /**
   * Optimistic checks: expectedLatest against the set's latest snapshot, and sortId order against
   * the set's latest member.
   */
  private static void checkAgainstLatest(@Nonnull Target target, @Nullable String expectedLatest) {
    final Snapshot latest = target.latest();
    if (expectedLatest != null) {
      final String latestLabel =
          latest == null
              ? VersionSnapshotMarker.HEAD_LABEL
              : latest.properties().getVersion().getVersionTag();
      // HEAD and latest are matched in any case, as resolveVersion does.
      if (!expectedLatest.equals(latestLabel)
          && !(latest == null
              && VersionSnapshotMarker.HEAD_LABEL.equalsIgnoreCase(expectedLatest))) {
        throw new VersionSnapshotException(
            Code.STALE_LATEST,
            String.format("expected latest %s but it is %s", expectedLatest, latestLabel));
      }
    }
    final String floor =
        target.latestSortId() != null
            ? target.latestSortId()
            : (target.callerMode() ? CALLER_MODE_HEAD_SORT_ID : INITIAL_VERSION_SORT_ID);
    if (target.sortId().compareTo(floor) <= 0) {
      throw new VersionSnapshotException(
          Code.SORT_ID_NOT_ABOVE_LATEST,
          String.format("sortId %s must sort above %s", target.sortId(), floor));
    }
  }

  /**
   * Reads HEAD, checks it can be snapshotted as it is, and builds the proposals. The reads stay
   * local to this method, so a large HEAD isn't held twice while the proposals are written.
   */
  @Nonnull
  private Prepared prepare(
      @Nonnull OperationContext primary,
      @Nonnull Urn liveUrn,
      @Nonnull EntitySpec spec,
      @Nonnull SnapshotRule rule,
      @Nonnull LiveState live,
      @Nonnull Target target,
      @Nonnull VersionSnapshotRequest request,
      @Nonnull AuditStamp userStamp,
      @Nonnull WritePermits permits) {
    // Column copies are exempt, as core exempts schemaField URNs: their search ids are hashed.
    checkUrnLength(target.snapshotUrn());
    final HeadCopy head = readHead(primary, liveUrn, spec, rule, permits);
    checkUnmodifiedSince(liveUrn, head, request.ifUnmodifiedSince());
    final ReferencePinner.Plan plan = planReferences(primary, liveUrn, spec, target, head);
    final Set<PinnedReference> pins = new LinkedHashSet<>();
    final SnapshotWrites writes = new SnapshotWrites(liveUrn, limits.maxAspects());
    if (live.set() == null) {
      // First snapshot: HEAD gets its own versionProperties; the versioning side effects create
      // the set from the snapshot's and record HEAD, the naming rule and the label counter on it.
      writes.add(headMcp(liveUrn, target, userStamp));
    }
    writes.add(keyMcp(target.snapshotUrn(), spec, liveUrn));
    final AuditStamp sourceChanged =
        newer(
            copyAspects(target.snapshotUrn(), spec, head.entity(), liveUrn, plan, writes, pins),
            copyColumns(target.snapshotUrn(), head.columns(), liveUrn, plan, writes, pins));
    writes.add(snapshotVersionPropertiesMcp(target, liveUrn, userStamp, sourceChanged));
    return new Prepared(writes, List.copyOf(head.columns().keySet()), pins);
  }

  /**
   * HEAD's copied aspects, then its columns. Write permits for an estimate of the create's rows are
   * reserved between the two, so a create waiting in the queue holds HEAD's own aspects but none of
   * its columns or proposals. The two reads were never one consistent read, and the wait widens the
   * gap between them (up to the queue timeout): a write in that gap can leave the snapshot with
   * HEAD's aspects from before it and column aspects from after it. {@code ifUnmodifiedSince} sees
   * only HEAD's aspects, so it doesn't catch that.
   */
  @Nonnull
  private HeadCopy readHead(
      @Nonnull OperationContext primary,
      @Nonnull Urn liveUrn,
      @Nonnull EntitySpec spec,
      @Nonnull SnapshotRule rule,
      @Nonnull WritePermits permits) {
    final EntityResponse entity;
    try {
      entity =
          entityService.getEntityV2(
              primary,
              liveUrn.getEntityType(),
              liveUrn,
              copiedAspectNames(spec, rule.excludedAspects()),
              false);
    } catch (URISyntaxException e) {
      throw new IllegalStateException(e);
    }
    if (entity == null) {
      throw new VersionSnapshotException(Code.NOT_FOUND, liveUrn + " does not exist");
    }
    final int entityRows = FIXED_ROWS + entity.getAspects().size();
    if (!rule.copiesColumns()) {
      permits.reserve(Math.min(entityRows, limits.maxAspects()));
      return new HeadCopy(entity, Set.of(), Map.of());
    }
    final Set<Urn> named = SnapshotColumns.namedBy(liveUrn, entity);
    final Set<String> columnAspects =
        copiedAspectNames(SnapshotColumns.spec(support), rule.columnExcludedAspects());
    // Named columns past maxColumns aren't counted: a create copying that many is refused.
    final long columnRows =
        (long) Math.min(named.size(), limits.maxColumns()) * ESTIMATED_ROWS_PER_COLUMN;
    permits.reserve((int) Math.min(entityRows + columnRows, limits.maxAspects()));
    final Map<Urn, EntityResponse> columns =
        SnapshotColumns.read(entityService, primary, named, columnAspects, limits.maxColumns());
    if (columns.size() > limits.maxColumns()) {
      throw new VersionSnapshotException(
          Code.SNAPSHOT_TOO_LARGE,
          String.format(
              "%s has more than %d columns with metadata to copy", liveUrn, limits.maxColumns()));
    }
    return new HeadCopy(entity, named, columns);
  }

  /**
   * Refuses the create when HEAD changed after {@code ifUnmodifiedSince}. A best-effort staleness
   * check, not a transactional one: an aspect's created time is stamped when its write starts, not
   * when it commits. The framework's If-Unmodified-Since can't replace it, because it guards only
   * the one aspect row being written, and the create writes no row of HEAD's content.
   */
  private static void checkUnmodifiedSince(
      @Nonnull Urn liveUrn, @Nonnull HeadCopy head, @Nullable Long ifUnmodifiedSince) {
    if (ifUnmodifiedSince == null) {
      return;
    }
    final long newest =
        Stream.concat(Stream.of(head.entity()), head.columns().values().stream())
            .flatMap(r -> r.getAspects().values().stream())
            .filter(EnvelopedAspect::hasCreated)
            .mapToLong(a -> a.getCreated().getTime())
            .max()
            .orElse(Long.MIN_VALUE);
    if (newest > ifUnmodifiedSince) {
      throw new VersionSnapshotException(
          Code.HEAD_MODIFIED,
          String.format("%s was modified at %d, after %d", liveUrn, newest, ifUnmodifiedSince));
    }
  }

  private static void checkUrnLength(@Nonnull Urn urn) {
    final int length = URLEncoder.encode(urn.toString(), StandardCharsets.UTF_8).length();
    if (length > MAX_URN_BYTES) {
      throw new VersionSnapshotException(
          Code.URN_TOO_LONG,
          String.format(
              "%s would be %d bytes URL-encoded; the limit is %d", urn, length, MAX_URN_BYTES));
    }
  }

  /**
   * Drops values of soft-deleted structured properties from the copies, then collects every URN the
   * copies reference and plans the rewrites in one batched read.
   */
  @Nonnull
  private ReferencePinner.Plan planReferences(
      @Nonnull OperationContext primary,
      @Nonnull Urn liveUrn,
      @Nonnull EntitySpec spec,
      @Nonnull Target target,
      @Nonnull HeadCopy head) {
    final List<EntityResponse> copied = new ArrayList<>();
    copied.add(head.entity());
    copied.addAll(head.columns().values());
    final Set<String> urnValuedProperties =
        StructuredPropertyReferences.dropRemovedAndFindUrnValued(primary, copied);
    final Set<String> referenced = new HashSet<>();
    collectReferences(spec, head.entity(), urnValuedProperties, referenced);
    final EntitySpec columnSpec = SnapshotColumns.spec(support);
    head.columns()
        .values()
        .forEach(column -> collectReferences(columnSpec, column, urnValuedProperties, referenced));
    return ReferencePinner.plan(
        primary,
        liveUrn,
        target.snapshotUrn(),
        head.namedColumns(),
        urnValuedProperties,
        referenced);
  }

  private static void collectReferences(
      @Nonnull EntitySpec spec,
      @Nonnull EntityResponse response,
      @Nonnull Set<String> urnValuedProperties,
      @Nonnull Set<String> out) {
    for (Map.Entry<String, EnvelopedAspect> entry : response.getAspects().entrySet()) {
      if (!entry.getKey().equals(spec.getKeyAspectName())) {
        final DataSchema schema = spec.getAspectSpec(entry.getKey()).getPegasusSchema();
        UrnReferenceRewriter.collect(
            entry.getValue().getValue().data(), schema, urnValuedProperties, out);
      }
    }
  }

  /**
   * Copies one entity's aspects (HEAD's, or a column's) to {@code targetUrn}, pinning references.
   *
   * @return the newest created stamp among the copied aspects, or null when none has one
   */
  @Nullable
  private static AuditStamp copyAspects(
      @Nonnull Urn targetUrn,
      @Nonnull EntitySpec spec,
      @Nonnull EntityResponse source,
      @Nonnull Urn liveUrn,
      @Nonnull ReferencePinner.Plan plan,
      @Nonnull SnapshotWrites writes,
      @Nonnull Set<PinnedReference> pins) {
    AuditStamp newest = null;
    for (Map.Entry<String, EnvelopedAspect> entry : source.getAspects().entrySet()) {
      final String aspectName = entry.getKey();
      if (aspectName.equals(spec.getKeyAspectName())) {
        continue;
      }
      final DataSchema schema = spec.getAspectSpec(aspectName).getPegasusSchema();
      final DataMap copy = VersionSnapshotSupport.copyOf(entry.getValue().getValue().data());
      pins.addAll(ReferencePinner.report(aspectName, copy, schema, liveUrn, plan));
      UrnReferenceRewriter.rewrite(copy, schema, plan.urnValuedProperties(), plan.rewrites());
      writes.add(snapshotMcp(targetUrn, aspectName, copy, ChangeType.UPSERT));
      newest = newer(newest, entry.getValue().getCreated());
    }
    return newest;
  }

  @Nullable
  private static AuditStamp newer(@Nullable AuditStamp a, @Nullable AuditStamp b) {
    if (a == null) {
      return b;
    }
    return b != null && b.getTime() > a.getTime() ? b : a;
  }

  /**
   * Column copies: a key naming the live column, the copied aspects, and the snapshot flags.
   *
   * @return the newest created stamp among the copied column aspects, or null when none has one
   */
  @Nullable
  private AuditStamp copyColumns(
      @Nonnull Urn snapshotUrn,
      @Nonnull Map<Urn, EntityResponse> columns,
      @Nonnull Urn liveUrn,
      @Nonnull ReferencePinner.Plan plan,
      @Nonnull SnapshotWrites writes,
      @Nonnull Set<PinnedReference> pins) {
    final EntitySpec columnSpec = SnapshotColumns.spec(support);
    AuditStamp newest = null;
    for (Map.Entry<Urn, EntityResponse> column : columns.entrySet()) {
      final Urn copyUrn = SnapshotColumns.copyUrn(snapshotUrn, column.getKey());
      writes.add(keyMcp(copyUrn, columnSpec, column.getKey()));
      newest =
          newer(
              newest,
              copyAspects(copyUrn, columnSpec, column.getValue(), liveUrn, plan, writes, pins));
      writes.add(
          snapshotMcp(
              copyUrn,
              SNAPSHOT_PROPERTIES_ASPECT_NAME,
              SnapshotColumns.flags(column.getKey()).data(),
              ChangeType.UPSERT));
    }
    return newest;
  }

  /**
   * Copyable, non-key aspects: everything but the deny list and timeseries.
   *
   * @param spec the entity type
   * @param excluded the type's deny list
   */
  @Nonnull
  private static Set<String> copiedAspectNames(
      @Nonnull EntitySpec spec, @Nonnull Set<String> excluded) {
    return spec.getAspectSpecs().stream()
        .filter(a -> !a.isTimeseries())
        .map(AspectSpec::getName)
        .filter(n -> !excluded.contains(n) && !n.equals(spec.getKeyAspectName()))
        .collect(Collectors.toSet());
  }

  /**
   * Writes the proposals as one batch (the caller holds write permits for them, see {@link
   * WritePermits}) and turns a failure into the right outcome (see {@link #recoverFromFailure}).
   */
  @Nonnull
  private VersionSnapshotResult ingest(
      @Nonnull OperationContext userContext,
      @Nonnull OperationContext primary,
      @Nonnull Urn liveUrn,
      @Nonnull Target target,
      @Nonnull Prepared prepared,
      @Nonnull AuditStamp userStamp,
      long start) {
    final List<MetadataChangeProposal> proposals = prepared.writes().proposals();
    final AuditStamp writeStamp =
        new AuditStamp()
            .setActor(userStamp.getActor())
            .setTime(userStamp.getTime())
            .setImpersonator(support.system().getActorContext().getActorUrn());
    final OperationContext writeContext =
        VersionSnapshotWriters.markExempt(
            writeContext(userContext), VersionSnapshotWriters.CREATE_SNAPSHOT_WRITER);
    try {
      final AspectsBatchImpl batch =
          AspectsBatchImpl.builder()
              .mcps(proposals, writeStamp, writeContext.getRetrieverContext())
              .build(writeContext);
      final int written = entityService.ingestProposal(writeContext, batch, false).size();
      log.info(
          "[snapshot] {} -> {}: {} proposals ({} columns), {} results in {} ms",
          liveUrn,
          target.snapshotUrn(),
          proposals.size(),
          prepared.liveColumns().size(),
          written,
          (System.nanoTime() - start) / 1_000_000);
    } catch (RuntimeException e) {
      log.warn(
          "[snapshot] {} failed after {} ms with {} proposals: {}",
          target.snapshotUrn(),
          (System.nanoTime() - start) / 1_000_000,
          proposals.size(),
          e.toString());
      return recoverFromFailure(e, primary, liveUrn, target, prepared);
    }
    return created(liveUrn, target, prepared);
  }

  /**
   * Waits in the queue for one permit per row; fails with the retryable CREATE_LIMIT_REACHED when
   * the wait passes the configured timeout.
   */
  private void acquireWritePermits(int rows) {
    try {
      if (!writePermits.tryAcquire(rows, limits.writeQueueTimeoutMillis(), TimeUnit.MILLISECONDS)) {
        throw new VersionSnapshotException(
            Code.CREATE_LIMIT_REACHED,
            "Too many version snapshot rows are being written on this server; retry shortly");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new VersionSnapshotException(
          Code.CREATE_LIMIT_REACHED, "Interrupted while waiting to write a snapshot");
    }
  }

  /**
   * The outcome of a create whose write threw:
   *
   * <ul>
   *   <li>the snapshot exists and this call wrote it: the batch committed and a later step (the MCL
   *       produce, a post-commit side effect) failed, so the create succeeded;
   *   <li>the snapshot exists but another call wrote it: this call lost the create-only race, so a
   *       caller-labelled create returns the winner and a server-labelled one is STALE_LATEST;
   *   <li>the set row moved under this create (the compare-and-set precondition failed):
   *       STALE_LATEST;
   *   <li>anything else is rethrown.
   * </ul>
   */
  @Nonnull
  private VersionSnapshotResult recoverFromFailure(
      @Nonnull RuntimeException e,
      @Nonnull OperationContext primary,
      @Nonnull Urn liveUrn,
      @Nonnull Target target,
      @Nonnull Prepared prepared) {
    if (exists(primary, target.snapshotUrn())) {
      if (writtenByThisCall(primary, target)) {
        return created(liveUrn, target, prepared);
      }
      if (target.callerMode()) {
        return existing(primary, target);
      }
      throw new VersionSnapshotException(
          Code.STALE_LATEST, "another snapshot was created concurrently as " + target.label());
    }
    if (e instanceof ValidationException validation
        && validation.getValidationExceptionCollection() != null
        && validation
            .getValidationExceptionCollection()
            .getSubTypes()
            .contains(ValidationSubType.PRECONDITION)) {
      throw new VersionSnapshotException(
          Code.STALE_LATEST, "the version set changed while the snapshot was being created");
    }
    throw e;
  }

  /**
   * True when the snapshot at the target URN is the one this call wrote: its versionProperties row
   * carries this call's request id. Actor and time alone can't tell two creates by the same user in
   * the same millisecond apart.
   */
  private static boolean writtenByThisCall(
      @Nonnull OperationContext primary, @Nonnull Target target) {
    final SystemAspect row =
        primary
            .getAspectRetriever()
            .getLatestSystemAspects(
                primary, Map.of(target.snapshotUrn(), Set.of(VERSION_PROPERTIES_ASPECT_NAME)))
            .getOrDefault(target.snapshotUrn(), Map.of())
            .get(VERSION_PROPERTIES_ASPECT_NAME);
    final SystemMetadata systemMetadata = row == null ? null : row.getSystemMetadata();
    return systemMetadata != null
        && systemMetadata.hasProperties()
        && target.requestId().equals(systemMetadata.getProperties().get(REQUEST_ID_KEY));
  }

  private static boolean exists(@Nonnull OperationContext primary, @Nonnull Urn urn) {
    return Boolean.TRUE.equals(
        primary.getAspectRetriever().entityExists(primary, Set.of(urn)).get(urn));
  }

  @Nonnull
  private static VersionSnapshotResult created(
      @Nonnull Urn liveUrn, @Nonnull Target target, @Nonnull Prepared prepared) {
    VersionSnapshotMarkers.remember(target.snapshotUrn(), liveUrn);
    for (Urn liveColumn : prepared.liveColumns()) {
      VersionSnapshotMarkers.remember(
          SnapshotColumns.copyUrn(target.snapshotUrn(), liveColumn), liveColumn);
    }
    return new VersionSnapshotResult(
        target.snapshotUrn(),
        target.label(),
        target.versionSetUrn(),
        false,
        new ArrayList<>(prepared.pins()));
  }

  /** The snapshot already at the target URN, when it is this set's snapshot with that label. */
  @Nonnull
  private VersionSnapshotResult existing(
      @Nonnull OperationContext primary, @Nonnull Target target) {
    final Urn snapshotUrn = target.snapshotUrn();
    final VersionProperties vp = support.versionProperties(primary, snapshotUrn);
    if (vp == null
        || !target.versionSetUrn().equals(vp.getVersionSet())
        || !target.label().equals(vp.getVersion().getVersionTag())
        || !VersioningSideEffectSupport.isSnapshot(vp)) {
      throw new VersionSnapshotException(
          Code.LABEL_EXISTS, snapshotUrn + " exists and is not snapshot " + target.label());
    }
    if (!target.sortId().equals(vp.getSortId())) {
      throw new VersionSnapshotException(
          Code.LABEL_EXISTS,
          String.format(
              "%s already exists with sortId %s, not %s",
              snapshotUrn, vp.getSortId(), target.sortId()));
    }
    return new VersionSnapshotResult(
        snapshotUrn, target.label(), target.versionSetUrn(), true, List.of());
  }

  /**
   * System authentication (only the server may write the snapshot marker) with the caller's request
   * context. The request context matters: without one, EntityServiceImpl treats a pre-commit
   * validation failure the way a Kafka consumer does, dropping only the failed items and committing
   * the rest of the batch. A snapshot must be all or nothing.
   */
  @Nonnull
  private OperationContext writeContext(@Nonnull OperationContext userContext) {
    return support.primary().toBuilder()
        .requestContext(userContext.getRequestContext())
        .build(support.system().getSessionActorContext(), false);
  }

  // ---------------------------------------------------------------------------------------------
  // Proposals
  // ---------------------------------------------------------------------------------------------

  /**
   * HEAD's versionProperties: label HEAD, the lowest sortId, no isLatest. Written create-only (a
   * first snapshot is the only caller, and HEAD has none yet), so two racing first snapshots can't
   * both label it.
   */
  @Nonnull
  private static MetadataChangeProposal headMcp(
      @Nonnull Urn liveUrn, @Nonnull Target target, @Nonnull AuditStamp userStamp) {
    final VersionProperties head =
        new VersionProperties()
            .setVersionSet(target.versionSetUrn())
            .setVersion(versionTag(VersionSnapshotMarker.HEAD_LABEL, userStamp))
            .setSortId(target.callerMode() ? CALLER_MODE_HEAD_SORT_ID : INITIAL_VERSION_SORT_ID)
            .setVersioningScheme(scheme(target.callerMode()))
            .setMetadataCreatedTimestamp(userStamp);
    final MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(liveUrn);
    mcp.setEntityType(liveUrn.getEntityType());
    mcp.setAspectName(VERSION_PROPERTIES_ASPECT_NAME);
    mcp.setAspect(GenericRecordUtils.serializeAspect(head));
    mcp.setChangeType(ChangeType.UPSERT);
    mcp.setSystemMetadata(createDefaultSystemMetadata());
    mcp.setHeaders(createOnly());
    return mcp;
  }

  /**
   * The key row of a snapshot or a column copy, written with CREATE_ENTITY. It also names its HEAD
   * (for a column copy, HEAD's column).
   */
  @Nonnull
  private static MetadataChangeProposal keyMcp(
      @Nonnull Urn urn, @Nonnull EntitySpec spec, @Nonnull Urn headUrn) {
    final RecordTemplate key = EntityKeyUtils.convertUrnToEntityKey(urn, spec.getKeyAspectSpec());
    final MetadataChangeProposal mcp =
        snapshotMcp(urn, spec.getKeyAspectName(), key.data(), ChangeType.CREATE_ENTITY);
    addSystemMetadataProperty(mcp, VersionSnapshotMarker.HEAD_KEY, headUrn.toString());
    return mcp;
  }

  /**
   * The snapshot's versionProperties. Create-only, and it carries the naming hint and HEAD that the
   * side effect stores on a new set. HEAD travels on this item because the side effects run per
   * item on some write paths and can't rely on HEAD's own item being in view.
   */
  @Nonnull
  private static MetadataChangeProposal snapshotVersionPropertiesMcp(
      @Nonnull Target target,
      @Nonnull Urn liveUrn,
      @Nonnull AuditStamp userStamp,
      @Nullable AuditStamp sourceChanged) {
    final VersionProperties properties =
        new VersionProperties()
            .setVersionSet(target.versionSetUrn())
            .setVersion(versionTag(target.label(), userStamp))
            .setSortId(target.sortId())
            .setVersioningScheme(scheme(target.callerMode()))
            .setIsSnapshot(true)
            .setMetadataCreatedTimestamp(userStamp);
    if (sourceChanged != null) {
      properties.setSourceCreatedTimestamp(sourceChanged);
    }
    final MetadataChangeProposal mcp =
        snapshotMcp(
            target.snapshotUrn(),
            VERSION_PROPERTIES_ASPECT_NAME,
            properties.data(),
            ChangeType.UPSERT);
    mcp.setHeaders(createOnly());
    addSystemMetadataProperty(mcp, VersionSnapshotMarker.NAMING_HINT_KEY, target.urnKeyField());
    addSystemMetadataProperty(mcp, VersionSnapshotMarker.HEAD_KEY, liveUrn.toString());
    addSystemMetadataProperty(mcp, REQUEST_ID_KEY, target.requestId());
    if (target.checkedLatest() != null) {
      addSystemMetadataProperty(
          mcp, VersionSnapshotMarker.EXPECTED_LATEST_KEY, target.checkedLatest().toString());
    }
    return mcp;
  }

  /**
   * A row of the snapshot (or of a column copy): fresh system metadata (never HEAD's runId, so an
   * ingestion rollback can't reach it) plus the marker.
   */
  @Nonnull
  private static MetadataChangeProposal snapshotMcp(
      @Nonnull Urn urn,
      @Nonnull String aspectName,
      @Nonnull DataMap data,
      @Nonnull ChangeType changeType) {
    final MetadataChangeProposal mcp = new MetadataChangeProposal();
    mcp.setEntityUrn(urn);
    mcp.setEntityType(urn.getEntityType());
    mcp.setAspectName(aspectName);
    mcp.setAspect(GenericRecordUtils.serializeAspect(new Aspect(data)));
    mcp.setChangeType(changeType);
    mcp.setSystemMetadata(VersionSnapshotMarker.mark(createDefaultSystemMetadata(), urn));
    return mcp;
  }

  private static void addSystemMetadataProperty(
      @Nonnull MetadataChangeProposal mcp, @Nonnull String key, @Nonnull String value) {
    final SystemMetadata systemMetadata = mcp.getSystemMetadata();
    final StringMap properties = new StringMap(systemMetadata.getProperties());
    properties.put(key, value);
    systemMetadata.setProperties(properties);
  }

  @Nonnull
  private static StringMap createOnly() {
    final StringMap headers = new StringMap();
    headers.put(HTTP_HEADER_IF_VERSION_MATCH, UNVERSIONED_ASPECT_VERSION);
    return headers;
  }

  @Nonnull
  private static VersioningScheme scheme(boolean callerMode) {
    return callerMode
        ? VersioningScheme.LEXICOGRAPHIC_STRING
        : VersioningScheme.ALPHANUMERIC_GENERATED_BY_DATAHUB;
  }

  @Nonnull
  private static VersionTag versionTag(@Nonnull String label, @Nonnull AuditStamp stamp) {
    return new VersionTag()
        .setVersionTag(label)
        .setMetadataAttribution(
            new MetadataAttribution().setActor(stamp.getActor()).setTime(stamp.getTime()));
  }

  /**
   * The write permits one create holds, released when it ends. Reserved from an estimate before
   * HEAD's columns are read, then trimmed to the rows actually written. A create that writes more
   * rows than it reserved doesn't wait for more, since waiting while holding permits can stall
   * creates against each other; the pod limit is approximate by that much. Typical columns write
   * fewer than the estimate; in the worst case, columns carrying nearly every copyable aspect, a
   * pod can write about 4x its limit.
   */
  private final class WritePermits implements AutoCloseable {
    private int held;

    private void reserve(int rows) {
      acquireWritePermits(rows);
      held += rows;
    }

    /** Releases the permits reserved beyond {@code rows}; never acquires more. */
    private void trimTo(int rows) {
      if (rows < held) {
        writePermits.release(held - rows);
        held = rows;
      }
    }

    @Override
    public void close() {
      writePermits.release(held);
      held = 0;
    }
  }

  /**
   * The snapshot's proposals. Refuses with SNAPSHOT_TOO_LARGE as soon as the rows pass the cap, so
   * an oversized HEAD is refused before all of it is copied.
   */
  private static final class SnapshotWrites {
    private final Urn liveUrn;
    private final int maxAspects;
    private final List<MetadataChangeProposal> proposals = new ArrayList<>();

    private SnapshotWrites(@Nonnull Urn liveUrn, int maxAspects) {
      this.liveUrn = liveUrn;
      this.maxAspects = maxAspects;
    }

    private void add(@Nonnull MetadataChangeProposal mcp) {
      if (proposals.size() >= maxAspects) {
        throw new VersionSnapshotException(
            Code.SNAPSHOT_TOO_LARGE,
            String.format(
                "%s would write more than %d aspect rows, the most a snapshot can write",
                liveUrn, maxAspects));
      }
      proposals.add(mcp);
    }

    @Nonnull
    private List<MetadataChangeProposal> proposals() {
      return proposals;
    }
  }
}
