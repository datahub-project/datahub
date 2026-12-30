package com.linkedin.metadata.entity.ebean.batch;

import com.datahub.context.OperationFingerprint;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.batch.AspectsBatch;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.hooks.AspectMigrationMutatorChain;
import com.linkedin.metadata.aspect.plugins.hooks.MutationHook;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.plugins.validation.ValidationSubType;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.utils.SystemMetadataUtils;
import com.linkedin.mxe.MetadataChangeProposal;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Builder;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

@Slf4j
@Builder(toBuilder = true)
public class AspectsBatchImpl implements AspectsBatch {

  @Nonnull private final Collection<? extends BatchItem> items;
  @Nonnull private final Collection<? extends BatchItem> nonRepeatedItems;
  @Getter @Nonnull private final RetrieverContext retrieverContext;

  // Bounds one rejection's reason in an API response, in case an exception quotes a large value.
  private static final int MAX_REJECTION_REASON_LENGTH = 512;
  // Bounds the rejections named in an error message or log line.
  private static final int MAX_DESCRIBED_REJECTIONS = 10;
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  /**
   * Proposals left out of the batch, each with its error. Filled by the {@code mcps} builders and
   * {@link AspectsBatchImplBuilder#buildSkippingRejected}.
   */
  @Nullable private final List<Pair<MetadataChangeProposal, Exception>> rejectedProposals;

  private final boolean failsOnRejection;

  @Override
  public boolean failsOnRejection() {
    return failsOnRejection;
  }

  @Nonnull
  public List<Pair<MetadataChangeProposal, Exception>> getRejectedProposals() {
    return rejectedProposals == null ? List.of() : rejectedProposals;
  }

  /** The first rejected proposals and their errors, for an error message or a log line. */
  @Nonnull
  public String describeRejectedProposals() {
    List<Pair<MetadataChangeProposal, Exception>> rejected = getRejectedProposals();
    String described =
        rejected.stream()
            .limit(MAX_DESCRIBED_REJECTIONS)
            .map(
                r ->
                    String.format(
                        "%s %s: %s",
                        r.getFirst().getEntityUrn(),
                        r.getFirst().getAspectName(),
                        StringUtils.abbreviate(
                            r.getSecond().getMessage(), MAX_REJECTION_REASON_LENGTH)))
            .collect(Collectors.joining("; "));
    return rejected.size() > MAX_DESCRIBED_REJECTIONS
        ? String.format("%s; and %d more", described, rejected.size() - MAX_DESCRIBED_REJECTIONS)
        : described;
  }

  /**
   * Every rejected proposal, as a JSON list of {@code {"urn", "aspectName", "reason"}}, for an API
   * response that clients parse to match each one to the proposal they sent. None is left out; the
   * batch is bounded by the request, so this is too.
   */
  @Nonnull
  public String rejectedProposalsJson() {
    ArrayNode json = OBJECT_MAPPER.createArrayNode();
    for (Pair<MetadataChangeProposal, Exception> r : getRejectedProposals()) {
      json.addObject()
          .put("urn", Objects.toString(r.getFirst().getEntityUrn(), null))
          .put("aspectName", r.getFirst().getAspectName())
          .put(
              "reason",
              StringUtils.abbreviate(r.getSecond().getMessage(), MAX_REJECTION_REASON_LENGTH));
    }
    return json.toString();
  }

  /**
   * For an API: fails the request when every proposal was rejected, instead of reporting a write
   * that did not happen. A batch that keeps some proposals is written without the rejected ones.
   */
  public AspectsBatchImpl throwIfAllRejected() {
    if (nonRepeatedItems.isEmpty() && !getRejectedProposals().isEmpty()) {
      throw new IllegalArgumentException(
          Constants.ALL_PROPOSALS_REJECTED_MESSAGE + ": " + describeRejectedProposals());
    }
    return this;
  }

  @Override
  @Nonnull
  public Collection<? extends BatchItem> getItems() {
    return nonRepeatedItems;
  }

  @Override
  public Collection<? extends BatchItem> getInitialItems() {
    return items;
  }

  /**
   * The stored value a patch applies to, run through the migration mutators if it predates the
   * aspect's current schema version. The write-intent load skips read hooks, so without this a
   * patch would be applied to the raw old shape and then labelled with the current version. {@code
   * latest} itself stays raw: hooks compare the write against what is really stored.
   */
  @Nullable
  private AspectMigrationMutatorChain.Upgrade upgradePatchBase(@Nullable SystemAspect latest) {
    if (latest == null || latest.getRecordTemplate() == null || latest.getAspectSpec() == null) {
      return null;
    }
    return retrieverContext.getAspectRetriever().getEntityRegistry().getAllMutationHooks().stream()
        .filter(AspectMigrationMutatorChain.class::isInstance)
        .map(AspectMigrationMutatorChain.class::cast)
        .findFirst()
        .map(
            chain ->
                chain.upgrade(
                    latest.getAspectName(),
                    latest.getRecordTemplate(),
                    latest.getSystemMetadata(),
                    latest.getAspectSpec().getSchemaVersion(),
                    retrieverContext))
        .orElse(null);
  }

  /**
   * Keeps a lower explicit label from sending the already-upgraded value through migration again.
   */
  private static void raiseSchemaVersion(@Nullable SystemMetadata systemMetadata, long version) {
    if (systemMetadata != null
        && (!systemMetadata.hasSchemaVersion() || systemMetadata.getSchemaVersion() < version)) {
      systemMetadata.setSchemaVersion(version);
    }
  }

  /**
   * Convert patches to upserts, apply hooks at the aspect and batch level.
   *
   * <p>Filter CREATE if not exists
   *
   * @param latestAspects latest version in the database
   * @return The new urn/aspectnames and the uniform upserts, possibly expanded/mutated by the
   *     various hooks
   */
  @Override
  public Pair<Map<String, Set<String>>, List<ChangeMCP>> toUpsertBatchItems(
      @Nonnull OperationFingerprint operationContext,
      Map<String, Map<String, SystemAspect>> latestAspects,
      Map<String, Map<String, Long>> nextVersions,
      BiFunction<ChangeMCP, SystemAspect, SystemAspect> databaseUpsert) {
    return toUpsertBatchItems(operationContext, latestAspects, nextVersions, databaseUpsert, null);
  }

  @Override
  public Pair<Map<String, Set<String>>, List<ChangeMCP>> toUpsertBatchItems(
      @Nonnull OperationFingerprint operationContext,
      Map<String, Map<String, SystemAspect>> latestAspects,
      Map<String, Map<String, Long>> nextVersions,
      BiFunction<ChangeMCP, SystemAspect, SystemAspect> databaseUpsert,
      @Nullable BiConsumer<ChangeMCP, ChangeMCP> provenanceSink) {

    // Process proposals to change items
    Stream<? extends BatchItem> mutatedProposalsStream =
        proposedItemsToChangeItemStream(
            operationContext,
            items.stream()
                .filter(item -> item instanceof ProposedItem)
                .map(item -> (MCPItem) item)
                .collect(Collectors.toList()));

    // Regular change items
    Stream<? extends BatchItem> changeMCPStream =
        items.stream().filter(item -> !(item instanceof ProposedItem));

    final Map<Pair<Urn, String>, ChangeMCP> lastWrites = new HashMap<>();
    final Set<ChangeMCP> alreadyMutated = Collections.newSetFromMap(new IdentityHashMap<>());

    // Convert patches to upserts if needed
    LinkedList<ChangeMCP> upsertBatchItems =
        Stream.concat(mutatedProposalsStream, changeMCPStream)
            .map(
                item -> {
                  final String urnStr = item.getUrn().toString();
                  // latest is also the old aspect
                  final SystemAspect latest =
                      latestAspects.getOrDefault(urnStr, Map.of()).get(item.getAspectName());

                  if (latest == null
                      && item instanceof MCPItem
                      && ((MCPItem) item).requiresExistingAspect()) {
                    log.info(
                        "Skipped {} for {}: If-Match * and the aspect does not exist",
                        item.getAspectName(),
                        urnStr);
                    return null;
                  }

                  final Pair<Urn, String> urnAspect = Pair.of(item.getUrn(), item.getAspectName());
                  final ChangeMCP previousInBatch =
                      Optional.ofNullable(lastWrites.get(urnAspect))
                          .filter(this::mutatesBeforeNextWrite)
                          .orElse(null);
                  if (previousInBatch != null) {
                    applyWriteMutationHooks(operationContext, List.of(previousInBatch));
                    alreadyMutated.add(previousInBatch);
                  }

                  final ChangeItemImpl upsertItem;
                  if (item instanceof ChangeItemImpl) {
                    final ChangeItemImpl changeItem = (ChangeItemImpl) item;
                    upsertItem =
                        mutatesBeforeNextWrite(changeItem) ? changeItem.copy() : changeItem;
                  } else {
                    // patch to upsert
                    PatchItemImpl patchBatchItem = (PatchItemImpl) item;
                    final AspectMigrationMutatorChain.Upgrade upgrade =
                        previousInBatch == null ? upgradePatchBase(latest) : null;
                    final RecordTemplate currentValue;
                    if (previousInBatch != null) {
                      currentValue = previousInBatch.getRecordTemplate();
                    } else if (upgrade != null) {
                      currentValue = upgrade.getValue();
                    } else {
                      currentValue = latest != null ? latest.getRecordTemplate() : null;
                    }
                    upsertItem =
                        patchBatchItem.applyPatch(
                            currentValue, retrieverContext.getAspectRetriever());
                    if (upgrade != null) {
                      raiseSchemaVersion(
                          upsertItem.getSystemMetadata(), upgrade.getSchemaVersion());
                    }
                  }

                  upsertItem.setPreviousInBatch(previousInBatch);
                  lastWrites.put(urnAspect, upsertItem);
                  return AspectsBatch.incrementBatchVersion(
                      upsertItem, latestAspects, nextVersions, databaseUpsert);
                })
            .filter(Objects::nonNull)
            .collect(Collectors.toCollection(LinkedList::new));

    // Apply write hooks before side effects
    applyWriteMutationHooks(
        operationContext,
        upsertBatchItems.stream()
            .filter(item -> !alreadyMutated.contains(item))
            .collect(Collectors.toList()));

    final LinkedList<ChangeMCP> newItems = new LinkedList<>();
    if (provenanceSink == null) {
      // Whole-batch side-effect run (default, byte-identical to the legacy path).
      applyMCPSideEffects(operationContext, upsertBatchItems).forEach(newItems::add);
    } else {
      // Branch-scoped retry needs parent->child provenance, so run side effects per input item and
      // attribute each derived MCP to the item that produced it.
      //
      // CONTRACT: this is equivalent to the whole-batch run above ONLY IF every in-transaction
      // MCPSideEffect is ITEM-LOCAL — i.e. the derived MCPs it emits for an input depend only on
      // that input (plus DB/registry lookups), never on the other items in the batch. All current
      // in-transaction side effects satisfy this (VersionProperties, VersionSet, Aliases,
      // DataProductUnset, PropertyDefinitionDelete, CustomDataQualityRules each stream per-item;
      // SchemaField is a no-op in-transaction). A future non-item-local in-transaction side effect
      // would diverge here vs the whole-batch path and must not be added without revisiting this.
      for (ChangeMCP parent : upsertBatchItems) {
        applyMCPSideEffects(operationContext, List.of(parent))
            .forEach(
                child -> {
                  provenanceSink.accept(parent, child);
                  newItems.add(child);
                });
      }
    }
    upsertBatchItems.addAll(newItems);

    Map<String, Set<String>> newUrnAspectNames =
        getNewUrnAspectsMap(getUrnAspectsMap(), upsertBatchItems);

    return Pair.of(newUrnAspectNames, upsertBatchItems);
  }

  private boolean mutatesBeforeNextWrite(ChangeMCP item) {
    return retrieverContext.getAspectRetriever().getEntityRegistry().getAllMutationHooks().stream()
        .filter(MutationHook::mutatesBeforeNextWriteInBatch)
        .anyMatch(
            hook -> hook.shouldApply(item.getChangeType(), item.getUrn(), item.getAspectName()));
  }

  private Stream<? extends BatchItem> proposedItemsToChangeItemStream(
      OperationFingerprint operationFingerprint, List<MCPItem> proposedItems) {
    List<MutationHook> mutationHooks =
        retrieverContext.getAspectRetriever().getEntityRegistry().getAllMutationHooks();
    Stream<? extends BatchItem> unmutatedItems =
        proposedItems.stream()
            .filter(
                proposedItem ->
                    mutationHooks.stream()
                        .noneMatch(
                            mutationHook ->
                                mutationHook.shouldApply(
                                    proposedItem.getChangeType(),
                                    proposedItem.getUrn(),
                                    proposedItem.getAspectName())))
            .map(mcpItem -> patchDiscriminator(mcpItem, retrieverContext.getAspectRetriever()));
    List<MCPItem> mutatedItems =
        applyProposalMutationHooks(operationFingerprint, proposedItems, retrieverContext)
            .collect(Collectors.toList());
    Stream<? extends BatchItem> proposedItemsToChangeItems =
        mutatedItems.stream()
            .filter(mcpItem -> mcpItem.getMetadataChangeProposal() != null)
            // Filter on proposed items again to avoid applying builder to Patch Item side effects
            .filter(mcpItem -> mcpItem instanceof ProposedItem)
            .map(mcpItem -> patchDiscriminator(mcpItem, retrieverContext.getAspectRetriever()));
    Stream<? extends BatchItem> sideEffectItems =
        mutatedItems.stream().filter(mcpItem -> !(mcpItem instanceof ProposedItem));
    Stream<? extends BatchItem> combinedChangeItems =
        Stream.concat(proposedItemsToChangeItems, unmutatedItems);
    return Stream.concat(combinedChangeItems, sideEffectItems);
  }

  private static BatchItem patchDiscriminator(MCPItem mcpItem, AspectRetriever aspectRetriever) {
    if (ChangeType.PATCH.equals(mcpItem.getChangeType())) {
      return PatchItemImpl.builder()
          .build(
              mcpItem.getMetadataChangeProposal(),
              mcpItem.getAuditStamp(),
              aspectRetriever.getEntityRegistry());
    }
    return ChangeItemImpl.builder()
        .build(mcpItem.getMetadataChangeProposal(), mcpItem.getAuditStamp(), aspectRetriever);
  }

  public static class AspectsBatchImplBuilder {
    /**
     * Just one aspect record template
     *
     * @param data aspect data
     * @return builder
     */
    public AspectsBatchImplBuilder one(BatchItem data, RetrieverContext retrieverContext) {
      retrieverContext(retrieverContext);
      items(List.of(data));
      return this;
    }

    public AspectsBatchImplBuilder mcps(
        Collection<MetadataChangeProposal> mcps,
        AuditStamp auditStamp,
        RetrieverContext retrieverContext) {
      return mcps(mcps, auditStamp, retrieverContext, false);
    }

    public AspectsBatchImplBuilder mcps(
        Collection<MetadataChangeProposal> mcps,
        AuditStamp auditStamp,
        RetrieverContext retrieverContext,
        boolean alternateMCPValidation) {
      return mcps(mcps, auditStamp, retrieverContext, alternateMCPValidation, false);
    }

    /**
     * @param trustAttributedActor true only for system-authenticated writers (the MCE consumer),
     *     whose queued MCPs carry the original caller in {@link
     *     AttributedActorHeaders#ATTRIBUTED_ACTOR}
     */
    public AspectsBatchImplBuilder mcps(
        Collection<MetadataChangeProposal> mcps,
        AuditStamp callerAuditStamp,
        RetrieverContext retrieverContext,
        boolean alternateMCPValidation,
        boolean trustAttributedActor) {

      retrieverContext(retrieverContext);
      items(
          mcps.stream()
              .map(
                  mcp -> {
                    try {
                      return toItem(
                          mcp,
                          callerAuditStamp,
                          retrieverContext,
                          alternateMCPValidation,
                          trustAttributedActor);
                    } catch (IllegalArgumentException e) {
                      log.error("Invalid proposal, skipping and proceeding with batch: {}", mcp, e);
                      reject(mcp, e);
                      return null;
                    }
                  })
              .filter(Objects::nonNull)
              .collect(Collectors.toList()));
      return this;
    }

    /**
     * Like {@link #mcps(Collection, AuditStamp, RetrieverContext, boolean)}, for a queue consumer
     * whose batch holds unrelated proposals: a proposal that cannot be turned into an item is
     * recorded in {@link AspectsBatchImpl#getRejectedProposals()}, instead of being dropped or
     * failing every proposal of the batch.
     *
     * @param trustAttributedActor as in {@link #mcps(Collection, AuditStamp, RetrieverContext,
     *     boolean, boolean)}
     */
    public AspectsBatchImplBuilder mcpsRecordingRejected(
        Collection<MetadataChangeProposal> mcps,
        AuditStamp callerAuditStamp,
        RetrieverContext retrieverContext,
        boolean alternateMCPValidation,
        boolean trustAttributedActor) {
      retrieverContext(retrieverContext);
      List<BatchItem> built = new ArrayList<>();
      for (MetadataChangeProposal mcp : mcps) {
        try {
          built.add(
              toItem(
                  mcp,
                  callerAuditStamp,
                  retrieverContext,
                  alternateMCPValidation,
                  trustAttributedActor));
        } catch (IllegalArgumentException | ValidationException e) {
          reject(mcp, e);
        }
      }
      items(built);
      return this;
    }

    /** Every proposal becomes an item here, so each path applies the attributed actor alike. */
    private static BatchItem toItem(
        MetadataChangeProposal mcp,
        AuditStamp callerAuditStamp,
        RetrieverContext retrieverContext,
        boolean alternateMCPValidation,
        boolean trustAttributedActor) {
      AuditStamp auditStamp =
          AttributedActorHeaders.resolve(mcp, callerAuditStamp, trustAttributedActor);
      if (alternateMCPValidation) {
        return ProposedItem.builder()
            .build(mcp, auditStamp, retrieverContext.getAspectRetriever().getEntityRegistry());
      }
      if (mcp.getChangeType().equals(ChangeType.PATCH)) {
        return PatchItemImpl.builder()
            .build(mcp, auditStamp, retrieverContext.getAspectRetriever().getEntityRegistry());
      }
      return ChangeItemImpl.builder().build(mcp, auditStamp, retrieverContext.getAspectRetriever());
    }

    private void reject(MetadataChangeProposal mcp, Exception e) {
      if (this.rejectedProposals == null) {
        this.rejectedProposals = new ArrayList<>();
      }
      this.rejectedProposals.add(Pair.of(mcp, e));
    }

    /**
     * Like {@link #build(OperationContext)}, for a queue consumer whose batch holds unrelated
     * proposals: a proposal that fails proposal validation is moved to {@link
     * AspectsBatchImpl#getRejectedProposals()} instead of failing the batch, and one a validator
     * filters out ({@link ValidationSubType#FILTER}) is dropped without being rejected. The rest
     * are validated again, since a validator can depend on the other proposals of the batch.
     */
    public AspectsBatchImpl buildSkippingRejected(@Nullable OperationContext operationContext) {
      while (true) {
        try {
          return build(operationContext);
        } catch (ValidationException e) {
          ValidationExceptionCollection exceptions = e.getValidationExceptionCollection();
          if (exceptions == null) {
            throw e;
          }
          List<BatchItem> kept = new ArrayList<>(exceptions.successful(this.items));
          for (BatchItem item : exceptions.exceptions(this.items)) {
            if (!(item instanceof MCPItem mcpItem)) {
              throw e;
            }
            ValidationExceptionCollection itemExceptions =
                ValidationExceptionCollection.newCollection();
            exceptions
                .getOrDefault(Pair.of(item.getUrn(), item.getAspectName()), Set.of())
                .forEach(itemExceptions::addException);
            reject(mcpItem.getMetadataChangeProposal(), new ValidationException(itemExceptions));
          }
          if (kept.size() == this.items.size()) {
            // Nothing could be attributed to a proposal of this batch.
            throw e;
          }
          this.items = kept;
        }
      }
    }

    private static <T extends BatchItem> List<T> filterRepeats(Collection<T> items) {
      List<T> result = new ArrayList<>();
      Map<Pair<Urn, String>, T> last = new HashMap<>();

      for (T item : items) {
        Pair<Urn, String> urnAspect = Pair.of(item.getUrn(), item.getAspectName());
        // Check if this item is a duplicate of the previous
        if (!last.containsKey(urnAspect) || !item.isDatabaseDuplicateOf(last.get(urnAspect))) {
          result.add(item);
        }
        last.put(urnAspect, item);
      }

      return result;
    }

    public AspectsBatchImpl build(@Nullable OperationContext operationContext) {
      if (this.items == null) {
        this.items = Collections.emptyList();
      }

      // A non-system writer must not keep appSource=systemUpdate, semanticApply, aspectCreated or
      // a version snapshot marker. Auth validators no longer trust the app-source stamp, the
      // refresh hook treats semanticApply as a system apply that already set current,
      // aspectCreated is server-owned, and validators and mutation hooks skip marked rows.
      if (operationContext == null || !operationContext.isSystemAuth()) {
        for (BatchItem item : this.items) {
          SystemMetadata systemMetadata = item.getSystemMetadata();
          boolean strippedAppSource = SystemMetadataUtils.stripReservedAppSource(systemMetadata);
          boolean strippedApply = SystemMetadataUtils.stripSemanticApply(systemMetadata);
          boolean strippedCreated = SystemMetadataUtils.stripAspectCreated(systemMetadata);
          boolean strippedMarker = stripVersionSnapshotMarker(systemMetadata);
          boolean stripped =
              strippedAppSource || strippedApply || strippedCreated || strippedMarker;
          if (stripped && item instanceof MCPItem) {
            ((MCPItem) item).setSystemMetadata(systemMetadata);
          }
        }
      }

      this.nonRepeatedItems = filterRepeats(this.items);

      // operationContext serves dual roles here: OperationFingerprint for routing (1st arg)
      // and AuthorizationSession for per-user auth checks (4th arg). Validation reads are pinned
      // to primary so a lagging replica cannot reject a write for an entity that was just created.
      // The auth session stays on the caller context.
      OperationFingerprint validationContext =
          operationContext == null
              ? null
              : operationContext.withReadPreference(ReadPreference.PRIMARY);
      ValidationExceptionCollection exceptions =
          AspectsBatch.validateProposed(
              validationContext, this.nonRepeatedItems, this.retrieverContext, operationContext);
      if (!exceptions.isEmpty()) {
        throw new ValidationException(exceptions);
      }

      return new AspectsBatchImpl(
          this.items,
          this.nonRepeatedItems,
          this.retrieverContext,
          this.rejectedProposals,
          this.failsOnRejection);
    }

    /** Removes the snapshot marker and HEAD pointer; true when either was present. */
    private static boolean stripVersionSnapshotMarker(@Nullable SystemMetadata systemMetadata) {
      final boolean hasMarker = VersionSnapshotMarker.hasMarker(systemMetadata);
      final boolean hasHeadPointer =
          systemMetadata != null
              && systemMetadata.hasProperties()
              && systemMetadata.getProperties().containsKey(VersionSnapshotMarker.HEAD_KEY);
      if (!hasMarker && !hasHeadPointer) {
        return false;
      }
      VersionSnapshotMarker.strip(systemMetadata);
      return true;
    }

    private AspectsBatchImpl build() {
      return null;
    }

    /**
     * Constructor to be used in lieu of {@link #build()} to skip build-time validations. Used to
     * avoid redundant validations on items that are known to have been already validated or if
     * caller handles validations.
     */
    public AspectsBatchImpl buildWithoutValidation() {
      if (this.items == null) {
        this.items = Collections.emptyList();
      }
      this.nonRepeatedItems = filterRepeats(this.items);
      return new AspectsBatchImpl(
          this.items,
          this.nonRepeatedItems,
          this.retrieverContext,
          this.rejectedProposals,
          this.failsOnRejection);
    }
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    AspectsBatchImpl that = (AspectsBatchImpl) o;
    return Objects.equals(items, that.items);
  }

  @Override
  public int hashCode() {
    return Objects.hash(items);
  }

  @Override
  public String toString() {
    return "AspectsBatchImpl{" + "items=" + items + '}';
  }
}
