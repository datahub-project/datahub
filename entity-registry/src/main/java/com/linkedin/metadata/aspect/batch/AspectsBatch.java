package com.linkedin.metadata.aspect.batch;

import static com.linkedin.metadata.Constants.ASPECT_LATEST_VERSION;

import com.datahub.authorization.AuthorizationSession;
import com.datahub.context.OperationFingerprint;
import com.linkedin.metadata.aspect.ReadItem;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.plugins.hooks.MCPObserver;
import com.linkedin.metadata.aspect.plugins.hooks.MCPSideEffect;
import com.linkedin.metadata.aspect.plugins.hooks.MutationHook;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.util.Pair;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A batch of aspects in the context of either an MCP or MCL write path to a data store. The item is
 * a record that encapsulates the change type, raw aspect and ancillary information like {@link
 * SystemMetadata} and record/message created time
 */
public interface AspectsBatch {
  Logger log = LoggerFactory.getLogger(AspectsBatch.class);

  Collection<? extends BatchItem> getItems();

  Collection<? extends BatchItem> getInitialItems();

  RetrieverContext getRetrieverContext();

  /**
   * Whether a write that pre-commit validation or the aspect size limit rejects fails the batch, as
   * it does for an API request, when the caller has no request context.
   */
  default boolean failsOnRejection() {
    return false;
  }

  /**
   * Returns MCP items. Could be one of patch, upsert, etc.
   *
   * @return batch items
   */
  default List<MCPItem> getMCPItems() {
    return getItems().stream()
        .filter(item -> item instanceof MCPItem)
        .map(item -> (MCPItem) item)
        .collect(Collectors.toList());
  }

  /**
   * Convert patches to upserts, apply hooks at the aspect and batch level.
   *
   * @param operationContext
   * @param latestAspects latest aspect in the database
   * @param nextVersions next version for the aspect
   * @param databaseUpsert function which upserts a given change MCP
   * @return The new urn/aspectnames and the uniform upserts, possibly expanded/mutated by the
   *     various hooks
   */
  Pair<Map<String, Set<String>>, List<ChangeMCP>> toUpsertBatchItems(
      @Nonnull OperationFingerprint operationContext,
      Map<String, Map<String, SystemAspect>> latestAspects,
      Map<String, Map<String, Long>> nextVersions,
      BiFunction<ChangeMCP, SystemAspect, SystemAspect> databaseUpsert);

  /**
   * Provenance-capturing variant. When {@code provenanceSink} is non-null, in-transaction side
   * effects are run per input item so each derived MCP can be attributed to the input that produced
   * it: {@code provenanceSink.accept(parentItem, derivedItem)} is called for every derived MCP.
   * Used by branch-scoped retry to know which base URN owns a derived conflict. A null sink is
   * byte-identical to {@link #toUpsertBatchItems(OperationFingerprint, Map, Map, BiFunction)}.
   *
   * <p>This default cannot capture provenance, so it REJECTS a non-null sink (fail-fast) rather
   * than silently returning an incomplete conflict map to branch-scoped retry. Implementations that
   * support provenance (e.g. {@code AspectsBatchImpl}) must override this.
   */
  default Pair<Map<String, Set<String>>, List<ChangeMCP>> toUpsertBatchItems(
      @Nonnull OperationFingerprint operationContext,
      Map<String, Map<String, SystemAspect>> latestAspects,
      Map<String, Map<String, Long>> nextVersions,
      BiFunction<ChangeMCP, SystemAspect, SystemAspect> databaseUpsert,
      @Nullable BiConsumer<ChangeMCP, ChangeMCP> provenanceSink) {
    if (provenanceSink != null) {
      throw new UnsupportedOperationException(
          "This AspectsBatch implementation does not capture provenance for branch-scoped retry; "
              + "override toUpsertBatchItems(..., provenanceSink) to support it.");
    }
    return toUpsertBatchItems(operationContext, latestAspects, nextVersions, databaseUpsert);
  }

  /**
   * Apply read mutations to batch
   *
   * @param operationContext operation context
   * @param items
   */
  default void applyReadMutationHooks(
      @Nonnull OperationFingerprint operationContext, Collection<ReadItem> items) {
    applyReadMutationHooks(operationContext, items, getRetrieverContext());
  }

  static void applyReadMutationHooks(
      @Nonnull OperationFingerprint operationContext,
      Collection<ReadItem> items,
      @Nonnull RetrieverContext retrieverContext) {
    for (MutationHook mutationHook :
        retrieverContext.getAspectRetriever().getEntityRegistry().getAllMutationHooks()) {
      mutationHook.applyReadMutation(operationContext, items, retrieverContext);
    }
  }

  /**
   * Apply write mutations to batch
   *
   * @param operationContext
   * @param changeMCPS
   */
  default void applyWriteMutationHooks(
      @Nonnull OperationFingerprint operationContext, Collection<ChangeMCP> changeMCPS) {
    applyWriteMutationHooks(operationContext, changeMCPS, getRetrieverContext());
  }

  static void applyWriteMutationHooks(
      @Nonnull OperationFingerprint operationContext,
      Collection<ChangeMCP> changeMCPS,
      @Nonnull RetrieverContext retrieverContext) {
    for (MutationHook mutationHook :
        retrieverContext.getAspectRetriever().getEntityRegistry().getAllMutationHooks()) {
      mutationHook
          .applyWriteMutation(operationContext, changeMCPS, retrieverContext)
          .forEach(
              result -> {
                if (Boolean.TRUE.equals(result.getSecond())) {
                  result.getFirst().invalidateSemanticNoOp();
                }
              });
    }
  }

  default Stream<MCPItem> applyProposalMutationHooks(
      @Nonnull OperationFingerprint operationContext,
      Collection<MCPItem> proposedItems,
      @Nonnull RetrieverContext retrieverContext) {
    return retrieverContext.getAspectRetriever().getEntityRegistry().getAllMutationHooks().stream()
        .flatMap(
            mutationHook ->
                mutationHook.applyProposalMutation(
                    operationContext, proposedItems, retrieverContext));
  }

  default <T extends BatchItem> ValidationExceptionCollection validateProposed(
      @Nonnull OperationFingerprint operationContext, Collection<T> mcpItems) {
    return validateProposed(operationContext, mcpItems, getRetrieverContext(), null);
  }

  default <T extends BatchItem> ValidationExceptionCollection validateProposed(
      @Nonnull OperationFingerprint operationContext,
      Collection<T> mcpItems,
      @Nullable AuthorizationSession session) {
    return validateProposed(operationContext, mcpItems, getRetrieverContext(), session);
  }

  static <T extends BatchItem> ValidationExceptionCollection validateProposed(
      @Nonnull OperationFingerprint operationContext,
      Collection<T> mcpItems,
      @Nonnull RetrieverContext retrieverContext,
      @Nullable AuthorizationSession session) {
    ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    retrieverContext
        .getAspectRetriever()
        .getEntityRegistry()
        .getAllAspectPayloadValidators()
        .stream()
        .flatMap(
            validator ->
                validator.validateProposed(operationContext, mcpItems, retrieverContext, session))
        .forEach(exceptions::addException);
    return exceptions;
  }

  default ValidationExceptionCollection validatePreCommit(
      @Nonnull OperationFingerprint operationContext, Collection<ChangeMCP> changeMCPs) {
    return validatePreCommit(operationContext, changeMCPs, getRetrieverContext(), null);
  }

  default ValidationExceptionCollection validatePreCommit(
      @Nonnull OperationFingerprint operationContext,
      Collection<ChangeMCP> changeMCPs,
      @Nullable AuthorizationSession session) {
    return validatePreCommit(operationContext, changeMCPs, getRetrieverContext(), session);
  }

  static ValidationExceptionCollection validatePreCommit(
      @Nonnull OperationFingerprint operationContext,
      Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    return validatePreCommit(operationContext, changeMCPs, retrieverContext, null);
  }

  static ValidationExceptionCollection validatePreCommit(
      @Nonnull OperationFingerprint operationContext,
      Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext,
      @Nullable AuthorizationSession session) {
    ValidationExceptionCollection exceptions = ValidationExceptionCollection.newCollection();
    retrieverContext
        .getAspectRetriever()
        .getEntityRegistry()
        .getAllAspectPayloadValidators()
        .stream()
        .flatMap(
            validator ->
                validator.validatePreCommit(
                    operationContext, changeMCPs, retrieverContext, session))
        .forEach(exceptions::addException);
    return exceptions;
  }

  default Stream<ChangeMCP> applyMCPSideEffects(
      @Nonnull OperationFingerprint operationContext, Collection<ChangeMCP> items) {
    return applyMCPSideEffects(operationContext, items, getRetrieverContext());
  }

  static Stream<ChangeMCP> applyMCPSideEffects(
      @Nonnull OperationFingerprint operationContext,
      Collection<ChangeMCP> items,
      @Nonnull RetrieverContext retrieverContext) {
    return retrieverContext.getAspectRetriever().getEntityRegistry().getAllMCPSideEffects().stream()
        .flatMap(mcpSideEffect -> mcpSideEffect.apply(operationContext, items, retrieverContext));
  }

  default Stream<MCPItem> applyPostMCPSideEffects(
      @Nonnull OperationFingerprint operationContext, Collection<MCLItem> items) {
    return applyPostMCPSideEffects(operationContext, items, getRetrieverContext());
  }

  static Stream<MCPItem> applyPostMCPSideEffects(
      @Nonnull OperationFingerprint operationContext,
      Collection<MCLItem> items,
      @Nonnull RetrieverContext retrieverContext) {
    return retrieverContext.getAspectRetriever().getEntityRegistry().getAllMCPSideEffects().stream()
        .flatMap(
            mcpSideEffect ->
                postApplyIsolated(mcpSideEffect, operationContext, items, retrieverContext));
  }

  /**
   * Runs after the write has committed, so a failing hook must not fail the write or drop the other
   * hooks' side effects. The hook's stream is drained here because it may be lazy and throw only
   * when consumed.
   */
  private static Stream<MCPItem> postApplyIsolated(
      @Nonnull MCPSideEffect mcpSideEffect,
      @Nonnull OperationFingerprint operationContext,
      Collection<MCLItem> items,
      @Nonnull RetrieverContext retrieverContext) {
    try (Stream<MCPItem> sideEffects =
        mcpSideEffect.postApply(operationContext, items, retrieverContext)) {
      return sideEffects.collect(Collectors.toList()).stream();
    } catch (VirtualMachineError e) {
      throw e;
    } catch (Throwable t) {
      log.error(
          "Post-commit MCPSideEffect {} failed; its side effects are skipped, the write and other"
              + " side effects continue.",
          mcpSideEffect.getClass().getName(),
          t);
      return Stream.empty();
    }
  }

  default void applyMCPObservers(Collection<? extends BatchItem> items) {
    applyMCPObservers(items, getRetrieverContext());
  }

  static void applyMCPObservers(
      Collection<? extends BatchItem> items, @Nonnull RetrieverContext retrieverContext) {
    for (MCPObserver observer :
        retrieverContext.getAspectRetriever().getEntityRegistry().getAllMCPObservers()) {
      try {
        observer.apply(items, retrieverContext);
      } catch (VirtualMachineError e) {
        throw e;
      } catch (Throwable t) {
        // Belt-and-suspenders around the per-observer apply call. observer.apply() is final and
        // already catches; this loop guarantees one bad observer cannot stop dispatch to the rest.
        log.warn(
            "MCPObserver dispatch failed for {}; ingest continuing.",
            observer == null ? "null" : observer.getClass().getName(),
            t);
      }
    }
  }

  default Stream<MCLItem> applyMCLSideEffects(Collection<MCLItem> items) {
    return applyMCLSideEffects(items, getRetrieverContext());
  }

  static Stream<MCLItem> applyMCLSideEffects(
      Collection<MCLItem> items, @Nonnull RetrieverContext retrieverContext) {
    return retrieverContext.getAspectRetriever().getEntityRegistry().getAllMCLSideEffects().stream()
        .flatMap(mclSideEffect -> mclSideEffect.apply(items, retrieverContext));
  }

  default boolean containsDuplicateAspects() {
    return getInitialItems().stream()
            .map(i -> String.format("%s_%s", i.getClass().getSimpleName(), i.hashCode()))
            .distinct()
            .count()
        != getItems().size();
  }

  default Map<String, List<? extends BatchItem>> duplicateAspects() {
    return getInitialItems().stream()
        .collect(
            Collectors.groupingBy(
                i -> String.format("%s_%s", i.getClass().getSimpleName(), i.hashCode())))
        .entrySet()
        .stream()
        .filter(entry -> entry.getValue() != null && entry.getValue().size() > 1)
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  default Map<String, Set<String>> getUrnAspectsMap() {
    return getItems().stream()
        .map(aspect -> Pair.of(aspect.getUrn().toString(), aspect.getAspectName()))
        .collect(
            Collectors.groupingBy(
                Pair::getKey, Collectors.mapping(Pair::getValue, Collectors.toSet())));
  }

  default Map<String, Set<String>> getNewUrnAspectsMap(
      Map<String, Set<String>> existingMap, List<? extends BatchItem> items) {
    Map<String, HashSet<String>> newItemsMap =
        items.stream()
            .map(aspect -> Pair.of(aspect.getUrn().toString(), aspect.getAspectName()))
            .collect(
                Collectors.groupingBy(
                    Pair::getKey,
                    Collectors.mapping(Pair::getValue, Collectors.toCollection(HashSet::new))));

    return newItemsMap.entrySet().stream()
        .filter(
            entry ->
                !existingMap.containsKey(entry.getKey())
                    || !existingMap.get(entry.getKey()).containsAll(entry.getValue()))
        .peek(
            entry -> {
              if (existingMap.containsKey(entry.getKey())) {
                entry.getValue().removeAll(existingMap.get(entry.getKey()));
              }
            })
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  static <T> Map<String, Map<String, T>> merge(
      @Nonnull Map<String, Map<String, T>> a, @Nonnull Map<String, Map<String, T>> b) {

    Map<String, Map<String, T>> mergedMap = new HashMap<>();
    for (Map.Entry<String, Map<String, T>> entry :
        Stream.concat(a.entrySet().stream(), b.entrySet().stream()).collect(Collectors.toList())) {
      mergedMap.computeIfAbsent(entry.getKey(), k -> new HashMap<>()).putAll(entry.getValue());
    }
    return mergedMap;
  }

  default String toAbbreviatedString(int maxWidth) {
    return toAbbreviatedString(getItems(), maxWidth);
  }

  static String toAbbreviatedString(Collection<? extends BatchItem> items, int maxWidth) {
    List<String> itemsAbbreviated = new ArrayList<String>();
    items.forEach(
        item -> {
          if (item instanceof ChangeMCP) {
            itemsAbbreviated.add(((ChangeMCP) item).toAbbreviatedString());
          } else {
            itemsAbbreviated.add(item.toString());
          }
        });
    return "AspectsBatchImpl{"
        + "items="
        + StringUtils.abbreviate(itemsAbbreviated.toString(), maxWidth)
        + '}';
  }

  /**
   * Increment aspect within a batch, tracking both the next aspect version and the most recent
   *
   * @param changeMCP changeMCP to be incremented
   * @param latestAspects latest aspects within the batch
   * @param nextVersions next version for the aspects in the batch
   * @return the incremented changeMCP
   */
  static <T extends SystemAspect> ChangeMCP incrementBatchVersion(
      ChangeMCP changeMCP,
      Map<String, Map<String, T>> latestAspects,
      Map<String, Map<String, Long>> nextVersions,
      BiFunction<ChangeMCP, T, T> databaseUpsert) {

    // This is the current version of row 0
    // or in other words the next insertion row when the version 0 is rotated
    long nextVersion =
        nextVersions
            .getOrDefault(changeMCP.getUrn().toString(), Collections.emptyMap())
            .getOrDefault(changeMCP.getAspectName(), ASPECT_LATEST_VERSION);

    T currentSystemAspect =
        latestAspects
            .getOrDefault(changeMCP.getUrn().toString(), Collections.emptyMap())
            .getOrDefault(changeMCP.getAspectName(), null);

    // A new changeMCP would be versioned with the version after the current row 0
    changeMCP.setNextAspectVersion(nextVersion + 1);

    // support inner-batch upserts
    latestAspects
        .computeIfAbsent(changeMCP.getUrn().toString(), key -> new HashMap<>())
        .put(changeMCP.getAspectName(), databaseUpsert.apply(changeMCP, currentSystemAspect));
    nextVersions
        .computeIfAbsent(changeMCP.getUrn().toString(), key -> new HashMap<>())
        .put(changeMCP.getAspectName(), changeMCP.getNextAspectVersion());

    return changeMCP;
  }
}
