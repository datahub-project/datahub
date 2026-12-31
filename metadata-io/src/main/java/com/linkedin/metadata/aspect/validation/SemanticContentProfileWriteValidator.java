package com.linkedin.metadata.aspect.validation;

import static com.linkedin.metadata.Constants.SEMANTIC_APPLY_PROPERTY;
import static com.linkedin.metadata.Constants.SYSTEM_ACTOR;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.EmbeddingChunk;
import com.linkedin.common.EmbeddingModelData;
import com.linkedin.common.SemanticContent;
import com.linkedin.common.SemanticVectorState;
import com.linkedin.data.DataList;
import com.linkedin.data.DataMap;
import com.linkedin.data.template.GetMode;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectPayloadValidator;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.search.semantic.profile.SemanticProfileRegistry;
import com.linkedin.metadata.search.semantic.profile.SemanticVectorGate;
import com.linkedin.metadata.search.semantic.profile.SemanticVectorGate.Rejection;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import lombok.experimental.Accessors;

/**
 * While generation is on, a service-owned profile's vectors change only through apply. Marker
 * fields ({@code current}, {@code refreshMarker}, {@code dirty}) stay writable so a content edit
 * can record that the vectors are stale.
 */
@Setter
@Getter
@Accessors(chain = true)
public class SemanticContentProfileWriteValidator extends AspectPayloadValidator {

  private static final String VECTOR_FIELD = "vector";

  @Nonnull private AspectPluginConfig config;
  @Nonnull private SemanticProfileRegistry registry;
  @Nonnull private SemanticVectorGate gate;

  /**
   * The Search V3 projector applies the same gate, so storing a vector it would drop leaves a
   * vector the index never receives. V2-only deployments keep accepting any key.
   */
  private boolean requireConfiguredProfiles;

  @Override
  protected Stream<AspectValidationException> validateProposedAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<? extends BatchItem> mcpItems,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.empty();
  }

  @Override
  protected Stream<AspectValidationException> validatePreCommitAspects(
      @Nonnull OperationFingerprint operationContext,
      @Nonnull Collection<ChangeMCP> changeMCPs,
      @Nonnull RetrieverContext retrieverContext) {
    return changeMCPs.stream().flatMap(item -> violations(item, registry));
  }

  @Nonnull
  static Set<String> violationMessages(
      @Nonnull String entityType,
      @Nullable SemanticContent previous,
      @Nullable SemanticContent proposed,
      boolean delete,
      boolean apply,
      boolean requireConfigured,
      @Nonnull SemanticProfileRegistry registry,
      @Nonnull SemanticVectorGate gate,
      @Nonnull EntitySpec entitySpec) {
    Set<String> messages = new HashSet<>();
    if (proposed != null && proposed.hasEmbeddings()) {
      proposed
          .getEmbeddings()
          .forEach((key, profile) -> messages.addAll(stateMessages(key, profile)));
    }
    if (requireConfigured && !delete) {
      messages.addAll(gateMessages(entitySpec, previous, proposed, gate));
    }
    if (!registry.generationEnabled() || apply) {
      return messages;
    }
    Set<String> before = keys(previous);
    Set<String> after = delete || proposed == null ? Set.of() : keys(proposed);
    for (String key : before) {
      if (!registry.isServiceProfile(entityType, key)) {
        continue;
      }
      if (!after.contains(key)) {
        messages.add("service profile " + key + " cannot be removed without apply");
        continue;
      }
      if (vectorsChanged(previous.getEmbeddings().get(key), proposed.getEmbeddings().get(key))) {
        messages.add("service profile " + key + " vectors cannot change without apply");
      }
    }
    for (String key : after) {
      if (registry.isServiceProfile(entityType, key) && !before.contains(key)) {
        messages.add("service profile " + key + " cannot be added without apply");
      }
    }
    return messages;
  }

  /**
   * Adding a profile, or changing its vectors, is rejected when the gate would not send it to the
   * index. A profile that is already stored stays: a retired model's profile still takes source
   * edits and refresh markers, so only its vectors are frozen. On an entity type that is not
   * enabled the markers are frozen too, because the index holds no profile for it to follow.
   * Removing a profile is always allowed.
   */
  @Nonnull
  private static Set<String> gateMessages(
      @Nonnull EntitySpec entitySpec,
      @Nullable SemanticContent previous,
      @Nullable SemanticContent proposed,
      @Nonnull SemanticVectorGate gate) {
    Set<String> messages = new HashSet<>();
    boolean eligible = gate.isEntityEligible(entitySpec);
    for (String key : keys(proposed)) {
      EmbeddingModelData profile = proposed.getEmbeddings().get(key);
      EmbeddingModelData before =
          keys(previous).contains(key) ? previous.getEmbeddings().get(key) : null;
      boolean changed =
          before == null
              || vectorsChanged(before, profile)
              || (!eligible && markersChanged(before, profile));
      if (!changed) {
        continue;
      }
      Rejection rejection = gate.reject(entitySpec, key, vectorSizes(profile)).orElse(null);
      if (rejection != null) {
        messages.add(describe(key, rejection));
      }
    }
    return messages;
  }

  @Nonnull
  private static String describe(@Nonnull String key, @Nonnull Rejection rejection) {
    switch (rejection) {
      case ENTITY_NOT_ENABLED:
        return "profile "
            + key
            + " cannot be written: semantic search is not enabled for the entity";
      case MODEL_NOT_CONFIGURED:
        return "profile "
            + key
            + " cannot be written: it is not configured in semanticSearch.models";
      default:
        return "profile "
            + key
            + " cannot be written: a vector does not match the configured dimension";
    }
  }

  @Nonnull
  private static IntStream vectorSizes(@Nonnull EmbeddingModelData profile) {
    List<EmbeddingChunk> chunks = profile.getChunks(GetMode.NULL);
    if (chunks == null) {
      return IntStream.empty();
    }
    return chunks.stream()
        .mapToInt(
            chunk ->
                chunk == null || chunk.getVector(GetMode.NULL) == null
                    ? 0
                    : chunk.getVector().size());
  }

  private static boolean markersChanged(
      @Nonnull EmbeddingModelData before, @Nonnull EmbeddingModelData after) {
    return !Objects.equals(before.isCurrent(GetMode.NULL), after.isCurrent(GetMode.NULL))
        || !Objects.equals(before.isDirty(GetMode.NULL), after.isDirty(GetMode.NULL))
        || !Objects.equals(
            before.getRefreshMarker(GetMode.NULL), after.getRefreshMarker(GetMode.NULL));
  }

  @Nonnull
  private static Set<String> stateMessages(
      @Nonnull String key, @Nonnull EmbeddingModelData profile) {
    Set<String> messages = new HashSet<>();
    if (!profile.hasVectorState()) {
      return messages;
    }
    boolean empty = !profile.hasChunks() || profile.getChunks().isEmpty();
    if (profile.getVectorState() == SemanticVectorState.READY && empty) {
      messages.add("profile " + key + " READY requires chunks");
    }
    if ((profile.getVectorState() == SemanticVectorState.EXCLUDED
            || profile.getVectorState() == SemanticVectorState.SKIPPED)
        && !empty) {
      messages.add("profile " + key + " " + profile.getVectorState() + " requires empty chunks");
    }
    if ((profile.getVectorState() == SemanticVectorState.EXCLUDED
            || profile.getVectorState() == SemanticVectorState.SKIPPED)
        && (!profile.hasStateReason() || profile.getStateReason().isBlank())) {
      messages.add("profile " + key + " " + profile.getVectorState() + " requires a reason");
    }
    return messages;
  }

  private static boolean vectorsChanged(
      @Nonnull EmbeddingModelData before, @Nonnull EmbeddingModelData after) {
    // Optional fields are absent on skip and removal writes and on pre-v3 profiles. The strict
    // getters throw for those, so read them as null.
    return !chunksEqual(before.getChunks(GetMode.NULL), after.getChunks(GetMode.NULL))
        || !Objects.equals(before.getContentHash(GetMode.NULL), after.getContentHash(GetMode.NULL))
        || !Objects.equals(
            before.getSourceTextSha256(GetMode.NULL), after.getSourceTextSha256(GetMode.NULL))
        || !Objects.equals(before.getVectorState(GetMode.NULL), after.getVectorState(GetMode.NULL))
        || !Objects.equals(before.getWorkState(GetMode.NULL), after.getWorkState(GetMode.NULL))
        || !Objects.equals(before.getStateReason(GetMode.NULL), after.getStateReason(GetMode.NULL))
        || !Objects.equals(
            before.getPolicyVersion(GetMode.NULL), after.getPolicyVersion(GetMode.NULL))
        || !Objects.equals(
            before.getVectorDimension(GetMode.NULL), after.getVectorDimension(GetMode.NULL))
        || !Objects.equals(
            textVersionMajor(before.getTextVersion(GetMode.NULL)),
            textVersionMajor(after.getTextVersion(GetMode.NULL)))
        || !Objects.equals(
            before.getModelVersion(GetMode.NULL), after.getModelVersion(GetMode.NULL));
  }

  /** A minor bump leaves the vectors valid, so only the major component counts as a change. */
  @Nullable
  private static String textVersionMajor(@Nullable String textVersion) {
    if (textVersion == null) {
      return null;
    }
    int dot = textVersion.indexOf('.');
    return dot < 0 ? textVersion : textVersion.substring(0, dot);
  }

  /**
   * Stored chunks are read back from JSON as {@code Double} vector elements, while proposed chunks
   * are coerced to the schema's {@code float}. Vector elements are compared at float precision so
   * the same stored values do not count as a change. Other chunk fields must be equal.
   */
  private static boolean chunksEqual(
      @Nullable List<EmbeddingChunk> before, @Nullable List<EmbeddingChunk> after) {
    if (before == null || after == null) {
      return before == after;
    }
    if (before.size() != after.size()) {
      return false;
    }
    for (int i = 0; i < before.size(); i++) {
      DataMap previous = before.get(i).data();
      DataMap proposed = after.get(i).data();
      if (!previous.keySet().equals(proposed.keySet())) {
        return false;
      }
      for (String field : previous.keySet()) {
        Object previousValue = previous.get(field);
        Object proposedValue = proposed.get(field);
        boolean equal =
            VECTOR_FIELD.equals(field)
                ? floatVectorsEqual(previousValue, proposedValue)
                : Objects.equals(previousValue, proposedValue);
        if (!equal) {
          return false;
        }
      }
    }
    return true;
  }

  private static boolean floatVectorsEqual(@Nullable Object before, @Nullable Object after) {
    if (!(before instanceof DataList) || !(after instanceof DataList)) {
      return Objects.equals(before, after);
    }
    DataList previous = (DataList) before;
    DataList proposed = (DataList) after;
    if (previous.size() != proposed.size()) {
      return false;
    }
    for (int i = 0; i < previous.size(); i++) {
      Object previousElement = previous.get(i);
      Object proposedElement = proposed.get(i);
      if (!(previousElement instanceof Number) || !(proposedElement instanceof Number)) {
        return false;
      }
      if (Float.compare(
              ((Number) previousElement).floatValue(), ((Number) proposedElement).floatValue())
          != 0) {
        return false;
      }
    }
    return true;
  }

  @Nonnull
  private static Set<String> keys(@Nullable SemanticContent content) {
    if (content == null || !content.hasEmbeddings()) {
      return Set.of();
    }
    return content.getEmbeddings().keySet();
  }

  private static boolean isApply(@Nonnull ChangeMCP item) {
    return item.getSystemMetadata() != null
        && item.getSystemMetadata().hasProperties()
        && item.getSystemMetadata().getProperties().containsKey(SEMANTIC_APPLY_PROPERTY)
        && item.getAuditStamp() != null
        && item.getAuditStamp().hasActor()
        && SYSTEM_ACTOR.equals(item.getAuditStamp().getActor().toString());
  }

  @Nonnull
  private Stream<AspectValidationException> violations(
      @Nonnull ChangeMCP item, @Nonnull SemanticProfileRegistry registry) {
    return violationMessages(
            item.getUrn().getEntityType(),
            item.getPreviousAspect(SemanticContent.class),
            item.getChangeType() == ChangeType.DELETE
                ? null
                : item.getAspect(SemanticContent.class),
            item.getChangeType() == ChangeType.DELETE,
            isApply(item),
            requireConfiguredProfiles,
            registry,
            gate,
            item.getEntitySpec())
        .stream()
        .map(message -> AspectValidationException.forItem(item, message));
  }
}
