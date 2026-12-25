package com.linkedin.metadata.aspect.batch;

import com.linkedin.data.DataMap;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.metadata.aspect.SystemAspect;
import java.lang.reflect.InvocationTargetException;
import java.util.Optional;
import javax.annotation.Nullable;
import org.apache.commons.lang3.StringUtils;

/**
 * A proposal to write data to the primary datastore which includes system metadata and other
 * related data stored along with the aspect
 */
public interface ChangeMCP extends MCPItem {
  @Nullable
  SystemAspect getPreviousSystemAspect();

  void setPreviousSystemAspect(@Nullable SystemAspect previousSystemAspect);

  /**
   * The write to the same aspect just before this one in the batch, after its write hooks ran. Set
   * only for hooks that ask for it, see {@code MutationHook#mutatesBeforeNextWriteInBatch}. {@link
   * #getPreviousSystemAspect()} stays the stored aspect.
   */
  @Nullable
  default ChangeMCP getPreviousInBatch() {
    return null;
  }

  default void setPreviousInBatch(@Nullable ChangeMCP previousInBatch) {}

  long getNextAspectVersion();

  void setNextAspectVersion(long nextAspectVersion);

  /**
   * Transient persist decision for this write. It travels with the proposal through the pre-merge
   * and persist phases and is never serialized.
   */
  boolean isSemanticNoOp();

  void setSemanticNoOp(boolean semanticNoOp);

  /**
   * High bit marks a decision whose suppression metrics must be rewound. The low bits are the
   * strategies that were counted for that decision.
   */
  int SEMANTIC_NO_OP_REWIND = 1 << 30;

  int getSemanticNoOpStrategyMask();

  void setSemanticNoOpStrategyMask(int semanticNoOpStrategyMask);

  /**
   * Version this write would have taken before a semantic no-op collapsed it. Zero when the
   * decision is not a suppression.
   */
  long getSemanticNoOpProposedVersion();

  void setSemanticNoOpProposedVersion(long semanticNoOpProposedVersion);

  /**
   * Drops a semantic no-op decision after the proposal body changes. Restores the version the write
   * had proposed and keeps the strategy mask so the next comparison can rewind its metrics.
   */
  default void invalidateSemanticNoOp() {
    setSemanticNoOp(false);
    long proposedVersion = getSemanticNoOpProposedVersion();
    if (proposedVersion > 0) {
      setNextAspectVersion(proposedVersion);
      setSemanticNoOpProposedVersion(0);
    }
    int mask = getSemanticNoOpStrategyMask();
    if (mask != 0) {
      setSemanticNoOpStrategyMask(mask | SEMANTIC_NO_OP_REWIND);
    }
  }

  @Nullable
  default RecordTemplate getPreviousRecordTemplate() {
    if (getPreviousSystemAspect() != null) {
      return getPreviousSystemAspect().getRecordTemplate();
    }
    return null;
  }

  default <T> T getPreviousAspect(Class<T> clazz) {
    if (getPreviousSystemAspect() != null) {
      try {
        return clazz
            .getConstructor(DataMap.class)
            .newInstance(getPreviousSystemAspect().getRecordTemplate().data());
      } catch (InstantiationException
          | IllegalAccessException
          | InvocationTargetException
          | NoSuchMethodException e) {
        throw new RuntimeException(e);
      }
    }
    return null;
  }

  default String toAbbreviatedString() {
    return "ChangeMCP{"
        + "changeType="
        + getChangeType()
        + ", urn="
        + getUrn()
        + ", aspectName='"
        + getAspectName()
        + '\''
        + ", recordTemplate="
        + Optional.ofNullable(getRecordTemplate())
            .map(template -> StringUtils.abbreviate(template.toString(), 256))
            .orElse("")
        + ", systemMetadata="
        + Optional.ofNullable(getSystemMetadata())
            .map(systemMetadata -> StringUtils.abbreviate(systemMetadata.toString(), 128))
            .orElse("")
        + '}';
  }
}
