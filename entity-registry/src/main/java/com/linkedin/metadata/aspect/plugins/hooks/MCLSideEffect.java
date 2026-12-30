package com.linkedin.metadata.aspect.plugins.hooks;

import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.plugins.PluginSpec;
import com.linkedin.metadata.aspect.versioning.VersionSnapshotMarker;
import java.util.Collection;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nonnull;

/** Given an MCL produce additional MCLs for writing */
public abstract class MCLSideEffect extends PluginSpec
    implements BiFunction<Collection<MCLItem>, RetrieverContext, Stream<MCLItem>> {

  /**
   * Given a list of MCLs, output additional MCLs
   *
   * @param batchItems list
   * @return additional upserts
   */
  @Override
  public final Stream<MCLItem> apply(
      @Nonnull Collection<MCLItem> batchItems, @Nonnull RetrieverContext retrieverContext) {
    return applyMCLSideEffect(
        batchItems.stream()
            .filter(item -> shouldApply(item.getChangeType(), item.getUrn(), item.getAspectName()))
            .filter(this::appliesTo)
            .collect(Collectors.toList()),
        retrieverContext);
  }

  /**
   * Version snapshots are inert: an MCL side effect doesn't see snapshot events unless it opts in,
   * as {@link MCPSideEffect} already skips them. Override to return true for one that must.
   */
  protected boolean appliesToVersionSnapshots() {
    return false;
  }

  private boolean appliesTo(@Nonnull MCLItem item) {
    return appliesToVersionSnapshots()
        || !VersionSnapshotMarker.isSnapshotEvent(
            item.getUrn(), item.getSystemMetadata(), item.getPreviousSystemMetadata());
  }

  protected abstract Stream<MCLItem> applyMCLSideEffect(
      @Nonnull Collection<MCLItem> batchItems, @Nonnull RetrieverContext retrieverContext);
}
