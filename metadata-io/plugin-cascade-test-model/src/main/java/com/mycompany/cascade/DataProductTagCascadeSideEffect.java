package com.mycompany.cascade;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.dataproduct.DataProductAssociation;
import com.linkedin.dataproduct.DataProductProperties;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.batch.MCLItem;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.hooks.MCPSideEffect;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.stream.Stream;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

/**
 * Sample side effect on a core entity from a plugin that defines no entities: tags every asset of a
 * data product with {@link #MEMBER_TAG}. It runs alongside the core {@code
 * DataProductAssetsSideEffect}, which keeps the asset-side {@code dataProducts} aspect in sync.
 */
public class DataProductTagCascadeSideEffect extends MCPSideEffect {

  static final Urn MEMBER_TAG = UrnUtils.getUrn("urn:li:tag:dataProductMember");

  private AspectPluginConfig config;

  @Override
  protected Stream<ChangeMCP> applyMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<ChangeMCP> changeMCPS,
      @Nonnull RetrieverContext retrieverContext) {
    return Stream.empty();
  }

  @Override
  protected Stream<MCPItem> postMCPSideEffect(
      @Nonnull OperationFingerprint operationContext,
      Collection<MCLItem> mclItems,
      @Nonnull RetrieverContext retrieverContext) {
    return mclItems.stream()
        .flatMap(
            item -> {
              DataProductProperties current =
                  ChangeType.DELETE.equals(item.getChangeType())
                      ? null
                      : item.getAspect(DataProductProperties.class);
              DataProductProperties previous = item.getPreviousAspect(DataProductProperties.class);
              return TagCascadePatches.diff(
                  item.getUrn(),
                  MEMBER_TAG,
                  assets(previous),
                  MEMBER_TAG,
                  assets(current),
                  item,
                  retrieverContext)
                  .stream();
            });
  }

  @Nonnull
  private static Set<Urn> assets(@Nullable DataProductProperties properties) {
    if (properties == null || !properties.hasAssets()) {
      return Collections.emptySet();
    }
    Set<Urn> assets = new LinkedHashSet<>();
    for (DataProductAssociation association : properties.getAssets()) {
      assets.add(association.getDestinationUrn());
    }
    return assets;
  }

  @Nonnull
  @Override
  public AspectPluginConfig getConfig() {
    return config;
  }

  @Override
  public DataProductTagCascadeSideEffect setConfig(@Nonnull AspectPluginConfig config) {
    this.config = config;
    return this;
  }
}
