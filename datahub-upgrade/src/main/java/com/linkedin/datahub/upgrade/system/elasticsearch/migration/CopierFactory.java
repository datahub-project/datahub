package com.linkedin.datahub.upgrade.system.elasticsearch.migration;

import com.linkedin.gms.factory.search.SearchClusterRegistry;
import com.linkedin.metadata.config.search.CopyMode;
import com.linkedin.metadata.config.search.CopySettings;
import com.linkedin.metadata.config.search.IndexConfiguration;
import com.linkedin.metadata.config.search.SearchClusterSettings;
import com.linkedin.metadata.config.search.SearchClusterUri;
import io.datahubproject.metadata.context.OperationContext;
import java.util.function.ToIntFunction;
import javax.annotation.Nonnull;

/** Builds the copier a migration's {@code copy.mode} asks for. */
public final class CopierFactory {
  private CopierFactory() {}

  @Nonnull
  public static CrossClusterCopier create(
      @Nonnull final OperationContext opContext,
      @Nonnull final CopyMode mode,
      @Nonnull final CopySettings settings,
      @Nonnull final SearchClusterRegistry.ClusterConnection source,
      @Nonnull final SearchClusterRegistry.ClusterConnection target,
      @Nonnull final String upgradeId) {
    final ClusterHttp sourceHttp = new ClusterHttp(opContext, source.getClient());
    final ClusterHttp targetHttp = new ClusterHttp(opContext, target.getClient());
    final ToIntFunction<String> batchSizes = batchSizesFor(source, settings);
    switch (mode) {
      case IN_PROCESS:
        return new InProcessCopier(
            sourceHttp,
            targetHttp,
            batchSizes,
            settings.getCursorKeepAlive() == null ? "5m" : settings.getCursorKeepAlive(),
            settings.getCheckpointEveryPages(),
            InProcessCopier.Pacer.NONE);
      case REMOTE_REINDEX:
        {
          final SearchClusterSettings sourceSettings =
              source.getConfig().getCluster(source.getName());
          final SearchClusterUri uri = sourceSettings.parsedUri(source.getName());
          final String host =
              settings.getRemote().getHost() != null
                  ? settings.getRemote().getHost()
                  : (uri.isUseSSL() ? "https" : "http")
                      + "://"
                      + uri.getHost()
                      + ":"
                      + uri.getPort();
          return new RemoteReindexCopier(
              targetHttp,
              RemoteReindexCopier.Source.of(
                  host,
                  sourceSettings.getUsername(),
                  sourceSettings.getPassword(),
                  settings.getRemote()),
              "clustermigration|" + upgradeId,
              batchSizes,
              settings.getRequestsPerSecond());
        }
      default:
        throw new IllegalArgumentException("No copier for mode " + mode);
    }
  }

  /**
   * The batch size for a source index: {@code elasticsearch.index.batchSizeOverrides} and the
   * built-in caps, resolved against the source cluster's own index prefix.
   */
  @Nonnull
  static ToIntFunction<String> batchSizesFor(
      @Nonnull final SearchClusterRegistry.ClusterConnection source,
      @Nonnull final CopySettings settings) {
    final IndexConfiguration sourceIndex =
        source
            .getConfig()
            .getCluster(source.getName())
            .effectiveIndex(source.getConfig().getIndex());
    return indexName -> sourceIndex.batchSizeFor(indexName, settings.getBatchSize());
  }
}
