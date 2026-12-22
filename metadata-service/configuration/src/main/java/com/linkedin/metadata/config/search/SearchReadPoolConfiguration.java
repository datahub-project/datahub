package com.linkedin.metadata.config.search;

import javax.annotation.Nullable;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Configuration for the dedicated Elasticsearch/OpenSearch read connection pool ({@code
 * elasticsearch.readPool}).
 *
 * <p>When {@link #enabled} is {@code true}, each cluster's search client shim opens a separate HTTP
 * connection pool for read operations so interactive queries are isolated from bulk indexing and
 * admin writes. Blank/null fields inherit from the cluster or shared {@code elasticsearch.*}
 * defaults (without MAE timeout increases).
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder(toBuilder = true)
public class SearchReadPoolConfiguration {

  private boolean enabled;

  /**
   * Optional I/O reactor thread count for the read pool; null inherits cluster/global threadCount.
   */
  @Nullable private Integer threadCount;

  /**
   * Optional max concurrent connections for the read pool; null defaults to {@code 2 * max(2,
   * effectiveReadThreadCount)}.
   */
  @Nullable private Integer maxConnections;

  /**
   * Optional connection request timeout (ms) for the read pool; null inherits {@code
   * elasticsearch.connectionRequestTimeout} (without MAE merge).
   */
  @Nullable private Integer connectionRequestTimeout;

  /**
   * Optional socket timeout (ms) for the read pool; null inherits {@code
   * elasticsearch.socketTimeout} (without MAE merge).
   */
  @Nullable private Integer socketTimeout;

  /** Validates that any explicitly configured sizes are positive and timeouts are non-negative. */
  public void validate() {
    if (threadCount != null && threadCount <= 0) {
      throw new IllegalArgumentException(
          "elasticsearch.readPool.threadCount must be positive, got: " + threadCount);
    }
    if (maxConnections != null && maxConnections <= 0) {
      throw new IllegalArgumentException(
          "elasticsearch.readPool.maxConnections must be positive, got: " + maxConnections);
    }
    if (connectionRequestTimeout != null && connectionRequestTimeout < 0) {
      throw new IllegalArgumentException(
          "elasticsearch.readPool.connectionRequestTimeout must be non-negative, got: "
              + connectionRequestTimeout);
    }
    if (socketTimeout != null && socketTimeout < 0) {
      throw new IllegalArgumentException(
          "elasticsearch.readPool.socketTimeout must be non-negative, got: " + socketTimeout);
    }
  }
}
