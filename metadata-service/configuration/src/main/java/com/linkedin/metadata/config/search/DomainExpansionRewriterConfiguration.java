package com.linkedin.metadata.config.search;

import com.datahub.context.OperationFingerprint;
import com.linkedin.metadata.config.resolver.ConfigKeyConstants;
import javax.annotation.Nonnull;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;
import lombok.ToString;

/** Domain expansion rewriter settings: the shared expansion settings plus domain-only options. */
@NoArgsConstructor
@Data
@EqualsAndHashCode(callSuper = true)
@ToString(callSuper = true)
public class DomainExpansionRewriterConfiguration
    extends QueryFilterRewriterConfiguration.ExpansionRewriterConfiguration {

  /** Explicit domain Within filters also match assets of data products in those domains. */
  private boolean includeDataProducts;

  public DomainExpansionRewriterConfiguration(
      boolean enabled, int pageSize, int limit, boolean includeDataProducts) {
    super(enabled, pageSize, limit);
    this.includeDataProducts = includeDataProducts;
  }

  /** Per-operation read: the operation's resolved value, else the bound one. */
  public boolean isIncludeDataProducts(@Nonnull final OperationFingerprint operation) {
    return operation.getConfig(
        ConfigKeyConstants.SearchService.QueryFilterRewriter.DomainExpansion.INCLUDE_DATA_PRODUCTS,
        includeDataProducts);
  }
}
