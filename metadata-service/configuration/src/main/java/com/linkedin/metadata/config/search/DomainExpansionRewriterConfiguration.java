package com.linkedin.metadata.config.search;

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
}
