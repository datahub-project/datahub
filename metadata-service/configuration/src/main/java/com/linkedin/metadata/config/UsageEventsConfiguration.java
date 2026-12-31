package com.linkedin.metadata.config;

import lombok.Data;

/** DataHub usage events configuration ({@code platformAnalytics.usageEvents.*}). */
@Data
public class UsageEventsConfiguration {
  /**
   * Backend that stores and queries DataHub usage events ({@code
   * platformAnalytics.usageEvents.impl}): the MAE consumer's usage event indexer, the analytics
   * service, the usage-based recommendation sources and the usage event service. Only {@code
   * elasticsearch} is built in; an alternate implementation can be registered under another value.
   */
  private String impl;
}
