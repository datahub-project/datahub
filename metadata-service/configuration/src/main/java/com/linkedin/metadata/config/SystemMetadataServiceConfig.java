package com.linkedin.metadata.config;

import com.linkedin.metadata.config.shared.LimitConfig;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder(toBuilder = true)
@AllArgsConstructor
@NoArgsConstructor
public class SystemMetadataServiceConfig {
  /**
   * Backend of the {@code systemMetadataService} bean ({@code systemMetadataService.impl}). Only
   * {@code elasticsearch} is built in; an alternate implementation can be registered under another
   * value.
   */
  private String impl;

  private LimitConfig limit;
}
