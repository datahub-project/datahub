package com.linkedin.datahub.upgrade.extension;

import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Listed in {@code META-INF/spring/...TestUpgradeExtensions.imports} under test resources. */
@Configuration
class TestExtensionConfiguration {

  /** Registered only if the host context's own beans are visible when this class is processed. */
  @Bean
  @ConditionalOnBean(name = "hostBean")
  String extensionBean() {
    return "extension";
  }
}
