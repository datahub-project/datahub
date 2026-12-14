package com.linkedin.datahub.upgrade.extension;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Listed in {@code META-INF/spring/...CleanupExtensions.imports} under test resources. Gated by
 * {@link #ENABLED_PROPERTY} so other {@code -u Cleanup} context tests are unaffected.
 */
@Configuration
@ConditionalOnProperty(
    name = TestCleanupExtensionConfiguration.ENABLED_PROPERTY,
    havingValue = "true")
public class TestCleanupExtensionConfiguration {

  public static final String ENABLED_PROPERTY = "test.upgrade-extension.enabled";

  public static final String BEAN_NAME = "testCleanupExtensionBean";

  @Bean(name = BEAN_NAME)
  public String testCleanupExtensionBean() {
    return "cleanup-extension";
  }
}
