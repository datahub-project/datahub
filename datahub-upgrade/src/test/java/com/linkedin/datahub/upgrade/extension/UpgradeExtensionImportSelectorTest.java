package com.linkedin.datahub.upgrade.extension;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.testng.annotations.Test;

public class UpgradeExtensionImportSelectorTest {

  @Test
  public void testListedConfigurationLoadsAfterHostConfiguration() {
    try (AnnotationConfigApplicationContext context =
        new AnnotationConfigApplicationContext(TestMarkedHost.class)) {
      assertTrue(context.containsBean(TestExtensionConfiguration.class.getName()));
      // Present only because the deferred import sees the host's beans.
      assertTrue(context.containsBean("extensionBean"));
    }
  }

  @Test
  public void testMarkerWithoutImportsFileImportsNothing() {
    try (AnnotationConfigApplicationContext marked =
            new AnnotationConfigApplicationContext(UnlistedMarkedHost.class);
        AnnotationConfigApplicationContext unmarked =
            new AnnotationConfigApplicationContext(UnmarkedHost.class)) {
      assertEquals(marked.getBeanDefinitionCount(), unmarked.getBeanDefinitionCount());
    }
  }

  /** No {@code .imports} file exists for this marker. */
  @Retention(RetentionPolicy.RUNTIME)
  @Import(UpgradeExtensionImportSelector.class)
  @interface UnlistedExtensions {}

  @Configuration
  @TestUpgradeExtensions
  static class TestMarkedHost {
    @Bean
    String hostBean() {
      return "host";
    }
  }

  @Configuration
  @UnlistedExtensions
  static class UnlistedMarkedHost {
    @Bean
    String hostBean() {
      return "host";
    }
  }

  @Configuration
  static class UnmarkedHost {
    @Bean
    String hostBean() {
      return "host";
    }
  }
}
