package com.linkedin.gms.factory.searchtemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.service.SearchTemplateService;
import io.datahubproject.test.wiring.WiringCoverage;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.testng.annotations.Test;

/** Loads {@link SearchTemplateServiceFactory} so the wiring ratchet records it. */
public class SearchTemplateServiceFactoryTest {

  private final ApplicationContextRunner runner =
      new ApplicationContextRunner()
          .withInitializer(WiringCoverage.initializer())
          .withUserConfiguration(SearchTemplateServiceFactory.class)
          .withBean(SystemEntityClient.class, () -> mock(SystemEntityClient.class));

  @Test
  public void createsSearchTemplateServiceFromTheSystemEntityClient() {
    runner.run(
        context ->
            assertThat(context)
                .hasNotFailed()
                .hasSingleBean(SearchTemplateService.class)
                .hasBean("searchTemplateService"));
  }
}
