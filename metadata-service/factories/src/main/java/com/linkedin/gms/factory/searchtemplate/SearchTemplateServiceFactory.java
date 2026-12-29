package com.linkedin.gms.factory.searchtemplate;

import com.linkedin.entity.client.SystemEntityClient;
import com.linkedin.metadata.service.SearchTemplateService;
import javax.annotation.Nonnull;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Scope;

@Configuration
public class SearchTemplateServiceFactory {

  @Bean(name = "searchTemplateService")
  @Scope("singleton")
  @Nonnull
  protected SearchTemplateService getInstance(final SystemEntityClient entityClient) {
    return new SearchTemplateService(entityClient);
  }
}
