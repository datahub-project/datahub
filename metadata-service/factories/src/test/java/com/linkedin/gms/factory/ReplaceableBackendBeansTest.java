package com.linkedin.gms.factory;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.gms.factory.common.SystemMetadataServiceFactory;
import com.linkedin.gms.factory.datahubusage.DataHubUsageServiceFactory;
import com.linkedin.gms.factory.graphql.AnalyticsServiceFactory;
import com.linkedin.gms.factory.recommendation.candidatesource.MostPopularCandidateSourceFactory;
import com.linkedin.gms.factory.recommendation.candidatesource.RecentlyEditedCandidateSourceFactory;
import com.linkedin.gms.factory.recommendation.candidatesource.RecentlySearchedCandidateSourceFactory;
import com.linkedin.gms.factory.recommendation.candidatesource.RecentlyViewedCandidateSourceFactory;
import com.linkedin.gms.factory.timeseries.TimeseriesAspectServiceFactory;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Each replaceable service is selected by one {@code *.impl} property. The Elasticsearch beans
 * register when it is absent or {@code elasticsearch}, and step aside for any other value so an
 * alternate implementation can register beans of the same name.
 *
 * <p>Beans are lazy so only the conditions are exercised, not the Elasticsearch wiring.
 */
public class ReplaceableBackendBeansTest {

  @DataProvider(name = "services")
  public Object[][] services() {
    return new Object[][] {
      {
        "timeseriesAspectService.impl",
        new Class<?>[] {TimeseriesAspectServiceFactory.class},
        new String[] {"timeseriesAspectService", "elasticSearchTimeseriesAspectService"},
        new String[] {}
      },
      {
        "systemMetadataService.impl",
        new Class<?>[] {SystemMetadataServiceFactory.class},
        new String[] {"systemMetadataService"},
        // Injected by name for Elasticsearch task status.
        new String[] {"elasticSearchSystemMetadataService", "esSystemMetadataDAO"}
      },
      {
        "platformAnalytics.usageEvents.impl",
        new Class<?>[] {
          DataHubUsageServiceFactory.class,
          AnalyticsServiceFactory.class,
          RecentlyViewedCandidateSourceFactory.class,
          RecentlyEditedCandidateSourceFactory.class,
          MostPopularCandidateSourceFactory.class,
          RecentlySearchedCandidateSourceFactory.class
        },
        new String[] {
          "dataHubUsageService",
          "analyticsService",
          "recentlyViewedCandidateSource",
          "recentlyEditedCandidateSource",
          "mostPopularCandidateSource",
          "recentlySearchedCandidateSource"
        },
        new String[] {}
      },
    };
  }

  @Test(dataProvider = "services")
  public void testElasticsearchBeansRegisterWhenPropertyIsAbsent(
      String property, Class<?>[] configurations, String[] gated, String[] retained) {
    lazy(new ApplicationContextRunner(), configurations)
        .run(
            context -> {
              assertBeans(context, gated, true);
              assertBeans(context, retained, true);
            });
  }

  @Test(dataProvider = "services")
  public void testShippedDefaultSelectsElasticsearch(
      String property, Class<?>[] configurations, String[] gated, String[] retained) {
    lazy(ProductionConfigContextRunner.create(), configurations)
        .run(context -> assertBeans(context, gated, true));
  }

  @Test(dataProvider = "services")
  public void testElasticsearchBeansStepAsideForAnotherValue(
      String property, Class<?>[] configurations, String[] gated, String[] retained) {
    lazy(new ApplicationContextRunner(), configurations)
        .withPropertyValues(property + "=custom")
        .run(
            context -> {
              assertBeans(context, gated, false);
              assertBeans(context, retained, true);
            });
  }

  private static ApplicationContextRunner lazy(
      ApplicationContextRunner runner, Class<?>[] configurations) {
    // Unlike LazyInitializationBeanFactoryPostProcessor, this also defers
    // SmartInitializingSingleton
    // beans, such as the entity registry's plugin refresh, so no factory method runs.
    return runner
        .withInitializer(
            context ->
                context.addBeanFactoryPostProcessor(
                    beanFactory -> {
                      for (String name : beanFactory.getBeanDefinitionNames()) {
                        beanFactory.getBeanDefinition(name).setLazyInit(true);
                      }
                    }))
        .withUserConfiguration(configurations);
  }

  private static void assertBeans(
      ApplicationContext context, String[] beanNames, boolean expectedPresent) {
    for (String beanName : beanNames) {
      if (expectedPresent) {
        assertTrue(context.containsBean(beanName), beanName + " should be registered");
      } else {
        assertFalse(context.containsBean(beanName), beanName + " should step aside");
      }
    }
  }
}
