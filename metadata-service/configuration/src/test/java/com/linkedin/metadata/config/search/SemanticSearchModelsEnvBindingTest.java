package com.linkedin.metadata.config.search;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;

import java.util.Map;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.MapPropertySource;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.io.ClassPathResource;
import org.testng.annotations.Test;

/**
 * Every model in {@code semanticSearch.models} gets a field in each semantic index, used or not, so
 * one model with a hard-coded engine is enough to break index creation on a cluster that does not
 * support it (faiss with cosinesimil needs OpenSearch 2.19+).
 */
public class SemanticSearchModelsEnvBindingTest {

  private static final String MODELS_PREFIX = "elasticsearch.entity-index.semantic-search.models";

  private static Map<String, ModelEmbeddingConfig> bindModelsWithEnv(Map<String, Object> env) {
    StandardEnvironment environment = new StandardEnvironment();
    environment
        .getPropertySources()
        .remove(StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME);
    environment
        .getPropertySources()
        .remove(StandardEnvironment.SYSTEM_PROPERTIES_PROPERTY_SOURCE_NAME);
    if (!env.isEmpty()) {
      environment.getPropertySources().addFirst(new MapPropertySource("test-env", env));
    }
    try {
      new YamlPropertySourceLoader()
          .load("application", new ClassPathResource("application.yaml"))
          .forEach(environment.getPropertySources()::addLast);
    } catch (Exception e) {
      throw new IllegalStateException("failed to load application.yaml", e);
    }
    return Binder.get(environment)
        .bind(MODELS_PREFIX, Bindable.mapOf(String.class, ModelEmbeddingConfig.class))
        .get();
  }

  @Test
  public void testEveryModelDefaultsToFaiss() {
    Map<String, ModelEmbeddingConfig> models = bindModelsWithEnv(Map.of());
    assertFalse(models.isEmpty());
    models.forEach((name, model) -> assertEquals(model.getKnnEngine(), "faiss", name));
  }

  @Test
  public void testEveryModelFollowsKnnEngineEnv() {
    Map<String, ModelEmbeddingConfig> models =
        bindModelsWithEnv(Map.of("ELASTICSEARCH_SEMANTIC_KNN_ENGINE", "lucene"));
    assertFalse(models.isEmpty());
    models.forEach((name, model) -> assertEquals(model.getKnnEngine(), "lucene", name));
  }
}
