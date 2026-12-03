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

  @Test
  public void testEveryModelFollowsKnnEngineEnv() throws Exception {
    StandardEnvironment environment = new StandardEnvironment();
    environment
        .getPropertySources()
        .addFirst(
            new MapPropertySource(
                "test-env", Map.of("ELASTICSEARCH_SEMANTIC_KNN_ENGINE", "lucene")));
    new YamlPropertySourceLoader()
        .load("application", new ClassPathResource("application.yaml"))
        .forEach(environment.getPropertySources()::addLast);

    Map<String, ModelEmbeddingConfig> models =
        Binder.get(environment)
            .bind(
                "elasticsearch.entity-index.semantic-search.models",
                Bindable.mapOf(String.class, ModelEmbeddingConfig.class))
            .get();

    assertFalse(models.isEmpty());
    models.forEach((name, model) -> assertEquals(model.getKnnEngine(), "lucene", name));
  }
}
