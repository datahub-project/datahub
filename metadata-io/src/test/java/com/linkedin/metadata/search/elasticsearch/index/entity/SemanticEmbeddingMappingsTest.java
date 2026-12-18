package com.linkedin.metadata.search.elasticsearch.index.entity;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.config.search.ModelEmbeddingConfig;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.models.EntitySpec;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.testng.annotations.Test;

public class SemanticEmbeddingMappingsTest {

  private static SemanticSearchConfiguration semanticFor(String... enabledEntities) {
    SemanticSearchConfiguration semantic = new SemanticSearchConfiguration();
    semantic.setEnabled(true);
    semantic.setEnabledEntities(Set.of(enabledEntities));
    semantic.setModels(Map.of("model_a", new ModelEmbeddingConfig()));
    return semantic;
  }

  private static EntitySpec spec(String name) {
    EntitySpec spec = mock(EntitySpec.class);
    when(spec.getName()).thenReturn(name);
    return spec;
  }

  @Test
  public void anIndexHoldsASemanticEntityWhenItsOnlyEntityIsEnabled() {
    assertTrue(
        SemanticEmbeddingMappings.holdsSemanticEnabledEntity(
            semanticFor("document"), List.of(spec("document"))));
    assertFalse(
        SemanticEmbeddingMappings.holdsSemanticEnabledEntity(
            semanticFor("document"), List.of(spec("dataset"))));
  }

  @Test
  public void aSearchGroupHoldsASemanticEntityWhenAnyMemberIsEnabled() {
    // The index name of a grouped index does not contain the entity name, so only the members
    // can answer.
    assertTrue(
        SemanticEmbeddingMappings.holdsSemanticEnabledEntity(
            semanticFor("document"), List.of(spec("dataset"), spec("document"), spec("chart"))));
    assertFalse(
        SemanticEmbeddingMappings.holdsSemanticEnabledEntity(
            semanticFor("document"), List.of(spec("dataset"), spec("chart"))));
  }

  @Test
  public void noIndexHoldsASemanticEntityWhenSemanticSearchIsOff() {
    SemanticSearchConfiguration disabled = semanticFor("document");
    disabled.setEnabled(false);
    assertFalse(
        SemanticEmbeddingMappings.holdsSemanticEnabledEntity(disabled, List.of(spec("document"))));
    assertFalse(
        SemanticEmbeddingMappings.holdsSemanticEnabledEntity(null, List.of(spec("document"))));
  }
}
