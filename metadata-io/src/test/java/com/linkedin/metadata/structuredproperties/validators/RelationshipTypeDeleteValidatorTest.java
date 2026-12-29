package com.linkedin.metadata.structuredproperties.validators;

import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_ENTITY_NAME;
import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_INFO_ASPECT_NAME;
import static com.linkedin.metadata.Constants.RELATIONSHIP_TYPE_KEY_ASPECT_NAME;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.Status;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.structuredproperties.validation.RelationshipTypeDeleteValidator;
import com.linkedin.structured.StructuredPropertySettings;
import com.linkedin.test.metadata.aspect.MockAspectRetriever;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCP;
import io.datahubproject.metadata.context.RetrieverContext;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;
import org.testng.annotations.Test;

public class RelationshipTypeDeleteValidatorTest {

  private static final EntityRegistry TEST_REGISTRY = new TestEntityRegistry();
  private static final EntitySpec RELATIONSHIP_TYPE_SPEC =
      TEST_REGISTRY.getEntitySpec(RELATIONSHIP_TYPE_ENTITY_NAME);

  private static final Urn RELATIONSHIP_TYPE_URN =
      UrnUtils.getUrn("urn:li:relationshipType:governedBy");
  private static final Urn PROPERTY_URN = UrnUtils.getUrn("urn:li:structuredProperty:governedBy");

  private static final RelationshipTypeDeleteValidator VALIDATOR =
      new RelationshipTypeDeleteValidator()
          .setConfig(
              AspectPluginConfig.builder()
                  .className(RelationshipTypeDeleteValidator.class.getName())
                  .enabled(true)
                  .supportedOperations(List.of("DELETE"))
                  .supportedEntityAspectNames(
                      List.of(
                          AspectPluginConfig.EntityAspectName.builder()
                              .entityName(RELATIONSHIP_TYPE_ENTITY_NAME)
                              .aspectName(RELATIONSHIP_TYPE_KEY_ASPECT_NAME)
                              .build(),
                          AspectPluginConfig.EntityAspectName.builder()
                              .entityName(RELATIONSHIP_TYPE_ENTITY_NAME)
                              .aspectName(RELATIONSHIP_TYPE_INFO_ASPECT_NAME)
                              .build()))
                  .build());

  @Test
  public void testHardDeleteWithLivePropertyIsRefused() {
    assertEquals(exceptionCount(RELATIONSHIP_TYPE_KEY_ASPECT_NAME, propertyWithStatus(null)), 1);
    assertEquals(
        exceptionCount(
            RELATIONSHIP_TYPE_KEY_ASPECT_NAME, propertyWithStatus(new Status().setRemoved(false))),
        1);
  }

  @Test
  public void testHardDeleteWithSoftDeletedPropertyIsAllowed() {
    assertEquals(
        exceptionCount(
            RELATIONSHIP_TYPE_KEY_ASPECT_NAME, propertyWithStatus(new Status().setRemoved(true))),
        0);
  }

  @Test
  public void testHardDeleteWithoutPropertyIsAllowed() {
    assertEquals(exceptionCount(RELATIONSHIP_TYPE_KEY_ASPECT_NAME, retrieverContext(Map.of())), 0);
  }

  @Test
  public void testDeletingAnotherAspectIsAllowed() {
    assertEquals(exceptionCount(RELATIONSHIP_TYPE_INFO_ASPECT_NAME, propertyWithStatus(null)), 0);
  }

  private static long exceptionCount(String aspectName, RetrieverContext context) {
    BatchItem delete =
        TestMCP.builder()
            .urn(RELATIONSHIP_TYPE_URN)
            .changeType(ChangeType.DELETE)
            .entitySpec(RELATIONSHIP_TYPE_SPEC)
            .aspectSpec(RELATIONSHIP_TYPE_SPEC.getAspectSpec(aspectName))
            .build();
    return VALIDATOR
        .validateProposed(OperationFingerprint.EMPTY, Set.of(delete), context, null)
        .count();
  }

  private static RetrieverContext propertyWithStatus(@Nullable Status status) {
    List<RecordTemplate> aspects = new ArrayList<>();
    aspects.add(
        new StructuredPropertySettings()
            .setIsRelationship(true)
            .setRelationshipType(RELATIONSHIP_TYPE_URN));
    if (status != null) {
      aspects.add(status);
    }
    return retrieverContext(Map.of(PROPERTY_URN, aspects));
  }

  private static RetrieverContext retrieverContext(Map<Urn, List<RecordTemplate>> stored) {
    SearchEntityArray hits = new SearchEntityArray();
    stored.keySet().forEach(urn -> hits.add(new SearchEntity().setEntity(urn)));
    SearchRetriever searchRetriever = mock(SearchRetriever.class);
    when(searchRetriever.scroll(
            anyList(),
            any(Filter.class),
            isNull(),
            anyInt(),
            anyList(),
            eq(SearchRetriever.RETRIEVER_SEARCH_FLAGS_NO_CACHE_ALL_VERSIONS_INCLUDE_SOFT_DELETED)))
        .thenReturn(new ScrollResult().setEntities(hits));
    MockAspectRetriever aspectRetriever = new MockAspectRetriever(stored);
    aspectRetriever.setEntityRegistry(TEST_REGISTRY);
    return RetrieverContext.builder()
        .cachingAspectRetriever(aspectRetriever)
        .searchRetriever(searchRetriever)
        .graphRetriever(mock(GraphRetriever.class))
        .build();
  }
}
