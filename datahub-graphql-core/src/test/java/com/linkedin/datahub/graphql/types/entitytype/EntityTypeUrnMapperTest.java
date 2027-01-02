package com.linkedin.datahub.graphql.types.entitytype;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.*;

import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.RetiredNames;
import com.linkedin.metadata.models.registry.TombstoneOrigin;
import com.linkedin.metadata.models.registry.config.Retired;
import com.linkedin.metadata.models.registry.config.RetiredAspect;
import com.linkedin.metadata.models.registry.config.RetiredEntity;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingModes;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import io.datahubproject.metadata.context.OperationContext;
import java.util.Arrays;
import java.util.List;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class EntityTypeUrnMapperTest {

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test
  public void testGetName() throws Exception {
    assertEquals(
        EntityTypeUrnMapper.getName("urn:li:entityType:datahub.dataset"),
        Constants.DATASET_ENTITY_NAME);
  }

  @Test
  public void testGetEntityType() throws Exception {
    assertEquals(
        EntityTypeUrnMapper.getEntityType("urn:li:entityType:datahub.dataset"), EntityType.DATASET);
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testGetEntityTypeOrOther(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    // A registry that retired nothing maps exactly as no request does.
    for (QueryContext context : Arrays.asList(null, contextRetiring(RetiredNames.EMPTY))) {
      assertEquals(
          EntityTypeUrnMapper.getEntityTypeOrOther(context, "urn:li:entityType:datahub.dataset"),
          EntityType.DATASET);
      if (!mode.toleratesUnknownEntityAspect()) {
        // As before: an entity type this build doesn't know fails.
        assertThrows(
            IllegalArgumentException.class,
            () ->
                EntityTypeUrnMapper.getEntityTypeOrOther(
                    context, "urn:li:entityType:datahub.entityFromNewerBuild"));
        continue;
      }
      assertEquals(
          EntityTypeUrnMapper.getEntityTypeOrOther(
              context, "urn:li:entityType:datahub.entityFromNewerBuild"),
          EntityType.OTHER);
    }
  }

  @Test
  public void testGetEntityTypeUrn() throws Exception {
    assertEquals(
        EntityTypeUrnMapper.getEntityTypeUrn(Constants.DATASET_ENTITY_NAME),
        "urn:li:entityType:datahub.dataset");
  }

  @Test
  public void testMetricRoundTrip() throws Exception {
    final String metricUrn = "urn:li:entityType:datahub.metric";
    assertEquals(EntityTypeUrnMapper.getName(metricUrn), Constants.METRIC_ENTITY_NAME);
    assertEquals(EntityTypeUrnMapper.getEntityType(metricUrn), EntityType.METRIC);
    assertEquals(EntityTypeUrnMapper.getEntityTypeUrn(Constants.METRIC_ENTITY_NAME), metricUrn);
  }

  @Test
  public void testSemanticModelRoundTrip() throws Exception {
    final String semanticModelUrn = "urn:li:entityType:datahub.semanticModel";
    assertEquals(
        EntityTypeUrnMapper.getName(semanticModelUrn), Constants.SEMANTIC_MODEL_ENTITY_NAME);
    assertEquals(EntityTypeUrnMapper.getEntityType(semanticModelUrn), EntityType.SEMANTIC_MODEL);
    assertEquals(
        EntityTypeUrnMapper.getEntityTypeUrn(Constants.SEMANTIC_MODEL_ENTITY_NAME),
        semanticModelUrn);
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testRetiredEntityTypeIsOther(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    QueryContext context = contextRetiring(retiredEntities("dataset", "legacyEntity"));

    // A retired type this build still maps, under both urn spellings, and one it never knew.
    assertEquals(
        EntityTypeUrnMapper.getEntityTypeOrOther(context, "urn:li:entityType:datahub.dataset"),
        EntityType.OTHER);
    assertEquals(
        EntityTypeUrnMapper.getEntityTypeOrOther(context, "urn:li:entityType:dataset"),
        EntityType.OTHER);
    assertEquals(
        EntityTypeUrnMapper.getEntityTypeOrOther(context, "urn:li:entityType:datahub.legacyEntity"),
        EntityType.OTHER);
    assertEquals(
        EntityTypeUrnMapper.getEntityTypeOrOther(context, "urn:li:entityType:datahub.chart"),
        EntityType.CHART);
  }

  @Test
  public void testMapsStoredEntityTypesToOther() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    assertFalse(EntityTypeUrnMapper.mapsStoredEntityTypesToOther(null));
    assertFalse(
        EntityTypeUrnMapper.mapsStoredEntityTypesToOther(contextRetiring(RetiredNames.EMPTY)));
    // A retired aspect doesn't make any entity type OTHER.
    assertFalse(
        EntityTypeUrnMapper.mapsStoredEntityTypesToOther(
            contextRetiring(
                RetiredNames.of(
                    new Retired(
                        null, List.of(new RetiredAspect("dataset", "legacyAspect", null, null))),
                    TombstoneOrigin.CORE))));
    assertTrue(
        EntityTypeUrnMapper.mapsStoredEntityTypesToOther(
            contextRetiring(retiredEntities("legacyEntity"))));

    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    assertTrue(EntityTypeUrnMapper.mapsStoredEntityTypesToOther(null));
  }

  private static RetiredNames retiredEntities(String... names) {
    return RetiredNames.of(
        new Retired(Arrays.stream(names).map(RetiredEntity::fromName).toList(), null),
        TombstoneOrigin.CORE);
  }

  private static QueryContext contextRetiring(RetiredNames retiredNames) {
    EntityRegistry entityRegistry = mock(EntityRegistry.class);
    when(entityRegistry.getRetiredNames()).thenReturn(retiredNames);
    OperationContext opContext = mock(OperationContext.class);
    when(opContext.getEntityRegistry()).thenReturn(entityRegistry);
    QueryContext context = mock(QueryContext.class);
    when(context.getOperationContext()).thenReturn(opContext);
    return context;
  }
}
