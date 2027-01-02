package com.linkedin.metadata.search.elasticsearch.indexbuilder;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

import com.linkedin.data.schema.annotation.PathSpecBasedSchemaAnnotationVisitor;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.models.registry.ConfigEntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder.IndexMapping;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MultiEntityMappingsBuilder;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingModes;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.opensearch.common.settings.Settings;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * A tombstone never forces a Search V3 reindex: the shared mapping comparison ignores the live
 * mappings of retired aspects and of a retired entity type's aspects, whatever the unknown-data
 * tolerance says. The mappings are built by the V3 mapping builder from registries before and after
 * the retirement.
 */
public class RetiredAspectMappingsTest {

  private static final String V3_INDEX = "entityindex_v3";

  private static final String DATASET =
      """
        - name: dataset
          keyAspect: datasetKey
          aspects:
            - status
            - datasetProperties
      """;

  private static final String DATASET_WITHOUT_PROPERTIES =
      """
        - name: dataset
          keyAspect: datasetKey
          aspects:
            - status
      """;

  private static final String CHART =
      """
        - name: chart
          keyAspect: chartKey
          aspects:
            - chartInfo
      """;

  private static final ConfigEntityRegistry BEFORE = registry(DATASET + CHART, "");

  @BeforeClass
  public void disableAssert() {
    // Building specs from PDL trips an assert in Pegasus' annotation visitor.
    PathSpecBasedSchemaAnnotationVisitor.class
        .getClassLoader()
        .setClassAssertionStatus(PathSpecBasedSchemaAnnotationVisitor.class.getName(), false);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testRetiringAnEntityTypeIsNoMappingChange(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    EntityRegistry after = registry(DATASET, "retired:\n  entities:\n    - chart\n");

    ReindexConfig config = compare(BEFORE, after);

    assertFalse(config.requiresApplyMappings());
    assertFalse(config.requiresReindex());
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testRetiringAnAspectIsNoMappingChange(UnknownDataHandlingModes.Mode mode) {
    mode.use();
    EntityRegistry after =
        registry(
            DATASET_WITHOUT_PROPERTIES + CHART,
            "retired:\n  aspects:\n    - {entity: dataset, name: datasetProperties}\n");

    ReindexConfig config = compare(BEFORE, after);

    assertFalse(config.requiresApplyMappings());
    assertFalse(config.requiresReindex());
  }

  @Test
  public void testRemovingAnEntityTypeWithoutATombstoneStillReindexes() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    EntityRegistry after = registry(DATASET, "");

    // As before tombstones: the removed type's aspects are a mapping change.
    assertTrue(compare(BEFORE, after).requiresReindex());
  }

  @Test
  public void testRegistryWithoutTombstonesComparesAsBefore() {
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    EntityRegistry after = registry(DATASET, "");
    Map<String, Object> current = properties(BEFORE);
    Map<String, Object> target = properties(after);

    assertSame(RetiredAspectMappings.of(after), RetiredAspectMappings.NONE);
    assertSame(
        ReindexConfig.withoutRetiredAspects(
            V3_INDEX, current, target, RetiredAspectMappings.of(after)),
        current);
    ReindexConfig withoutTombstones = compare(BEFORE, after);
    ReindexConfig builderDefault =
        baseBuilder(mappings(BEFORE), mappings(after)).enableIndexMappingsReindex(true).build();
    assertEquals(withoutTombstones.requiresApplyMappings(), builderDefault.requiresApplyMappings());
    assertEquals(withoutTombstones.requiresReindex(), builderDefault.requiresReindex());
    assertEquals(withoutTombstones.targetStateHash(), builderDefault.targetStateHash());
  }

  @Test
  public void testAspectCountsAsRetiredOnlyWhenNothingRegistersItAndATombstoneAccountsForIt() {
    EntityRegistry entityTypeRetired = mock(EntityRegistry.class);
    when(entityTypeRetired.getRetiredNames())
        .thenReturn(registry(DATASET, "retired:\n  entities:\n    - chart\n").getRetiredNames());
    when(entityTypeRetired.getAspectSpecs()).thenReturn(BEFORE.getAspectSpecs());
    RetiredAspectMappings retiredType = RetiredAspectMappings.of(entityTypeRetired);

    // An aspect some entity type still registers (e.g. one that stopped being searchable) is a
    // change; one nothing registers is accounted for by the retired entity type.
    assertFalse(retiredType.mayKeep("chartInfo"));
    assertTrue(retiredType.mayKeep("constraintInfo"));

    RetiredAspectMappings retiredAspect =
        RetiredAspectMappings.of(
            registry(
                DATASET_WITHOUT_PROPERTIES,
                "retired:\n  aspects:\n    - {entity: dataset, name: datasetProperties}\n"));

    assertTrue(retiredAspect.mayKeep("datasetProperties"));
    assertTrue(retiredAspect.mayKeep("DatasetProperties"));
    // Without an entity-type tombstone, only the retired aspect's name is accounted for.
    assertFalse(retiredAspect.mayKeep("chartInfo"));
  }

  private static ReindexConfig compare(EntityRegistry before, EntityRegistry after) {
    return baseBuilder(mappings(before), mappings(after))
        .enableIndexMappingsReindex(true)
        .retiredAspectMappings(RetiredAspectMappings.of(after))
        .build();
  }

  private static ReindexConfig.ReindexConfigBuilder baseBuilder(
      Map<String, Object> current, Map<String, Object> target) {
    return ReindexConfig.builder()
        .name(V3_INDEX)
        .exists(true)
        .currentMappings(current)
        .targetMappings(target)
        .currentSettings(Settings.EMPTY)
        .targetSettings(new HashMap<>());
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> properties(EntityRegistry registry) {
    return (Map<String, Object>) mappings(registry).get(ESUtils.PROPERTIES);
  }

  private static Map<String, Object> mappings(EntityRegistry registry) {
    EntityIndexVersionConfiguration v3 = mock(EntityIndexVersionConfiguration.class);
    when(v3.isEnabled()).thenReturn(true);
    EntityIndexConfiguration entityIndex = mock(EntityIndexConfiguration.class);
    when(entityIndex.getV3()).thenReturn(v3);
    when(entityIndex.getSemanticSearch()).thenReturn(new SemanticSearchConfiguration());
    try {
      List<IndexMapping> mappings =
          List.copyOf(
              new MultiEntityMappingsBuilder(
                      entityIndex, null, ESUtils.KEYWORD_MAXLENGTH, List.of(), false)
                  .getIndexMappings(
                      TestOperationContexts.systemContextNoSearchAuthorization(registry)));
      return mappings.get(0).getMappings();
    } catch (java.io.IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private static ConfigEntityRegistry registry(String entities, String retired) {
    String yaml = "id: test\nentities:\n" + entities + retired;
    return new ConfigEntityRegistry(
        new ByteArrayInputStream(yaml.getBytes(StandardCharsets.UTF_8)));
  }
}
