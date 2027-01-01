package com.linkedin.metadata.structuredproperties.hooks;

import static com.linkedin.metadata.Constants.IF_ENTITY_EXISTS_HEADER_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_KEY_ASPECT_NAME;
import static com.linkedin.metadata.utils.CriterionUtils.buildExistsCriterion;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.datahub.context.OperationFingerprint;
import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.entity.Aspect;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.batch.MCPItem;
import com.linkedin.metadata.aspect.batch.PatchMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingModes;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.metadata.utils.metrics.CascadeOperationContext;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.test.metadata.aspect.TestEntityRegistry;
import com.linkedin.test.metadata.aspect.batch.TestMCL;
import io.datahubproject.metadata.context.RetrieverContext;
import jakarta.json.Json;
import jakarta.json.JsonPatch;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class PropertyDefinitionDeleteSideEffectTest {

  private static final EntityRegistry TEST_REGISTRY = new TestEntityRegistry();
  private static final AspectPluginConfig TEST_PLUGIN_CONFIG =
      AspectPluginConfig.builder()
          .className(PropertyDefinitionDeleteSideEffect.class.getName())
          .enabled(true)
          .supportedOperations(List.of("DELETE"))
          .supportedEntityAspectNames(
              List.of(
                  AspectPluginConfig.EntityAspectName.builder()
                      .entityName("structuredProperty")
                      .aspectName(STRUCTURED_PROPERTY_KEY_ASPECT_NAME)
                      .build(),
                  AspectPluginConfig.EntityAspectName.builder()
                      .entityName("structuredProperty")
                      .aspectName(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)
                      .build()))
          .build();

  private static final Urn TEST_PROPERTY_URN =
      UrnUtils.getUrn("urn:li:structuredProperty:io.acryl.privacy.retentionTime");
  private static final StructuredPropertyDefinition TEST_PROPERTY_DEFINITION =
      new StructuredPropertyDefinition()
          .setValueType(UrnUtils.getUrn("urn:li:type:datahub.string"))
          .setVersion("00000000000001")
          .setEntityTypes(
              new UrnArray(List.of(UrnUtils.getUrn("urn:li:entityType:datahub.dataset"))))
          .setQualifiedName("io.acryl.privacy.retentionTime");
  private static final Urn TEST_DATASET_URN =
      UrnUtils.getUrn(
          "urn:li:dataset:(urn:li:dataPlatform:postgres,calm-pagoda-323403.jaffle_shop.customers,PROD)");
  private CachingAspectRetriever mockAspectRetriever;
  private SearchRetriever mockSearchRetriever;
  private RetrieverContext retrieverContext;

  @BeforeMethod
  public void tolerateUnknownDataByDefault() {
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
  }

  @AfterMethod
  public void resetUnknownDataHandling() {
    UnknownDataHandlingsForTests.reset();
  }

  @BeforeMethod
  public void setup() {
    mockAspectRetriever = mock(CachingAspectRetriever.class);
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(TEST_REGISTRY);
    when(mockAspectRetriever.getLatestAspectObject(
            any(OperationFingerprint.class),
            eq(TEST_PROPERTY_URN),
            eq(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)))
        .thenReturn(new Aspect(TEST_PROPERTY_DEFINITION.data()));

    mockSearchRetriever = mock(SearchRetriever.class);
    ScrollResult scrollResult = new ScrollResult();
    scrollResult.setPageSize(1);
    scrollResult.setNumEntities(1);
    scrollResult.setEntities(
        new SearchEntityArray(List.of(new SearchEntity().setEntity(TEST_DATASET_URN))));
    when(mockSearchRetriever.scroll(
            eq(List.of("dataset")), eq(expectedFilter()), nullable(String.class), anyInt()))
        .thenReturn(scrollResult);

    retrieverContext =
        RetrieverContext.builder()
            .searchRetriever(mockSearchRetriever)
            .cachingAspectRetriever(mockAspectRetriever)
            .graphRetriever(GraphRetriever.EMPTY)
            .build();
  }

  @Test
  public void testDeletePropertyKey() {
    PropertyDefinitionDeleteSideEffect test = new PropertyDefinitionDeleteSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);

    List<MCPItem> result =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCL.builder()
                        .changeType(ChangeType.DELETE)
                        .urn(TEST_PROPERTY_URN)
                        .entitySpec(TEST_REGISTRY.getEntitySpec("structuredProperty"))
                        .aspectSpec(
                            TEST_REGISTRY
                                .getEntitySpec("structuredProperty")
                                .getAspectSpec(STRUCTURED_PROPERTY_KEY_ASPECT_NAME))
                        .build()),
                retrieverContext)
            .collect(Collectors.toList());

    assertEquals(1, result.size());

    verify(mockAspectRetriever, times(1))
        .getLatestAspectObject(
            any(OperationFingerprint.class),
            eq(TEST_PROPERTY_URN),
            eq(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME));
    verify(mockSearchRetriever, times(1))
        .scroll(eq(List.of("dataset")), eq(expectedFilter()), nullable(String.class), anyInt());

    JsonPatch expectedPatch =
        Json.createPatchBuilder().remove("/properties/" + TEST_PROPERTY_URN).build();
    assertEquals(((PatchMCP) result.get(0)).getPatch(), expectedPatch);
    assertEquals(result.get(0).getHeader(IF_ENTITY_EXISTS_HEADER_NAME), Optional.of("true"));
    assertTrue(
        result
            .get(0)
            .getMetadataChangeProposal()
            .getSystemMetadata()
            .getProperties()
            .containsKey(CascadeOperationContext.SYSTEM_METADATA_CASCADE_ID_KEY));
  }

  @Test
  public void testDeletePropertyKeyWithoutDefinitionSkipsCleanup() {
    PropertyDefinitionDeleteSideEffect test = new PropertyDefinitionDeleteSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);

    when(mockAspectRetriever.getLatestAspectObject(
            any(OperationFingerprint.class),
            eq(TEST_PROPERTY_URN),
            eq(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)))
        .thenReturn(null);

    List<MCPItem> result =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCL.builder()
                        .changeType(ChangeType.DELETE)
                        .urn(TEST_PROPERTY_URN)
                        .entitySpec(TEST_REGISTRY.getEntitySpec("structuredProperty"))
                        .aspectSpec(
                            TEST_REGISTRY
                                .getEntitySpec("structuredProperty")
                                .getAspectSpec(STRUCTURED_PROPERTY_KEY_ASPECT_NAME))
                        .build()),
                retrieverContext)
            .collect(Collectors.toList());

    assertEquals(0, result.size());
    verify(mockSearchRetriever, times(0)).scroll(any(), any(), nullable(String.class), anyInt());
  }

  @Test
  public void testDeletePropertyDefinition() {
    PropertyDefinitionDeleteSideEffect test = new PropertyDefinitionDeleteSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);

    List<MCPItem> result =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCL.builder()
                        .changeType(ChangeType.DELETE)
                        .urn(TEST_PROPERTY_URN)
                        .entitySpec(TEST_REGISTRY.getEntitySpec("structuredProperty"))
                        .aspectSpec(
                            TEST_REGISTRY
                                .getEntitySpec("structuredProperty")
                                .getAspectSpec(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME))
                        .previousRecordTemplate(TEST_PROPERTY_DEFINITION)
                        .build()),
                retrieverContext)
            .collect(Collectors.toList());

    assertEquals(1, result.size());

    verify(mockAspectRetriever, times(0))
        .getLatestAspectObject(any(OperationFingerprint.class), any(), any());
    verify(mockAspectRetriever, times(0))
        .getLatestAspectObjects(any(OperationFingerprint.class), any(), any());
    verify(mockSearchRetriever, times(1))
        .scroll(eq(List.of("dataset")), eq(expectedFilter()), nullable(String.class), anyInt());

    JsonPatch expectedPatch =
        Json.createPatchBuilder().remove("/properties/" + TEST_PROPERTY_URN).build();
    assertEquals(((PatchMCP) result.get(0)).getPatch(), expectedPatch);
    // Search can still list a carrier deleted since; the patch must not re-create it.
    assertEquals(result.get(0).getHeader(IF_ENTITY_EXISTS_HEADER_NAME), Optional.of("true"));
  }

  @Test
  public void testDeletePropertyDefinitionSkipsEntityTypesUnknownToRegistry() throws Exception {
    // After a version rollback a definition can list entity types only a newer build knows.
    // Searching them would fail the whole scroll, so only known types are searched, and a hit of
    // an unknown type is not patched.
    StructuredPropertyDefinition definition =
        new StructuredPropertyDefinition(TEST_PROPERTY_DEFINITION.data().copy())
            .setEntityTypes(
                new UrnArray(
                    List.of(
                        UrnUtils.getUrn("urn:li:entityType:datahub.dataset"),
                        UrnUtils.getUrn("urn:li:entityType:datahub.entityFromNewerBuild"))));
    ScrollResult scrollResult = new ScrollResult();
    scrollResult.setPageSize(2);
    scrollResult.setNumEntities(2);
    scrollResult.setEntities(
        new SearchEntityArray(
            List.of(
                new SearchEntity().setEntity(TEST_DATASET_URN),
                new SearchEntity().setEntity(UrnUtils.getUrn("urn:li:entityFromNewerBuild:abc")))));
    when(mockSearchRetriever.scroll(
            eq(List.of("dataset")), eq(expectedFilter()), nullable(String.class), anyInt()))
        .thenReturn(scrollResult);

    List<MCPItem> result = runDefinitionDelete(definition);

    verify(mockSearchRetriever, times(1))
        .scroll(eq(List.of("dataset")), eq(expectedFilter()), nullable(String.class), anyInt());
    assertEquals(result.size(), 1);
    assertEquals(result.get(0).getUrn(), TEST_DATASET_URN);
  }

  @Test
  public void testDeletePropertyDefinitionSkipsHitsWhoseKeyNestsAnUnknownEntityType()
      throws Exception {
    // A schema field keyed on an entity only a newer build registered can't be patched here; its
    // patch would fail the whole cleanup, leaving the property on the known carriers too.
    Urn knownField = UrnUtils.getUrn("urn:li:schemaField:(" + TEST_DATASET_URN + ",col_known)");
    Urn newerField =
        UrnUtils.getUrn("urn:li:schemaField:(urn:li:entityFromNewerBuild:abc,col_newer)");
    StructuredPropertyDefinition definition =
        new StructuredPropertyDefinition(TEST_PROPERTY_DEFINITION.data().copy())
            .setEntityTypes(
                new UrnArray(
                    List.of(
                        UrnUtils.getUrn("urn:li:entityType:datahub.dataset"),
                        UrnUtils.getUrn("urn:li:entityType:datahub.schemaField"))));
    ScrollResult scrollResult = new ScrollResult();
    scrollResult.setPageSize(3);
    scrollResult.setNumEntities(3);
    scrollResult.setEntities(
        new SearchEntityArray(
            List.of(
                new SearchEntity().setEntity(TEST_DATASET_URN),
                new SearchEntity().setEntity(newerField),
                new SearchEntity().setEntity(knownField))));
    when(mockSearchRetriever.scroll(any(), eq(expectedFilter()), nullable(String.class), anyInt()))
        .thenReturn(scrollResult);

    List<MCPItem> result = runDefinitionDelete(definition);

    assertEquals(
        result.stream().map(MCPItem::getUrn).toList(), List.of(TEST_DATASET_URN, knownField));
  }

  @Test
  public void testDeletePropertyDefinitionWithOnlyUnknownEntityTypesDoesNotScroll()
      throws Exception {
    // An empty type list must not reach the scroll, where it would search every entity type.
    StructuredPropertyDefinition definition =
        new StructuredPropertyDefinition(TEST_PROPERTY_DEFINITION.data().copy())
            .setEntityTypes(
                new UrnArray(
                    List.of(UrnUtils.getUrn("urn:li:entityType:datahub.entityFromNewerBuild"))));

    List<MCPItem> result = runDefinitionDelete(definition);

    assertEquals(result.size(), 0);
    verify(mockSearchRetriever, times(0)).scroll(any(), any(), nullable(String.class), anyInt());
  }

  @Test
  public void testPatchPathEscapesSlashAndTildeInPropertyUrn() {
    Urn awkwardUrn = UrnUtils.getUrn("urn:li:structuredProperty:io.acryl.privacy/retention~Time");
    when(mockAspectRetriever.getLatestAspectObject(
            any(OperationFingerprint.class),
            eq(awkwardUrn),
            eq(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME)))
        .thenReturn(new Aspect(TEST_PROPERTY_DEFINITION.data()));
    PropertyDefinitionDeleteSideEffect test = new PropertyDefinitionDeleteSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);

    List<MCPItem> result =
        test.postMCPSideEffect(
                OperationFingerprint.EMPTY,
                Set.of(
                    TestMCL.builder()
                        .changeType(ChangeType.DELETE)
                        .urn(awkwardUrn)
                        .entitySpec(TEST_REGISTRY.getEntitySpec("structuredProperty"))
                        .aspectSpec(
                            TEST_REGISTRY
                                .getEntitySpec("structuredProperty")
                                .getAspectSpec(STRUCTURED_PROPERTY_KEY_ASPECT_NAME))
                        .build()),
                retrieverContext)
            .collect(Collectors.toList());

    assertEquals(result.size(), 1);
    JsonPatch expectedPatch =
        Json.createPatchBuilder()
            .remove("/properties/urn:li:structuredProperty:io.acryl.privacy~1retention~0Time")
            .build();
    assertEquals(((PatchMCP) result.get(0)).getPatch(), expectedPatch);
  }

  private List<MCPItem> runDefinitionDelete(StructuredPropertyDefinition definition) {
    PropertyDefinitionDeleteSideEffect test = new PropertyDefinitionDeleteSideEffect();
    test.setConfig(TEST_PLUGIN_CONFIG);
    return test.postMCPSideEffect(
            OperationFingerprint.EMPTY,
            Set.of(
                TestMCL.builder()
                    .changeType(ChangeType.DELETE)
                    .urn(TEST_PROPERTY_URN)
                    .entitySpec(TEST_REGISTRY.getEntitySpec("structuredProperty"))
                    .aspectSpec(
                        TEST_REGISTRY
                            .getEntitySpec("structuredProperty")
                            .getAspectSpec(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME))
                    .previousRecordTemplate(definition)
                    .build()),
            retrieverContext)
        .collect(Collectors.toList());
  }

  private static Filter expectedFilter() {
    Filter propertyFilter = new Filter();
    final ConjunctiveCriterionArray disjunction = new ConjunctiveCriterionArray();
    final ConjunctiveCriterion conjunction = new ConjunctiveCriterion();
    final CriterionArray andCriterion = new CriterionArray();

    final Criterion propertyExistsCriterion =
        buildExistsCriterion(
            "structuredProperties._versioned.io_acryl_privacy_retentionTime.00000000000001.string");

    andCriterion.add(propertyExistsCriterion);
    conjunction.setAnd(andCriterion);
    disjunction.add(conjunction);
    propertyFilter.setOr(disjunction);

    return propertyFilter;
  }

  @Test(
      dataProvider = UnknownDataHandlingModes.MODES,
      dataProviderClass = UnknownDataHandlingModes.class)
  public void testDeletePropertyDefinitionSkipsRetiredEntityTypesWhateverTheFlags(
      UnknownDataHandlingModes.Mode mode) throws Exception {
    mode.use();
    EntityRegistry retiring = spy(TEST_REGISTRY);
    doReturn(RetiredNamesForTests.TOMBSTONE).when(retiring).getRetiredNames();
    when(mockAspectRetriever.getEntityRegistry()).thenReturn(retiring);
    StructuredPropertyDefinition definition =
        new StructuredPropertyDefinition(TEST_PROPERTY_DEFINITION.data().copy())
            .setEntityTypes(
                new UrnArray(
                    List.of(
                        UrnUtils.getUrn("urn:li:entityType:datahub.dataset"),
                        UrnUtils.getUrn(
                            "urn:li:entityType:datahub."
                                + RetiredNamesForTests.RETIRED_ENTITY_TYPE))));
    ScrollResult scrollResult = new ScrollResult();
    scrollResult.setPageSize(2);
    scrollResult.setNumEntities(2);
    scrollResult.setEntities(
        new SearchEntityArray(
            List.of(
                new SearchEntity().setEntity(TEST_DATASET_URN),
                new SearchEntity()
                    .setEntity(UrnUtils.getUrn(RetiredNamesForTests.RETIRED_ENTITY_URN)))));
    when(mockSearchRetriever.scroll(
            eq(List.of("dataset")), eq(expectedFilter()), nullable(String.class), anyInt()))
        .thenReturn(scrollResult);

    List<MCPItem> result = runDefinitionDelete(definition);

    verify(mockSearchRetriever, times(1))
        .scroll(eq(List.of("dataset")), eq(expectedFilter()), nullable(String.class), anyInt());
    assertEquals(result.size(), 1);
    assertEquals(result.get(0).getUrn(), TEST_DATASET_URN);
  }
}
