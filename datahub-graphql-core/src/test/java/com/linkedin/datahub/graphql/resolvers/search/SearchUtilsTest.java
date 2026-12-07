package com.linkedin.datahub.graphql.resolvers.search;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableList;
import com.linkedin.datahub.graphql.exception.ValidationException;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.metadata.Constants;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.PartialEntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SearchContext;
import java.util.List;
import java.util.Optional;
import org.mockito.Mockito;
import org.testng.Assert;
import org.testng.annotations.Test;

public class SearchUtilsTest {

  @Test
  public static void testApplyViewToEntityTypes() {

    List<String> baseEntityTypes =
        ImmutableList.of(Constants.CHART_ENTITY_NAME, Constants.DATASET_ENTITY_NAME);

    List<String> viewEntityTypes =
        ImmutableList.of(Constants.DATASET_ENTITY_NAME, Constants.DASHBOARD_ENTITY_NAME);

    final List<String> result = SearchUtils.intersectEntityTypes(baseEntityTypes, viewEntityTypes);

    final List<String> expectedResult = ImmutableList.of(Constants.DATASET_ENTITY_NAME);
    Assert.assertEquals(expectedResult, result);
  }

  @Test
  public void testGetSearchEntityNamesExplicitTypesBypassConfig() {
    List<String> explicit =
        SearchUtils.getSearchEntityNames(null, List.of(EntityType.DATASET), null);
    Assert.assertEquals(explicit, List.of("dataset"));
  }

  @Test
  public void testGetSearchEntityNamesEmptyConfiguredDefaultsReturnsEmpty() {
    SearchContext searchContext =
        SearchContext.EMPTY.toBuilder().defaultSearchEntityNames(List.of()).build();
    OperationContext opContext = Mockito.mock(OperationContext.class);
    Mockito.when(opContext.getSearchContext()).thenReturn(searchContext);

    Assert.assertEquals(SearchUtils.getSearchEntityNames(opContext, null, null), List.of());
    Assert.assertEquals(SearchUtils.getSearchEntityNames(opContext, List.of(), null), List.of());
  }

  @Test
  public void testGetSearchEntityNamesAddsRegistryNamesToTypes() {
    OperationContext opContext = registryContext();

    Assert.assertEquals(
        SearchUtils.getSearchEntityNames(
            opContext, List.of(EntityType.DATASET), List.of("pluginThing", "dataset")),
        List.of("dataset", "pluginThing"));
    Assert.assertEquals(
        SearchUtils.getSearchEntityNames(opContext, null, List.of("pluginThing")),
        List.of("pluginThing"));
  }

  @Test
  public void testEntityTypeNamesAcceptOnlyTypesGraphQLCanReturn() {
    OperationContext opContext = registryContext();

    Assert.assertEquals(
        SearchUtils.graphQLEntityNames(opContext, List.of("dataset", "pluginThing", "dataset")),
        List.of("dataset", "pluginThing"));
    // A stock type GraphQL has no EntityType value for: its hits would map to null.
    Assert.assertThrows(
        ValidationException.class,
        () -> SearchUtils.getSearchEntityNames(opContext, null, List.of("inviteToken")));
    Assert.assertThrows(
        ValidationException.class,
        () -> SearchUtils.getSearchEntityNames(opContext, null, List.of("noSuchType")));
  }

  @Test
  public void testRejectEntityTypeNames() {
    SearchUtils.rejectEntityTypeNames(null);
    SearchUtils.rejectEntityTypeNames(List.of());
    Assert.assertThrows(
        ValidationException.class, () -> SearchUtils.rejectEntityTypeNames(List.of("dataset")));
  }

  /** A registry with a plugin-defined type, a modelled stock type and an unmodelled stock type. */
  private static OperationContext registryContext() {
    EntityRegistry registry = Mockito.mock(EntityRegistry.class);
    Mockito.when(registry.findEntitySpec(Mockito.anyString())).thenReturn(Optional.empty());
    EntitySpec pluginSpec = Mockito.mock(PartialEntitySpec.class);
    Mockito.when(pluginSpec.getName()).thenReturn("pluginThing");
    Mockito.when(registry.findEntitySpec("pluginThing")).thenReturn(Optional.of(pluginSpec));
    EntitySpec datasetSpec = Mockito.mock(EntitySpec.class);
    Mockito.when(datasetSpec.getName()).thenReturn("dataset");
    Mockito.when(registry.findEntitySpec("dataset")).thenReturn(Optional.of(datasetSpec));
    EntitySpec inviteTokenSpec = Mockito.mock(EntitySpec.class);
    Mockito.when(inviteTokenSpec.getName()).thenReturn("inviteToken");
    Mockito.when(registry.findEntitySpec("inviteToken")).thenReturn(Optional.of(inviteTokenSpec));
    OperationContext opContext = Mockito.mock(OperationContext.class);
    Mockito.when(opContext.getEntityRegistry()).thenReturn(registry);
    return opContext;
  }

  @Test
  public void testCreateEmptyScrollResults() {
    var empty = SearchUtils.createEmptyScrollResults(25);
    Assert.assertEquals(empty.getCount(), Integer.valueOf(25));
    Assert.assertEquals(empty.getTotal(), Integer.valueOf(0));
    Assert.assertTrue(empty.getSearchResults().isEmpty());
  }

  @Test
  public static void testStructuredPropertyAppliesToEntityTypes() {
    ObjectMapper mapper = new ObjectMapper();
    List<String> searched = ImmutableList.of("glossaryTerm");

    // Excluded: property scoped to a different entity type
    Assert.assertFalse(
        SearchUtils.structuredPropertyAppliesToEntityTypes(
            mapper, "[\"urn:li:entityType:datahub.dataset\"]", searched));

    // Kept: matching entity type (case-insensitive against the searched names)
    Assert.assertTrue(
        SearchUtils.structuredPropertyAppliesToEntityTypes(
            mapper, "[\"urn:li:entityType:datahub.glossaryTerm\"]", searched));
    Assert.assertTrue(
        SearchUtils.structuredPropertyAppliesToEntityTypes(
            mapper, "[\"urn:li:entityType:datahub.GLOSSARYTERM\"]", searched));

    // Kept: any one of multiple types matching is enough
    Assert.assertTrue(
        SearchUtils.structuredPropertyAppliesToEntityTypes(
            mapper,
            "[\"urn:li:entityType:datahub.dataset\",\"urn:li:entityType:datahub.glossaryTerm\"]",
            searched));

    // Kept: empty searched entity list means all types
    Assert.assertTrue(
        SearchUtils.structuredPropertyAppliesToEntityTypes(
            mapper, "[\"urn:li:entityType:datahub.dataset\"]", ImmutableList.of()));

    // Legacy entity-type URN form (no datahub. prefix) resolves the same way, so an in-scope
    // property is still kept and an out-of-scope one still excluded.
    Assert.assertTrue(
        SearchUtils.structuredPropertyAppliesToEntityTypes(
            mapper, "[\"urn:li:entityType:glossaryTerm\"]", searched));
    Assert.assertFalse(
        SearchUtils.structuredPropertyAppliesToEntityTypes(
            mapper, "[\"urn:li:entityType:dataset\"]", searched));
  }

  @Test
  public static void testStructuredPropertyAppliesToEntityTypesFailsOpen() {
    ObjectMapper mapper = new ObjectMapper();
    List<String> searched = ImmutableList.of("glossaryTerm");

    // Missing, empty, or unparseable entityTypes keep the property
    Assert.assertTrue(SearchUtils.structuredPropertyAppliesToEntityTypes(mapper, null, searched));
    Assert.assertTrue(SearchUtils.structuredPropertyAppliesToEntityTypes(mapper, "[]", searched));
    Assert.assertTrue(
        SearchUtils.structuredPropertyAppliesToEntityTypes(mapper, "not json", searched));
    // A malformed (null) entry is kept rather than silently dropped
    Assert.assertTrue(
        SearchUtils.structuredPropertyAppliesToEntityTypes(mapper, "[null]", searched));
  }

  private SearchUtilsTest() {}
}
