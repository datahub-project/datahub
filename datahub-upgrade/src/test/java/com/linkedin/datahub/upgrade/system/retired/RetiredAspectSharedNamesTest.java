package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;

import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.RelationshipFieldSpec;
import com.linkedin.metadata.models.SearchScoreFieldSpec;
import com.linkedin.metadata.models.SearchableFieldSpec;
import com.linkedin.metadata.models.SearchableRefFieldSpec;
import com.linkedin.metadata.models.annotation.SearchScoreAnnotation;
import com.linkedin.metadata.models.annotation.SearchableAnnotation;
import com.linkedin.metadata.models.annotation.SearchableRefAnnotation;
import com.linkedin.metadata.models.registry.EntityRegistry;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.testng.annotations.Test;

public class RetiredAspectSharedNamesTest {

  private static final List<String> SEARCH_FIELDS =
      List.of(
          "name",
          "hasName",
          "numName",
          "nameSystemModifiedAt",
          "usageScore",
          "refField",
          "chartOnly",
          "oldField",
          "name");
  private static final List<String> RELATIONSHIPS =
      List.of("DownstreamOf", "ChartOnly", "OldRelationship");

  @Test
  public void testSplitsNamesAnotherAspectOfTheTypeDeclares() {
    RetiredAspectSharedNames names =
        RetiredAspectSharedNames.of(
            RetiredTombstone.ofAspect("dataset", "oldAspect", SEARCH_FIELDS, RELATIONSHIPS),
            registry());

    assertEquals(
        names.sharedSearchFields(),
        List.of("name", "hasName", "numName", "nameSystemModifiedAt", "usageScore", "refField"));
    assertEquals(names.ownSearchFields(), List.of("chartOnly", "oldField"));
    assertEquals(names.sharedRelationships(), List.of("DownstreamOf"));
    assertEquals(names.ownRelationships(), List.of("ChartOnly", "OldRelationship"));
  }

  @Test
  public void testMatchesTheEntityTypeAndRetiredAspectIgnoringCase() {
    // An aspect registered under the retired name isn't "another" aspect: it can't keep a name.
    RetiredAspectSharedNames names =
        RetiredAspectSharedNames.of(
            RetiredTombstone.ofAspect(
                "DATASET", "DATASETPROPERTIES", List.of("name", "usageScore"), List.of()),
            registry());

    assertEquals(names.sharedSearchFields(), List.of("usageScore"));
    assertEquals(names.ownSearchFields(), List.of("name"));
  }

  @Test
  public void testEveryNameIsOwnWhenTheTypeIsntRegistered() {
    RetiredAspectSharedNames names =
        RetiredAspectSharedNames.of(
            RetiredTombstone.ofAspect("retiredType", "oldAspect", SEARCH_FIELDS, RELATIONSHIPS),
            registry());

    assertEquals(
        names.ownSearchFields(),
        List.of(
            "name",
            "hasName",
            "numName",
            "nameSystemModifiedAt",
            "usageScore",
            "refField",
            "chartOnly",
            "oldField"));
    assertEquals(names.ownRelationships(), RELATIONSHIPS);
    assertEquals(names.sharedSearchFields(), List.of());
    assertEquals(names.sharedRelationships(), List.of());
  }

  @Test
  public void testRejectsAnEntityTypeTombstone() {
    assertThrows(
        IllegalArgumentException.class,
        () ->
            RetiredAspectSharedNames.of(
                RetiredTombstone.ofEntityType("dataset", false), registry()));
  }

  private static EntityRegistry registry() {
    Map<String, EntitySpec> entities = new LinkedHashMap<>();
    entities.put("dataset", entity("dataset", datasetProperties(), scores()));
    entities.put("chart", entity("chart", chartInfo()));
    EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.findEntitySpec(anyString()))
        .thenAnswer(
            invocation ->
                Optional.ofNullable(
                    entities.get(invocation.<String>getArgument(0).toLowerCase(Locale.ROOT))));
    return registry;
  }

  private static EntitySpec entity(String name, AspectSpec... aspects) {
    EntitySpec entity = mock(EntitySpec.class);
    when(entity.getName()).thenReturn(name);
    when(entity.getAspectSpecs()).thenReturn(List.of(aspects));
    return entity;
  }

  /** Declares {@code name} with its has-values, num-values and system-modified-at fields. */
  private static AspectSpec datasetProperties() {
    AspectSpec aspect = aspect("datasetProperties");
    SearchableFieldSpec name =
        searchable("name", Optional.of("hasName"), Optional.of("numName"), true);
    when(aspect.getSearchableFieldSpecs()).thenReturn(List.of(name));
    return aspect;
  }

  /** Declares a search-score field, a searchable-ref field and a relationship. */
  private static AspectSpec scores() {
    AspectSpec aspect = aspect("scores");
    SearchScoreFieldSpec score = mock(SearchScoreFieldSpec.class);
    SearchScoreAnnotation scoreAnnotation = mock(SearchScoreAnnotation.class);
    when(scoreAnnotation.getFieldName()).thenReturn("usageScore");
    when(score.getSearchScoreAnnotation()).thenReturn(scoreAnnotation);
    when(aspect.getSearchScoreFieldSpecs()).thenReturn(List.of(score));
    SearchableRefFieldSpec ref = mock(SearchableRefFieldSpec.class);
    SearchableRefAnnotation refAnnotation = mock(SearchableRefAnnotation.class);
    when(refAnnotation.getFieldName()).thenReturn("refField");
    when(ref.getSearchableRefAnnotation()).thenReturn(refAnnotation);
    when(aspect.getSearchableRefFieldSpecs()).thenReturn(List.of(ref));
    RelationshipFieldSpec downstreamOf = relationship("DownstreamOf");
    when(aspect.getRelationshipFieldSpecs()).thenReturn(List.of(downstreamOf));
    return aspect;
  }

  /** Another entity type's aspect: its names never count for a dataset tombstone. */
  private static AspectSpec chartInfo() {
    AspectSpec aspect = aspect("chartInfo");
    SearchableFieldSpec chartOnly =
        searchable("chartOnly", Optional.empty(), Optional.empty(), false);
    when(aspect.getSearchableFieldSpecs()).thenReturn(List.of(chartOnly));
    RelationshipFieldSpec relationship = relationship("ChartOnly");
    when(aspect.getRelationshipFieldSpecs()).thenReturn(List.of(relationship));
    return aspect;
  }

  private static AspectSpec aspect(String name) {
    AspectSpec aspect = mock(AspectSpec.class);
    when(aspect.getName()).thenReturn(name);
    return aspect;
  }

  private static SearchableFieldSpec searchable(
      String fieldName,
      Optional<String> hasValues,
      Optional<String> numValues,
      boolean systemModifiedAt) {
    SearchableAnnotation annotation = mock(SearchableAnnotation.class);
    when(annotation.getFieldName()).thenReturn(fieldName);
    when(annotation.getHasValuesFieldName()).thenReturn(hasValues);
    when(annotation.getNumValuesFieldName()).thenReturn(numValues);
    when(annotation.isIncludeSystemModifiedAt()).thenReturn(systemModifiedAt);
    when(annotation.getSystemModifiedAtFieldName()).thenReturn(Optional.empty());
    SearchableFieldSpec spec = mock(SearchableFieldSpec.class);
    when(spec.getSearchableAnnotation()).thenReturn(annotation);
    return spec;
  }

  private static RelationshipFieldSpec relationship(String name) {
    RelationshipFieldSpec spec = mock(RelationshipFieldSpec.class);
    when(spec.getRelationshipName()).thenReturn(name);
    return spec;
  }
}
