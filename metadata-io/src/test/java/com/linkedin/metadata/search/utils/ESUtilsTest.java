package com.linkedin.metadata.search.utils;

import static com.linkedin.metadata.Constants.DATA_TYPE_URN_PREFIX;
import static com.linkedin.metadata.Constants.STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME;
import static com.linkedin.metadata.utils.CriterionUtils.buildCriterion;
import static com.linkedin.metadata.utils.CriterionUtils.buildExistsCriterion;
import static com.linkedin.metadata.utils.CriterionUtils.buildIsNullCriterion;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

import com.datahub.authorization.config.ViewAuthorizationConfiguration;
import com.datahub.context.OperationFingerprint;
import com.google.common.collect.ImmutableList;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.SetMode;
import com.linkedin.data.template.StringArray;
import com.linkedin.entity.Aspect;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.CachingAspectRetriever;
import com.linkedin.metadata.aspect.GraphRetriever;
import com.linkedin.metadata.aspect.models.graph.RelatedEntities;
import com.linkedin.metadata.aspect.models.graph.RelatedEntitiesScrollResult;
import com.linkedin.metadata.config.resolver.ConfigKeyConstants;
import com.linkedin.metadata.config.search.DomainExpansionRewriterConfiguration;
import com.linkedin.metadata.dao.throttle.APIThrottleException;
import com.linkedin.metadata.entity.SearchRetriever;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.annotation.SearchableAnnotation;
import com.linkedin.metadata.query.filter.Condition;
import com.linkedin.metadata.query.filter.ConjunctiveCriterion;
import com.linkedin.metadata.query.filter.ConjunctiveCriterionArray;
import com.linkedin.metadata.query.filter.Criterion;
import com.linkedin.metadata.query.filter.CriterionArray;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.query.filter.RelationshipDirection;
import com.linkedin.metadata.query.filter.SortCriterion;
import com.linkedin.metadata.query.filter.SortOrder;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MappingConstants;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.SearchFieldResolver;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.SearchFieldResolver.Intent;
import com.linkedin.metadata.search.elasticsearch.query.filter.DomainExpansionRewriter;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriteChain;
import com.linkedin.metadata.search.elasticsearch.query.filter.QueryFilterRewriterContext;
import com.linkedin.metadata.search.elasticsearch.query.request.v3.EntityFilter;
import com.linkedin.metadata.utils.elasticsearch.FilterUtils;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.r2.RemoteInvocationException;
import com.linkedin.structured.StructuredPropertyDefinition;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.OperationContextConfig;
import io.datahubproject.metadata.context.RetrieverContext;
import io.datahubproject.metadata.context.SearchContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.io.IOException;
import java.net.URISyntaxException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.opensearch.OpenSearchStatusException;
import org.opensearch.action.search.CreatePitRequest;
import org.opensearch.core.rest.RestStatus;
import org.opensearch.index.query.BoolQueryBuilder;
import org.opensearch.index.query.QueryBuilder;
import org.opensearch.index.query.QueryBuilders;
import org.opensearch.index.query.TermQueryBuilder;
import org.opensearch.index.query.TermsQueryBuilder;
import org.opensearch.search.builder.SearchSourceBuilder;
import org.opensearch.search.sort.FieldSortBuilder;
import org.testng.Assert;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

public class ESUtilsTest {

  private static final String FIELD_TO_EXPAND = "fieldTags";

  private static AspectRetriever aspectRetriever;
  private static AspectRetriever aspectRetrieverV1;

  @BeforeClass
  public static void setup() throws RemoteInvocationException, URISyntaxException {
    Urn abFghTenUrn = Urn.createFromString("urn:li:structuredProperty:ab.fgh.ten");
    Urn underscoresAndDotsUrn =
        Urn.createFromString("urn:li:structuredProperty:under.scores.and.dots_make_a_mess");
    Urn dateWithDotsUrn = Urn.createFromString("urn:li:structuredProperty:date_here.with_dot");
    Urn stewardUrn = Urn.createFromString("urn:li:structuredProperty:steward");

    // legacy
    aspectRetriever = mock(AspectRetriever.class);
    when(aspectRetriever.getEntityRegistry())
        .thenReturn(TestOperationContexts.defaultEntityRegistry());

    StructuredPropertyDefinition structPropAbFghTenDefinition = new StructuredPropertyDefinition();
    structPropAbFghTenDefinition.setVersion(null, SetMode.REMOVE_IF_NULL);
    structPropAbFghTenDefinition.setValueType(
        Urn.createFromString(DATA_TYPE_URN_PREFIX + "string"));
    structPropAbFghTenDefinition.setQualifiedName("ab.fgh.ten");
    when(aspectRetriever.getLatestAspectObjects(
            any(OperationFingerprint.class), eq(Set.of(abFghTenUrn)), anySet()))
        .thenReturn(
            Map.of(
                abFghTenUrn,
                Map.of(
                    STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                    new Aspect(structPropAbFghTenDefinition.data()))));

    StructuredPropertyDefinition dateWithDotsDefinition = new StructuredPropertyDefinition();
    dateWithDotsDefinition.setVersion(null, SetMode.REMOVE_IF_NULL);
    dateWithDotsDefinition.setValueType(Urn.createFromString(DATA_TYPE_URN_PREFIX + "date"));
    dateWithDotsDefinition.setQualifiedName("date_here.with_dot");
    when(aspectRetriever.getLatestAspectObjects(
            any(OperationFingerprint.class), eq(Set.of(dateWithDotsUrn)), anySet()))
        .thenReturn(
            Map.of(
                dateWithDotsUrn,
                Map.of(
                    STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                    new Aspect(dateWithDotsDefinition.data()))));

    StructuredPropertyDefinition stewardDefinition = new StructuredPropertyDefinition();
    stewardDefinition.setVersion(null, SetMode.REMOVE_IF_NULL);
    stewardDefinition.setValueType(Urn.createFromString(DATA_TYPE_URN_PREFIX + "urn"));
    stewardDefinition.setQualifiedName("steward");
    when(aspectRetriever.getLatestAspectObjects(
            any(OperationFingerprint.class), eq(Set.of(stewardUrn)), anySet()))
        .thenReturn(
            Map.of(
                stewardUrn,
                Map.of(
                    STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                    new Aspect(stewardDefinition.data()))));

    StructuredPropertyDefinition structPropUnderscoresAndDotsDefinition =
        new StructuredPropertyDefinition();
    structPropUnderscoresAndDotsDefinition.setVersion(null, SetMode.REMOVE_IF_NULL);
    structPropUnderscoresAndDotsDefinition.setValueType(
        Urn.createFromString(DATA_TYPE_URN_PREFIX + "string"));
    structPropUnderscoresAndDotsDefinition.setQualifiedName("under.scores.and.dots_make_a_mess");
    when(aspectRetriever.getLatestAspectObjects(
            any(OperationFingerprint.class), eq(Set.of(underscoresAndDotsUrn)), anySet()))
        .thenReturn(
            Map.of(
                underscoresAndDotsUrn,
                Map.of(
                    STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                    new Aspect(structPropUnderscoresAndDotsDefinition.data()))));

    // V1
    aspectRetrieverV1 = mock(AspectRetriever.class);
    when(aspectRetrieverV1.getEntityRegistry())
        .thenReturn(TestOperationContexts.defaultEntityRegistry());

    StructuredPropertyDefinition structPropAbFghTenDefinitionV1 =
        new StructuredPropertyDefinition();
    structPropAbFghTenDefinitionV1.setVersion("00000000000001");
    structPropAbFghTenDefinitionV1.setValueType(
        Urn.createFromString(DATA_TYPE_URN_PREFIX + "string"));
    structPropAbFghTenDefinitionV1.setQualifiedName("ab.fgh.ten");
    when(aspectRetrieverV1.getLatestAspectObjects(
            any(OperationFingerprint.class), eq(Set.of(abFghTenUrn)), anySet()))
        .thenReturn(
            Map.of(
                abFghTenUrn,
                Map.of(
                    STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                    new Aspect(structPropAbFghTenDefinitionV1.data()))));

    StructuredPropertyDefinition structPropUnderscoresAndDotsDefinitionV1 =
        new StructuredPropertyDefinition();
    structPropUnderscoresAndDotsDefinitionV1.setVersion("00000000000001");
    structPropUnderscoresAndDotsDefinitionV1.setValueType(
        Urn.createFromString(DATA_TYPE_URN_PREFIX + "string"));
    structPropUnderscoresAndDotsDefinitionV1.setQualifiedName("under.scores.and.dots_make_a_mess");
    when(aspectRetrieverV1.getLatestAspectObjects(
            any(OperationFingerprint.class), eq(Set.of(underscoresAndDotsUrn)), anySet()))
        .thenReturn(
            Map.of(
                underscoresAndDotsUrn,
                Map.of(
                    STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                    new Aspect(structPropUnderscoresAndDotsDefinitionV1.data()))));
  }

  /**
   * Every hierarchical condition has to reach the rewrite chain carrying its own condition -- that
   * is the seam the rewriters' condition switch keys off, and the single arm in {@code
   * getQueryBuilderFromCriterionForSingleField} has to serve all three. Every other {@code
   * ESUtilsTest} case passes {@link QueryFilterRewriteChain#EMPTY} or a bare mock, so the seam was
   * untested in either direction.
   */
  @Test
  public void testRewriteChainReceivesTheCriterionCondition() {
    QueryFilterRewriteChain chain = mock(QueryFilterRewriteChain.class);
    when(chain.rewrite(any(), any(), any())).thenAnswer(invocation -> invocation.getArgument(2));

    OperationContext opContext = mock(OperationContext.class);
    // EMPTY carries SearchContext's own default flags, which leave `fulltext` unset -- the shape
    // that used to blow up deriving a search type on the way into the chain.
    when(opContext.getSearchContext()).thenReturn(SearchContext.EMPTY);

    List<Condition> conditions =
        List.of(Condition.ANCESTORS_INCL, Condition.DESCENDANTS_INCL, Condition.RELATED_INCL);
    for (Condition condition : conditions) {
      ESUtils.getQueryBuilderFromCriterion(
          buildCriterion("container", condition, "urn:li:container:foo"),
          false,
          new HashMap<>(),
          opContext,
          chain);
    }

    ArgumentCaptor<QueryFilterRewriterContext> contexts =
        ArgumentCaptor.forClass(QueryFilterRewriterContext.class);
    verify(chain, Mockito.times(conditions.size())).rewrite(any(), contexts.capture(), any());
    assertEquals(
        contexts.getAllValues().stream()
            .map(QueryFilterRewriterContext::getCondition)
            .collect(Collectors.toList()),
        conditions,
        "Expected each condition to reach the rewrite chain unchanged");
  }

  /** Unfiltered searches must hide non-latest versions just like filtered ones. */
  @Test
  public void testBuildFilterQueryNullFilterAppliesLatestVersionFlag() {
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();

    String withFlag =
        ESUtils.buildFilterQuery(
                null,
                false,
                new HashMap<>(),
                opContext.withSearchFlags(flags -> flags.setFilterNonLatestVersions(true)),
                QueryFilterRewriteChain.EMPTY)
            .toString();
    String withoutFlag =
        ESUtils.buildFilterQuery(
                null,
                false,
                new HashMap<>(),
                opContext.withSearchFlags(flags -> flags.setFilterNonLatestVersions(false)),
                QueryFilterRewriteChain.EMPTY)
            .toString();

    assertTrue(withFlag.contains("isLatest"), withFlag);
    assertFalse(withoutFlag.contains("isLatest"), withoutFlag);
  }

  private static Filter urnFilter(String... urns) {
    return new Filter()
        .setOr(
            new ConjunctiveCriterionArray(
                new ConjunctiveCriterion()
                    .setAnd(new CriterionArray(buildCriterion("urn", Condition.EQUAL, urns)))));
  }

  private static String filterQueryWithLatestFlags(Filter filter) {
    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization()
            .withSearchFlags(flags -> flags.setFilterNonLatestVersions(true));
    return ESUtils.buildFilterQuery(
            filter,
            false,
            Map.of("isSnapshot", Set.of(SearchableAnnotation.FieldType.BOOLEAN)),
            opContext,
            QueryFilterRewriteChain.EMPTY)
        .toString();
  }

  @Test
  public void testExcludingSnapshotsKeepsDocumentsWithoutTheField() {
    // Side effects scan every version; a document without isSnapshot (a HEAD, an entity without
    // versionProperties, a document indexed before the field) must still match.
    Filter filter =
        FilterUtils.excludeVersionSnapshots(
            FilterUtils.createValuesFilter("domains", List.of("urn:li:domain:d")));
    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization()
            .withSearchFlags(flags -> flags.setFilterNonLatestVersions(false));
    String query =
        compact(
            ESUtils.buildFilterQuery(
                    filter,
                    false,
                    Map.of("isSnapshot", Set.of(SearchableAnnotation.FieldType.BOOLEAN)),
                    opContext,
                    QueryFilterRewriteChain.EMPTY)
                .toString());

    assertTrue(query.contains("\"must_not\":[{\"term\":{\"isSnapshot\""), query);
    assertFalse(query.contains("\"exists\""), query);
  }

  private static String compact(String json) {
    return json.replaceAll("\\s+", "");
  }

  @Test
  public void testLatestVersionClauseHidesSnapshots() {
    String query = compact(filterQueryWithLatestFlags(null));
    assertTrue(
        query.matches(".*\"must_not\":\\[.*\"term\":\\{\"isSnapshot\":\\{\"value\":true.*"), query);
  }

  @Test
  public void testSnapshotClauseAlsoAppliesNextToANonEmptyFilter() {
    Filter filter =
        new Filter()
            .setOr(
                new ConjunctiveCriterionArray(
                    new ConjunctiveCriterion()
                        .setAnd(
                            new CriterionArray(
                                buildCriterion(
                                    "platform", Condition.EQUAL, "urn:li:dataPlatform:hive")))));
    String query = compact(filterQueryWithLatestFlags(filter));
    assertTrue(query.contains("\"isSnapshot\":{\"value\":true"), query);
    assertTrue(query.contains("dataPlatform:hive"), query);
  }

  private static OperationContext snapshotting(boolean on) {
    return TestOperationContexts.systemContext(
        () ->
            OperationContextConfig.builder()
                .entitySnapshotting(on)
                .viewAuthorizationConfiguration(
                    ViewAuthorizationConfiguration.builder().enabled(false).build())
                .build(),
        null,
        null,
        null,
        null,
        null,
        null,
        null);
  }

  private static QueryBuilder latestVersionClause(Filter filter, boolean snapshottingOn) {
    return ESUtils.buildLatestVersionClause(
        snapshotting(snapshottingOn)
            .withSearchFlags(flags -> flags.setFilterNonLatestVersions(true)),
        QueryFilterRewriteChain.EMPTY,
        new HashMap<>(),
        filter);
  }

  private static Criterion urnCriterion(String field, String... urns) {
    return buildCriterion(field, Condition.EQUAL, urns);
  }

  private static Filter orOf(Criterion... branches) {
    ConjunctiveCriterionArray or = new ConjunctiveCriterionArray();
    for (Criterion criterion : branches) {
      or.add(new ConjunctiveCriterion().setAnd(new CriterionArray(criterion)));
    }
    return new Filter().setOr(or);
  }

  @Test
  public void testNamedSnapshotBypassesLatestAndSnapshotClauses() {
    String urn = "urn:li:dataset:(urn:li:dataPlatform:hive,my_table~1,PROD)";
    BoolQueryBuilder clause = (BoolQueryBuilder) latestVersionClause(urnFilter(urn), true);

    // visible OR isSnapshot: the filter already limits hits to the named URNs.
    assertEquals(clause.should().size(), 2, clause.toString());
    assertEquals(
        clause.should().get(1),
        ESUtils.buildSnapshotQuery(
            snapshotting(true), QueryFilterRewriteChain.EMPTY, new HashMap<>()));
    assertFalse(clause.toString().contains(urn), clause.toString());
  }

  @Test
  public void testLineageStyleFilterAdmitsSnapshotsWithoutRepeatingTheUrns() {
    // Lineage search puts a URN criterion on every OR branch. The admit lets snapshots through;
    // a superseded regular version or other named non-snapshot must still meet the latest clause.
    Filter lineageStyle =
        new Filter()
            .setOr(
                new ConjunctiveCriterionArray(
                    new ConjunctiveCriterion()
                        .setAnd(
                            new CriterionArray(
                                urnCriterion("urn", "urn:li:mlModel:v1", "urn:li:mlModel:v2"),
                                buildCriterion(
                                    "platform", Condition.EQUAL, "urn:li:dataPlatform:mlflow"))),
                    new ConjunctiveCriterion()
                        .setAnd(
                            new CriterionArray(
                                urnCriterion(
                                    "schemaFieldAliases.keyword",
                                    "urn:li:schemaField:(urn:li:dataset:x,col)")))));
    BoolQueryBuilder clause = (BoolQueryBuilder) latestVersionClause(lineageStyle, true);

    assertEquals(clause.should().size(), 2, clause.toString());
    assertEquals(
        clause.should().get(1),
        ESUtils.buildSnapshotQuery(
            snapshotting(true), QueryFilterRewriteChain.EMPTY, new HashMap<>()));
    String compiled = clause.toString();
    assertFalse(compiled.contains("urn:li:mlModel"), compiled);
    assertFalse(compiled.contains("schemaField:("), compiled);
  }

  @Test
  public void testNamedSnapshotIsNotAdmittedWhileSnapshottingIsOff() {
    QueryBuilder named =
        latestVersionClause(urnFilter("urn:li:dataset:(urn:li:dataPlatform:hive,t~1,PROD)"), false);
    assertEquals(named, latestVersionClause(null, false));
  }

  @Test
  public void testOnlyFiltersNamingUrnsInEveryBranchAdmit() {
    Criterion negated = urnCriterion("urn", "urn:li:dataset:x");
    negated.setNegated(true);
    assertFalse(ESUtils.namesUrnsInEveryBranch(orOf(negated)));

    Filter mixed =
        orOf(
            urnCriterion("urn", "urn:li:dataset:x"),
            buildCriterion("platform", Condition.EQUAL, "urn:li:dataPlatform:hive"));
    assertFalse(ESUtils.namesUrnsInEveryBranch(mixed));
    assertEquals(latestVersionClause(mixed, true), latestVersionClause(null, true));

    // A criterion without a value list is left out of its branch, so it names nothing.
    Criterion noValues = new Criterion().setField("urn").setCondition(Condition.EQUAL);
    assertFalse(ESUtils.namesUrnsInEveryBranch(orOf(noValues)));
  }

  @Test
  public void testEmptyUrnListStillNamesUrns() {
    // QueryUtils.buildFilterWithUrns without input filters: one branch per field, possibly empty.
    // An empty list matches nothing, so the filter still names only the listed URNs.
    Filter dataProductAssets =
        orOf(
            urnCriterion("urn", "urn:li:dataset:(urn:li:dataPlatform:hive,t~1,PROD)"),
            urnCriterion("schemaFieldAliases.keyword"));
    assertTrue(ESUtils.namesUrnsInEveryBranch(dataProductAssets));

    String emptyBranch =
        compact(
            ESUtils.buildFilterQuery(
                    orOf(urnCriterion("urn")),
                    false,
                    new HashMap<>(),
                    TestOperationContexts.systemContextNoSearchAuthorization(),
                    QueryFilterRewriteChain.EMPTY)
                .toString());
    assertTrue(emptyBranch.contains("\"terms\":{\"urn\":[]"), emptyBranch);
  }

  @Test
  public void testHiddenStageSparesOnlySnapshotsAndOnlyWhenNamed() {
    String hiddenStage = "urn:li:lifecycleStageType:draft";
    Filter named = urnFilter("urn:li:dataset:x");
    Filter aliasesOnly = orOf(urnCriterion("schemaFieldAliases.keyword", "urn:li:schemaField:x"));

    String namedOn = defaultFilters(snapshotting(true), named, hiddenStage);
    String aliasesOn = defaultFilters(snapshotting(true), aliasesOnly, hiddenStage);
    String namedOff = defaultFilters(snapshotting(false), named, hiddenStage);
    String unnamedOn = defaultFilters(snapshotting(true), null, hiddenStage);

    // A named entity in a hidden stage is still excluded unless it is a version snapshot.
    assertTrue(namedOn.contains(hiddenStage), namedOn);
    assertTrue(namedOn.contains("isSnapshot"), namedOn);
    assertFalse(namedOn.contains("urn:li:dataset:x"), namedOn);
    assertTrue(namedOn.contains("removed"), namedOn);
    assertTrue(aliasesOn.contains("isSnapshot"), aliasesOn);
    assertTrue(namedOff.contains(hiddenStage), namedOff);
    assertFalse(namedOff.contains("isSnapshot"), namedOff);
    assertFalse(unnamedOn.contains("isSnapshot"), unnamedOn);
  }

  private static String defaultFilters(OperationContext opContext, Filter filter, String stage) {
    return ESUtils.applyDefaultSearchFilters(
            opContext, List.of("dataset"), filter, QueryBuilders.boolQuery(), Set.of(stage))
        .toString();
  }

  @Test
  public void testToV3EntityFilter() {
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    Filter filter =
        new Filter()
            .setOr(
                new ConjunctiveCriterionArray(
                    new ConjunctiveCriterion()
                        .setAnd(
                            new CriterionArray(
                                buildCriterion(
                                    "platform.keyword",
                                    Condition.EQUAL,
                                    true,
                                    "urn:li:dataPlatform:hive"),
                                buildCriterion(
                                    "_entityType",
                                    Condition.EQUAL,
                                    "DATA_PRODUCT",
                                    "dataset",
                                    "NOT_AN_ENTITY"),
                                new Criterion()
                                    .setField("_entityType.keyword")
                                    .setCondition(Condition.EQUAL)))))
            .setCriteria(
                new CriterionArray(buildCriterion("_entityType", Condition.EQUAL, "CHART")));

    Filter result = EntityFilter.toEntityFilter(opContext, filter);

    CriterionArray and = result.getOr().get(0).getAnd();
    // V3 root fields keep the V2 .keyword subfield, so other criteria pass through unchanged
    assertEquals(
        and.get(0),
        buildCriterion("platform.keyword", Condition.EQUAL, true, "urn:li:dataPlatform:hive"));
    // UI and GraphQL send entity type enum names; V3 stores the registry entity name
    assertEquals(and.get(1).getValues(), List.of("dataProduct", "dataset", "NOT_AN_ENTITY"));
    // A criterion without values stays without values, so it is still skipped as on V2
    assertEquals(and.get(2).getField(), "_entityType");
    assertFalse(and.get(2).hasValues());
    assertEquals(result.getCriteria().get(0).getValues(), List.of("chart"));
    // The search DAO and the request handlers both normalize, so a second pass changes nothing
    assertEquals(EntityFilter.toEntityFilter(opContext, result), result);
  }

  @Test
  public void testGetQueryBuilderFromCriterionEqualsValues() {

    final Criterion singleValueCriterion = buildCriterion("myTestField", Condition.EQUAL, "value1");

    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);
    String expected =
        "{\n"
            + "  \"terms\" : {\n"
            + "    \"myTestField.keyword\" : [\n"
            + "      \"value1\"\n"
            + "    ],\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"myTestField\"\n"
            + "  }\n"
            + "}";

    assertEquals(result.toString(), expected);

    final Criterion multiValueCriterion =
        buildCriterion("myTestField", Condition.EQUAL, "value1", "value2");

    result =
        ESUtils.getQueryBuilderFromCriterion(
            multiValueCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);
    expected =
        "{\n"
            + "  \"terms\" : {\n"
            + "    \"myTestField.keyword\" : [\n"
            + "      \"value1\",\n"
            + "      \"value2\"\n"
            + "    ],\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"myTestField\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);

    final Criterion timeseriesField =
        buildCriterion("myTestField", Condition.EQUAL, "value1", "value2");

    result =
        ESUtils.getQueryBuilderFromCriterion(
            timeseriesField,
            true,
            new HashMap<>(),
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);
    expected =
        "{\n"
            + "  \"terms\" : {\n"
            + "    \"myTestField\" : [\n"
            + "      \"value1\",\n"
            + "      \"value2\"\n"
            + "    ],\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"myTestField\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);
  }

  @Test
  public void testGetQueryBuilderFromCriterionIEqualValues() { // Test case insensitive searches

    final Criterion singleValueCriterion =
        buildCriterion("myTestField", Condition.IEQUAL, "value1");

    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);

    String expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"should\" : [\n"
            + "      {\n"
            + "        \"term\" : {\n"
            + "          \"myTestField.keyword\" : {\n"
            + "            \"value\" : \"value1\",\n"
            + "            \"case_insensitive\" : true,\n"
            + "            \"boost\" : 1.0\n"
            + "          }\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"minimum_should_match\" : \"1\",\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"myTestField\"\n"
            + "  }\n"
            + "}";

    assertEquals(result.toString(), expected);

    final Criterion multiValueCriterion =
        buildCriterion("myTestField", Condition.IEQUAL, "value1", "value2");

    result =
        ESUtils.getQueryBuilderFromCriterion(
            multiValueCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);

    expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"should\" : [\n"
            + "      {\n"
            + "        \"term\" : {\n"
            + "          \"myTestField.keyword\" : {\n"
            + "            \"value\" : \"value1\",\n"
            + "            \"case_insensitive\" : true,\n"
            + "            \"boost\" : 1.0\n"
            + "          }\n"
            + "        }\n"
            + "      },\n"
            + "      {\n"
            + "        \"term\" : {\n"
            + "          \"myTestField.keyword\" : {\n"
            + "            \"value\" : \"value2\",\n"
            + "            \"case_insensitive\" : true,\n"
            + "            \"boost\" : 1.0\n"
            + "          }\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"minimum_should_match\" : \"1\",\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"myTestField\"\n"
            + "  }\n"
            + "}";

    assertEquals(result.toString(), expected);
  }

  @Test
  public void testGetQueryBuilderFromCriterionIn() {
    final Criterion inCriterion =
        buildCriterion("myTestField", Condition.IN, "value1", "value2", "value3");

    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            inCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);

    assertTrue(result instanceof TermsQueryBuilder, result.toString());
    TermsQueryBuilder termsQuery = (TermsQueryBuilder) result;
    assertEquals(termsQuery.fieldName(), "myTestField.keyword");
    assertEquals(termsQuery.values(), List.of("value1", "value2", "value3"));
    assertEquals(termsQuery.queryName(), "myTestField");
  }

  /**
   * A negated WITHIN filter on a domain must exclude the data products' assets too: the rewritten
   * should-bool sits under the must_not, not beside it.
   */
  @Test
  public void testNegatedDomainWithinIncludesDataProducts() {
    GraphRetriever graphRetriever = Mockito.spy(GraphRetriever.class);
    when(graphRetriever.scrollRelatedEntities(
            any(), any(), any(), any(), any(), any(), any(), any(), any(), any(), any()))
        .thenAnswer(
            invocation -> {
              Set<String> relationshipTypes = invocation.getArgument(4);
              List<RelatedEntities> entities =
                  relationshipTypes.contains("IsPartOf")
                      ? List.of()
                      : List.of(
                          new RelatedEntities(
                              "AssociatedWith",
                              "urn:li:dataProduct:dp1",
                              "urn:li:domain:parent",
                              RelationshipDirection.OUTGOING,
                              null));
              return new RelatedEntitiesScrollResult(
                  entities.size(), entities.size(), null, entities);
            });
    CachingAspectRetriever aspectRetriever = mock(CachingAspectRetriever.class);
    when(aspectRetriever.getEntityRegistry())
        .thenReturn(TestOperationContexts.defaultEntityRegistry());
    OperationContext base = TestOperationContexts.systemContextNoSearchAuthorization();
    OperationContext opContext =
        base.toBuilder()
            .retrieverContext(
                RetrieverContext.builder()
                    .aspectRetriever(aspectRetriever)
                    .cachingAspectRetriever(
                        TestOperationContexts.emptyActiveUsersAspectRetriever(
                            TestOperationContexts::defaultEntityRegistry))
                    .graphRetriever(graphRetriever)
                    .searchRetriever(SearchRetriever.EMPTY)
                    .build())
            .build(base.getSessionAuthentication(), false);
    OperationContext flagOn =
        TestOperationContexts.withConfigOverride(
            opContext,
            ConfigKeyConstants.SearchService.QueryFilterRewriter.DomainExpansion
                .INCLUDE_DATA_PRODUCTS,
            true);
    QueryFilterRewriteChain chain =
        QueryFilterRewriteChain.of(
            DomainExpansionRewriter.builder()
                .config(new DomainExpansionRewriterConfiguration(false, 100, 100, false))
                .build());
    Filter filter =
        new Filter()
            .setOr(
                new ConjunctiveCriterionArray(
                    new ConjunctiveCriterion()
                        .setAnd(
                            new CriterionArray(
                                buildCriterion(
                                    "domains",
                                    Condition.DESCENDANTS_INCL,
                                    true,
                                    "urn:li:domain:parent")))));

    BoolQueryBuilder result =
        (BoolQueryBuilder) ESUtils.buildFilterQuery(filter, false, new HashMap<>(), flagOn, chain);

    String json = result.toString();
    assertTrue(json.contains("must_not"), json);
    assertTrue(json.contains("urn:li:dataProduct:dp1"), json);
    BoolQueryBuilder negated = (BoolQueryBuilder) result.should().get(0);
    BoolQueryBuilder clause = (BoolQueryBuilder) negated.mustNot().get(0);
    assertEquals(clause.should().size(), 2, json);
    assertEquals(clause.minimumShouldMatch(), "1", json);
  }

  /** A saved View or search filter using IN goes through buildFilterQuery and must not throw. */
  @Test
  public void testBuildFilterQueryWithInCondition() {
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    Filter filter =
        new Filter()
            .setOr(
                new ConjunctiveCriterionArray(
                    new ConjunctiveCriterion()
                        .setAnd(
                            new CriterionArray(
                                buildCriterion(
                                    "platform",
                                    Condition.IN,
                                    "urn:li:dataPlatform:hive",
                                    "urn:li:dataPlatform:snowflake")))));

    String result =
        ESUtils.buildFilterQuery(
                filter, false, new HashMap<>(), opContext, QueryFilterRewriteChain.EMPTY)
            .toString();

    assertTrue(result.contains("\"terms\""), result);
    assertTrue(result.contains("\"platform.keyword\""), result);
    assertFalse(result.contains("platform_urn"), result);
    assertTrue(result.contains("urn:li:dataPlatform:hive"), result);
    assertTrue(result.contains("urn:li:dataPlatform:snowflake"), result);
  }

  @Test
  public void testGetQueryBuilderFromCriterionContain() {
    final Criterion singleValueCriterion =
        buildCriterion("myTestField", Condition.CONTAIN, "value1");

    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            mock(QueryFilterRewriteChain.class));

    String expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"should\" : [\n"
            + "      {\n"
            + "        \"wildcard\" : {\n"
            + "          \"myTestField.keyword\" : {\n"
            + "            \"wildcard\" : \"*value1*\",\n"
            + "            \"case_insensitive\" : true,\n"
            + "            \"boost\" : 1.0,\n"
            + "            \"_name\" : \"myTestField\"\n"
            + "          }\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"minimum_should_match\" : \"1\",\n"
            + "    \"boost\" : 1.0\n"
            + "  }\n"
            + "}";

    assertEquals(result.toString(), expected);

    final Criterion multiValueCriterion =
        buildCriterion("myTestField", Condition.CONTAIN, "value1", "value2");

    result =
        ESUtils.getQueryBuilderFromCriterion(
            multiValueCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            mock(QueryFilterRewriteChain.class));

    expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"should\" : [\n"
            + "      {\n"
            + "        \"wildcard\" : {\n"
            + "          \"myTestField.keyword\" : {\n"
            + "            \"wildcard\" : \"*value1*\",\n"
            + "            \"case_insensitive\" : true,\n"
            + "            \"boost\" : 1.0,\n"
            + "            \"_name\" : \"myTestField\"\n"
            + "          }\n"
            + "        }\n"
            + "      },\n"
            + "      {\n"
            + "        \"wildcard\" : {\n"
            + "          \"myTestField.keyword\" : {\n"
            + "            \"wildcard\" : \"*value2*\",\n"
            + "            \"case_insensitive\" : true,\n"
            + "            \"boost\" : 1.0,\n"
            + "            \"_name\" : \"myTestField\"\n"
            + "          }\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"minimum_should_match\" : \"1\",\n"
            + "    \"boost\" : 1.0\n"
            + "  }\n"
            + "}";

    assertEquals(result.toString(), expected);
  }

  @Test
  public void testWildcardQueryBuilderFromCriterionWhenStartsWith() {
    final Criterion singleValueCriterion =
        buildCriterion("myTestField", Condition.START_WITH, "value1");

    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            mock(QueryFilterRewriteChain.class));

    String expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"should\" : [\n"
            + "      {\n"
            + "        \"wildcard\" : {\n"
            + "          \"myTestField.keyword\" : {\n"
            + "            \"wildcard\" : \"value1*\",\n"
            + "            \"case_insensitive\" : true,\n"
            + "            \"boost\" : 1.0,\n"
            + "            \"_name\" : \"myTestField\"\n"
            + "          }\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"minimum_should_match\" : \"1\",\n"
            + "    \"boost\" : 1.0\n"
            + "  }\n"
            + "}";

    assertEquals(result.toString(), expected);

    final Criterion multiValueCriterion =
        buildCriterion("myTestField", Condition.START_WITH, "value1", "value2");

    result =
        ESUtils.getQueryBuilderFromCriterion(
            multiValueCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            mock(QueryFilterRewriteChain.class));

    expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"should\" : [\n"
            + "      {\n"
            + "        \"wildcard\" : {\n"
            + "          \"myTestField.keyword\" : {\n"
            + "            \"wildcard\" : \"value1*\",\n"
            + "            \"case_insensitive\" : true,\n"
            + "            \"boost\" : 1.0,\n"
            + "            \"_name\" : \"myTestField\"\n"
            + "          }\n"
            + "        }\n"
            + "      },\n"
            + "      {\n"
            + "        \"wildcard\" : {\n"
            + "          \"myTestField.keyword\" : {\n"
            + "            \"wildcard\" : \"value2*\",\n"
            + "            \"case_insensitive\" : true,\n"
            + "            \"boost\" : 1.0,\n"
            + "            \"_name\" : \"myTestField\"\n"
            + "          }\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"minimum_should_match\" : \"1\",\n"
            + "    \"boost\" : 1.0\n"
            + "  }\n"
            + "}";

    assertEquals(result.toString(), expected);
  }

  @Test
  public void testWildcardQueryBuilderFromCriterionWhenEndsWith() {
    final Criterion singleValueCriterion =
        buildCriterion("myTestField", Condition.END_WITH, "value1");

    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            mock(QueryFilterRewriteChain.class));

    String expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"should\" : [\n"
            + "      {\n"
            + "        \"wildcard\" : {\n"
            + "          \"myTestField.keyword\" : {\n"
            + "            \"wildcard\" : \"*value1\",\n"
            + "            \"case_insensitive\" : true,\n"
            + "            \"boost\" : 1.0,\n"
            + "            \"_name\" : \"myTestField\"\n"
            + "          }\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"minimum_should_match\" : \"1\",\n"
            + "    \"boost\" : 1.0\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);

    final Criterion multiValueCriterion =
        buildCriterion("myTestField", Condition.END_WITH, "value1", "value2");

    result =
        ESUtils.getQueryBuilderFromCriterion(
            multiValueCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            mock(QueryFilterRewriteChain.class));

    expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"should\" : [\n"
            + "      {\n"
            + "        \"wildcard\" : {\n"
            + "          \"myTestField.keyword\" : {\n"
            + "            \"wildcard\" : \"*value1\",\n"
            + "            \"case_insensitive\" : true,\n"
            + "            \"boost\" : 1.0,\n"
            + "            \"_name\" : \"myTestField\"\n"
            + "          }\n"
            + "        }\n"
            + "      },\n"
            + "      {\n"
            + "        \"wildcard\" : {\n"
            + "          \"myTestField.keyword\" : {\n"
            + "            \"wildcard\" : \"*value2\",\n"
            + "            \"case_insensitive\" : true,\n"
            + "            \"boost\" : 1.0,\n"
            + "            \"_name\" : \"myTestField\"\n"
            + "          }\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"minimum_should_match\" : \"1\",\n"
            + "    \"boost\" : 1.0\n"
            + "  }\n"
            + "}";

    assertEquals(result.toString(), expected);
  }

  @Test
  public void testGetQueryBuilderFromCriterionExists() {
    final Criterion singleValueCriterion = buildExistsCriterion("myTestField");

    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);
    String expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"must\" : [\n"
            + "      {\n"
            + "        \"exists\" : {\n"
            + "          \"field\" : \"myTestField\",\n"
            + "          \"boost\" : 1.0\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"myTestField\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);

    // No diff in the timeseries field case for this condition.
    final Criterion timeseriesField = buildExistsCriterion("myTestField");

    result =
        ESUtils.getQueryBuilderFromCriterion(
            timeseriesField,
            true,
            new HashMap<>(),
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);
    expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"must\" : [\n"
            + "      {\n"
            + "        \"exists\" : {\n"
            + "          \"field\" : \"myTestField\",\n"
            + "          \"boost\" : 1.0\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"myTestField\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);
  }

  @Test
  public void testGetQueryBuilderFromCriterionIsNull() {
    final Criterion singleValueCriterion = buildIsNullCriterion("myTestField");

    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);
    String expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"must_not\" : [\n"
            + "      {\n"
            + "        \"exists\" : {\n"
            + "          \"field\" : \"myTestField\",\n"
            + "          \"boost\" : 1.0\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"myTestField\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);

    // No diff in the timeseries case for this condition
    final Criterion timeseriesField = buildIsNullCriterion("myTestField");

    result =
        ESUtils.getQueryBuilderFromCriterion(
            timeseriesField,
            true,
            new HashMap<>(),
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);
    expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"must_not\" : [\n"
            + "      {\n"
            + "        \"exists\" : {\n"
            + "          \"field\" : \"myTestField\",\n"
            + "          \"boost\" : 1.0\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"myTestField\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);
  }

  @Test
  public void testGetQueryBuilderFromCriterionFieldToExpand() {

    final Criterion singleValueCriterion =
        buildCriterion(FIELD_TO_EXPAND, Condition.EQUAL, "value1");

    // Ensure that the query is expanded!
    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);
    String expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"should\" : [\n"
            + "      {\n"
            + "        \"terms\" : {\n"
            + "          \"fieldTags.keyword\" : [\n"
            + "            \"value1\"\n"
            + "          ],\n"
            + "          \"boost\" : 1.0,\n"
            + "          \"_name\" : \"fieldTags\"\n"
            + "        }\n"
            + "      },\n"
            + "      {\n"
            + "        \"terms\" : {\n"
            + "          \"editedFieldTags.keyword\" : [\n"
            + "            \"value1\"\n"
            + "          ],\n"
            + "          \"boost\" : 1.0,\n"
            + "          \"_name\" : \"editedFieldTags\"\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"minimum_should_match\" : \"1\",\n"
            + "    \"boost\" : 1.0\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);

    final Criterion timeseriesField =
        buildCriterion(FIELD_TO_EXPAND, Condition.EQUAL, "value1", "value2");

    // Ensure that the query is expanded without keyword.
    result =
        ESUtils.getQueryBuilderFromCriterion(
            timeseriesField,
            true,
            new HashMap<>(),
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);
    expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"should\" : [\n"
            + "      {\n"
            + "        \"terms\" : {\n"
            + "          \"fieldTags\" : [\n"
            + "            \"value1\",\n"
            + "            \"value2\"\n"
            + "          ],\n"
            + "          \"boost\" : 1.0,\n"
            + "          \"_name\" : \"fieldTags\"\n"
            + "        }\n"
            + "      },\n"
            + "      {\n"
            + "        \"terms\" : {\n"
            + "          \"editedFieldTags\" : [\n"
            + "            \"value1\",\n"
            + "            \"value2\"\n"
            + "          ],\n"
            + "          \"boost\" : 1.0,\n"
            + "          \"_name\" : \"editedFieldTags\"\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"minimum_should_match\" : \"1\",\n"
            + "    \"boost\" : 1.0\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);

    final Criterion originCriterion = buildCriterion("origin", Condition.EQUAL, "PROD");

    // Ensure that the query is expanded!
    QueryBuilder originExpanded =
        ESUtils.getQueryBuilderFromCriterion(
            originCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);
    String originExpected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"should\" : [\n"
            + "      {\n"
            + "        \"terms\" : {\n"
            + "          \"origin.keyword\" : [\n"
            + "            \"PROD\"\n"
            + "          ],\n"
            + "          \"boost\" : 1.0,\n"
            + "          \"_name\" : \"origin\"\n"
            + "        }\n"
            + "      },\n"
            + "      {\n"
            + "        \"terms\" : {\n"
            + "          \"env.keyword\" : [\n"
            + "            \"PROD\"\n"
            + "          ],\n"
            + "          \"boost\" : 1.0,\n"
            + "          \"_name\" : \"env\"\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"minimum_should_match\" : \"1\",\n"
            + "    \"boost\" : 1.0\n"
            + "  }\n"
            + "}";
    assertEquals(originExpanded.toString(), originExpected);

    final Criterion envCriterion = buildCriterion("env", Condition.EQUAL, "PROD");

    // Ensure that the query is expanded!
    QueryBuilder envExpanded =
        ESUtils.getQueryBuilderFromCriterion(
            envCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);
    String envExpected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"should\" : [\n"
            + "      {\n"
            + "        \"terms\" : {\n"
            + "          \"env.keyword\" : [\n"
            + "            \"PROD\"\n"
            + "          ],\n"
            + "          \"boost\" : 1.0,\n"
            + "          \"_name\" : \"env\"\n"
            + "        }\n"
            + "      },\n"
            + "      {\n"
            + "        \"terms\" : {\n"
            + "          \"origin.keyword\" : [\n"
            + "            \"PROD\"\n"
            + "          ],\n"
            + "          \"boost\" : 1.0,\n"
            + "          \"_name\" : \"origin\"\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"minimum_should_match\" : \"1\",\n"
            + "    \"boost\" : 1.0\n"
            + "  }\n"
            + "}";
    assertEquals(envExpanded.toString(), envExpected);

    final Criterion businessAttributeRefNestedFieldCriterion =
        buildCriterion("businessAttribute", Condition.EQUAL, "urn:li:businessAttribute:value");

    QueryBuilder businessAttributeExpanded =
        ESUtils.getQueryBuilderFromCriterion(
            businessAttributeRefNestedFieldCriterion,
            false,
            new HashMap<>(),
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);
    String businessAttributeExpected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"should\" : [\n"
            + "      {\n"
            + "        \"terms\" : {\n"
            + "          \"businessAttributeRef.keyword\" : [\n"
            + "            \"urn:li:businessAttribute:value\"\n"
            + "          ],\n"
            + "          \"boost\" : 1.0,\n"
            + "          \"_name\" : \"businessAttributeRef\"\n"
            + "        }\n"
            + "      },\n"
            + "      {\n"
            + "        \"terms\" : {\n"
            + "          \"businessAttributeRef.urn\" : [\n"
            + "            \"urn:li:businessAttribute:value\"\n"
            + "          ],\n"
            + "          \"boost\" : 1.0,\n"
            + "          \"_name\" : \"businessAttributeRef.urn\"\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"minimum_should_match\" : \"1\",\n"
            + "    \"boost\" : 1.0\n"
            + "  }\n"
            + "}";
    assertEquals(businessAttributeExpanded.toString(), businessAttributeExpected);
  }

  @Test
  public void testGetQueryBuilderFromStructPropEqualsValue() {

    final Criterion singleValueCriterion =
        buildCriterion("structuredProperties.ab.fgh.ten", Condition.EQUAL, "value1");

    OperationContext opContext = mock(OperationContext.class);
    when(opContext.getAspectRetriever()).thenReturn(aspectRetriever);
    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion, false, new HashMap<>(), opContext, QueryFilterRewriteChain.EMPTY);
    String expected =
        "{\n"
            + "  \"terms\" : {\n"
            + "    \"structuredProperties.ab_fgh_ten.keyword\" : [\n"
            + "      \"value1\"\n"
            + "    ],\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"structuredProperties.ab.fgh.ten\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);
  }

  @Test
  public void testGetQueryBuilderFromNamespacedStructPropEqualsValue() {

    final Criterion singleValueCriterion =
        buildCriterion(
            "structuredProperties.under.scores.and.dots_make_a_mess", Condition.EQUAL, "value1");

    OperationContext opContext = mock(OperationContext.class);
    when(opContext.getAspectRetriever()).thenReturn(aspectRetriever);
    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion, false, new HashMap<>(), opContext, QueryFilterRewriteChain.EMPTY);
    String expected =
        "{\n"
            + "  \"terms\" : {\n"
            + "    \"structuredProperties.under_scores_and_dots_make_a_mess.keyword\" : [\n"
            + "      \"value1\"\n"
            + "    ],\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"structuredProperties.under.scores.and.dots_make_a_mess\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);
  }

  @Test
  public void testGetQueryBuilderFromUrnStructPropEqualsValue() {
    // URN parents are already keyword (no normalizer); EQUAL must not append .keyword.
    final Criterion singleValueCriterion =
        buildCriterion("structuredProperties.steward", Condition.EQUAL, "urn:li:corpuser:jdoe");

    OperationContext opContext = mock(OperationContext.class);
    when(opContext.getAspectRetriever()).thenReturn(aspectRetriever);
    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion, false, new HashMap<>(), opContext, QueryFilterRewriteChain.EMPTY);
    String expected =
        "{\n"
            + "  \"terms\" : {\n"
            + "    \"structuredProperties.steward\" : [\n"
            + "      \"urn:li:corpuser:jdoe\"\n"
            + "    ],\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"structuredProperties.steward\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);
  }

  @Test
  public void testGetQueryBuilderFromUrnStructPropCaseInsensitiveValue() {
    // Search V2 has no .lowercase subfield. IEQUAL stays a case-insensitive term on the keyword.
    final Criterion singleValueCriterion =
        buildCriterion("structuredProperties.steward", Condition.IEQUAL, "urn:li:corpuser:jdoe");

    OperationContext opContext = mock(OperationContext.class);
    when(opContext.getAspectRetriever()).thenReturn(aspectRetriever);
    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion, false, new HashMap<>(), opContext, QueryFilterRewriteChain.EMPTY);
    String expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"should\" : [\n"
            + "      {\n"
            + "        \"term\" : {\n"
            + "          \"structuredProperties.steward\" : {\n"
            + "            \"value\" : \"urn:li:corpuser:jdoe\",\n"
            + "            \"case_insensitive\" : true,\n"
            + "            \"boost\" : 1.0\n"
            + "          }\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"minimum_should_match\" : \"1\",\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"structuredProperties.steward\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);
  }

  @Test
  public void testGetQueryBuilderFromUrnStructPropCaseInsensitiveValueOnV3() {
    // A term query does not run keyword_normalizer, so the value is lowercased and ASCII-folded.
    final Criterion singleValueCriterion =
        buildCriterion(
            "structuredProperties.steward", Condition.IEQUAL, "URN:LI:CORPUSER:JOS\u00c9");

    OperationContext opContext = mock(OperationContext.class);
    when(opContext.getAspectRetriever()).thenReturn(aspectRetriever);
    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion,
            false,
            new HashMap<>(),
            opContext,
            QueryFilterRewriteChain.EMPTY,
            mock(
                com.linkedin.metadata.search.elasticsearch.index.entity.v3.SearchFieldResolver
                    .class));
    assertTrue(
        result.toString().contains("structuredProperties.steward.lowercase"), result.toString());
    assertTrue(result.toString().contains("urn:li:corpuser:jose"), result.toString());
    assertFalse(result.toString().contains("case_insensitive"), result.toString());
  }

  @Test
  public void testV3KeywordSuffixResolvesToTheRoot() {
    assertEquals(ESUtils.toV3KeywordField(null, "domains.keyword", null), "domains");
    assertEquals(ESUtils.toKeywordField(null, "domains.keyword", false, null), "domains.keyword");
    AspectRetriever retriever = mock(AspectRetriever.class);
    when(retriever.getEntityRegistry()).thenReturn(TestOperationContexts.defaultEntityRegistry());
    when(retriever.getLatestAspectObjects(any(), any(), any())).thenReturn(Map.of());
    assertEquals(
        ESUtils.toV3KeywordField(
            null, "structuredProperties.certification_status.keyword", retriever),
        "structuredProperties.certification_status");
  }

  @Test
  public void testV3SortReadsStructuredPropertyKeywordRoot() {
    SearchFieldResolver resolver = mock(SearchFieldResolver.class);
    OperationFingerprint opContext = mock(OperationFingerprint.class);

    assertEquals(
        sortField("structuredProperties.ab.fgh.ten.keyword", resolver, opContext, aspectRetriever),
        "structuredProperties.ab_fgh_ten");
    assertEquals(
        sortField(
            "structuredProperties.ab.fgh.ten.keyword", resolver, opContext, aspectRetrieverV1),
        "structuredProperties._versioned.ab_fgh_ten.00000000000001.string");
    assertEquals(
        sortField(
            "structuredProperties.date_here.with_dot.keyword",
            resolver,
            opContext,
            aspectRetriever),
        "structuredProperties.date_here_with_dot");
    assertEquals(
        sortField("structuredProperties.steward.keyword", resolver, opContext, aspectRetriever),
        "structuredProperties.steward");
    assertEquals(
        sortField("sourceCreatedAt", resolver, opContext, aspectRetriever), "sourceCreatedAt");

    when(resolver.contains("name.keyword")).thenReturn(true);
    when(resolver.exactPath("name.keyword", Intent.SORT)).thenReturn("name");
    assertEquals(sortField("name.keyword", resolver, opContext, aspectRetriever), "name");

    assertEquals(
        sortField("structuredProperties.ab.fgh.ten.keyword", null, opContext, aspectRetriever),
        "structuredProperties.ab.fgh.ten.keyword");
  }

  @Test
  public void testSystemFieldsSortAsIndexFields() {
    List<EntitySpec> entitySpecs =
        List.of(TestOperationContexts.defaultEntityRegistry().getEntitySpec("dataset"));

    SearchSourceBuilder timeSource = new SearchSourceBuilder();
    ESUtils.buildSortOrder(
        timeSource,
        List.of(
            new SortCriterion()
                .setField(MappingConstants.SYSTEM_MODIFIED_TIME_FIELD)
                .setOrder(SortOrder.DESCENDING)),
        entitySpecs);
    FieldSortBuilder timeSort = (FieldSortBuilder) timeSource.sorts().get(0);
    assertEquals(timeSort.getFieldName(), MappingConstants.SYSTEM_MODIFIED_TIME_FIELD);
    assertEquals(timeSort.unmappedType(), "date");

    SearchSourceBuilder actorSource = new SearchSourceBuilder();
    ESUtils.buildSortOrder(
        actorSource,
        List.of(
            new SortCriterion()
                .setField(MappingConstants.SYSTEM_MODIFIED_ACTOR_FIELD)
                .setOrder(SortOrder.ASCENDING)),
        entitySpecs);
    FieldSortBuilder actorSort = (FieldSortBuilder) actorSource.sorts().get(0);
    assertEquals(actorSort.getFieldName(), MappingConstants.SYSTEM_MODIFIED_ACTOR_FIELD);
    assertEquals(actorSort.unmappedType(), "keyword");
  }

  private static String sortField(
      String field,
      SearchFieldResolver resolver,
      OperationFingerprint opContext,
      AspectRetriever retriever) {
    SearchSourceBuilder source = new SearchSourceBuilder();
    ESUtils.buildSortOrder(
        source,
        List.of(new SortCriterion().setField(field).setOrder(SortOrder.ASCENDING)),
        List.of(),
        resolver,
        opContext,
        retriever);
    return ((FieldSortBuilder) source.sorts().get(0)).getFieldName();
  }

  @Test
  public void testResolvedUrnCaseInsensitiveValueIsAsciiFolded() {
    SearchFieldResolver resolver = mock(SearchFieldResolver.class);
    when(resolver.contains("tags")).thenReturn(true);
    when(resolver.supports(eq("tags"), any())).thenReturn(true);
    when(resolver.exactPath(eq("tags"), any())).thenReturn("tags_urn");
    when(resolver.lowercaseFullUrnPath("tags")).thenReturn("tags_urn.lowercase");

    OperationContext opContext = mock(OperationContext.class);
    when(opContext.getAspectRetriever()).thenReturn(aspectRetriever);
    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            buildCriterion("tags", Condition.IEQUAL, "URN:LI:TAG:JOS\u00c9"),
            false,
            new HashMap<>(),
            opContext,
            QueryFilterRewriteChain.EMPTY,
            resolver);
    assertTrue(result.toString().contains("tags_urn.lowercase"), result.toString());
    assertTrue(result.toString().contains("urn:li:tag:jose"), result.toString());
    assertFalse(result.toString().contains("case_insensitive"), result.toString());
  }

  @Test
  public void testGetQueryBuilderFromParsedUrnStructPropCaseInsensitiveValue() {
    final Criterion singleValueCriterion =
        buildCriterion("structuredProperties.steward__urn_name", Condition.IEQUAL, "Confidential");

    OperationContext opContext = mock(OperationContext.class);
    when(opContext.getAspectRetriever()).thenReturn(aspectRetriever);
    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion, false, new HashMap<>(), opContext, QueryFilterRewriteChain.EMPTY);
    assertTrue(result.toString().contains("structuredProperties.steward__urn_name"));
    assertTrue(result.toString().contains("case_insensitive"));
    assertFalse(result.toString().contains(".lowercase"));
  }

  @Test
  public void testToKeywordFieldSkipsKeywordSuffixWhenStructuredPropertyDefinitionMissing()
      throws URISyntaxException {
    // Transient aspect miss must not fall back to the STRING-like ".keyword" append — that returns
    // empty for URN/DATE/NUMBER parents (no usable .keyword subfield). Prefer the parent field.
    Urn missingUrn = Urn.createFromString("urn:li:structuredProperty:transientMiss");
    AspectRetriever missingRetriever = mock(AspectRetriever.class);
    when(missingRetriever.getEntityRegistry())
        .thenReturn(TestOperationContexts.defaultEntityRegistry());
    when(missingRetriever.getLatestAspectObjects(
            any(OperationFingerprint.class), eq(Set.of(missingUrn)), anySet()))
        .thenReturn(Map.of());

    String resolved =
        ESUtils.toKeywordField(
            mock(OperationFingerprint.class),
            "structuredProperties.transientMiss",
            false,
            missingRetriever);

    assertEquals(resolved, "structuredProperties.transientMiss");
  }

  @Test
  public void testToKeywordFieldStripsCallerKeywordSuffixWhenDefinitionMissing()
      throws URISyntaxException {
    // If the caller already appended .keyword and definition lookup fails, strip the subfield so
    // typed parents (URN/DATE/NUMBER) are not queried on a missing multi-field.
    Urn missingUrn = Urn.createFromString("urn:li:structuredProperty:transientMiss");
    AspectRetriever missingRetriever = mock(AspectRetriever.class);
    when(missingRetriever.getEntityRegistry())
        .thenReturn(TestOperationContexts.defaultEntityRegistry());
    when(missingRetriever.getLatestAspectObjects(
            any(OperationFingerprint.class), eq(Set.of(missingUrn)), anySet()))
        .thenReturn(Map.of());

    assertEquals(
        ESUtils.toKeywordField(
            mock(OperationFingerprint.class),
            "structuredProperties.transientMiss.keyword",
            false,
            missingRetriever),
        "structuredProperties.transientMiss");
  }

  @Test
  public void testToKeywordFieldVersionedPathWithoutDefinitionInfersStringKeyword() {
    // Callers sometimes pass an already-resolved versioned ES path. Definition lookup cannot use
    // that path as an FQN; infer STRING from the type segment and keep .keyword.
    AspectRetriever emptyRetriever = mock(AspectRetriever.class);
    when(emptyRetriever.getEntityRegistry())
        .thenReturn(TestOperationContexts.defaultEntityRegistry());
    when(emptyRetriever.getLatestAspectObjects(any(OperationFingerprint.class), anySet(), anySet()))
        .thenReturn(Map.of());

    assertEquals(
        ESUtils.toKeywordField(
            mock(OperationFingerprint.class),
            "structuredProperties._versioned.hello.00000000000001.string",
            false,
            emptyRetriever),
        "structuredProperties._versioned.hello.00000000000001.string.keyword");
  }

  @Test
  public void testToKeywordFieldVersionedPathWithoutDefinitionInfersUrnParent() {
    AspectRetriever emptyRetriever = mock(AspectRetriever.class);
    when(emptyRetriever.getEntityRegistry())
        .thenReturn(TestOperationContexts.defaultEntityRegistry());
    when(emptyRetriever.getLatestAspectObjects(any(OperationFingerprint.class), anySet(), anySet()))
        .thenReturn(Map.of());

    assertEquals(
        ESUtils.toKeywordField(
            mock(OperationFingerprint.class),
            "structuredProperties._versioned.owner_ref.00000000000001.urn",
            false,
            emptyRetriever),
        "structuredProperties._versioned.owner_ref.00000000000001.urn");
  }

  @Test
  public void testToKeywordFieldUnversionedUrnSkipsKeywordSuffix() {
    assertEquals(
        ESUtils.toKeywordField(
            mock(OperationFingerprint.class),
            "structuredProperties.steward",
            false,
            aspectRetriever),
        "structuredProperties.steward");
  }

  @Test
  public void testToKeywordFieldUnversionedStringAppendsKeywordSuffix() {
    assertEquals(
        ESUtils.toKeywordField(
            mock(OperationFingerprint.class),
            "structuredProperties.ab.fgh.ten",
            false,
            aspectRetriever),
        "structuredProperties.ab_fgh_ten.keyword");
  }

  @Test
  public void testToKeywordFieldUnversionedDateSkipsKeywordSuffix() {
    assertEquals(
        ESUtils.toKeywordField(
            mock(OperationFingerprint.class),
            "structuredProperties.date_here.with_dot",
            false,
            aspectRetriever),
        "structuredProperties.date_here_with_dot");
  }

  @Test
  public void testToKeywordFieldVersionedUrnSkipsKeywordSuffix() throws URISyntaxException {
    Urn versionedUrnSp = Urn.createFromString("urn:li:structuredProperty:owner.ref");
    AspectRetriever versionedUrnRetriever = mock(AspectRetriever.class);
    when(versionedUrnRetriever.getEntityRegistry())
        .thenReturn(TestOperationContexts.defaultEntityRegistry());
    StructuredPropertyDefinition versionedUrnDef = new StructuredPropertyDefinition();
    versionedUrnDef.setVersion("00000000000001");
    versionedUrnDef.setValueType(Urn.createFromString(DATA_TYPE_URN_PREFIX + "urn"));
    versionedUrnDef.setQualifiedName("owner.ref");
    when(versionedUrnRetriever.getLatestAspectObjects(
            any(OperationFingerprint.class), eq(Set.of(versionedUrnSp)), anySet()))
        .thenReturn(
            Map.of(
                versionedUrnSp,
                Map.of(
                    STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME,
                    new Aspect(versionedUrnDef.data()))));

    assertEquals(
        ESUtils.toKeywordField(
            mock(OperationFingerprint.class),
            "structuredProperties.owner.ref",
            false,
            versionedUrnRetriever),
        "structuredProperties._versioned.owner_ref.00000000000001.urn");
  }

  @Test
  public void testToKeywordFieldVersionedStringAppendsKeywordSuffix() {
    assertEquals(
        ESUtils.toKeywordField(
            mock(OperationFingerprint.class),
            "structuredProperties.ab.fgh.ten",
            false,
            aspectRetrieverV1),
        "structuredProperties._versioned.ab_fgh_ten.00000000000001.string.keyword");
  }

  @Test
  public void testToKeywordFieldUnknownValueTypeAppendsKeywordSuffix() throws URISyntaxException {
    // UNKNOWN follows the STRING-like path (usesKeywordSubfield=true) so filters still target
    // .keyword.
    Urn unknownUrn = Urn.createFromString("urn:li:structuredProperty:mystery");
    AspectRetriever unknownRetriever = mock(AspectRetriever.class);
    when(unknownRetriever.getEntityRegistry())
        .thenReturn(TestOperationContexts.defaultEntityRegistry());
    StructuredPropertyDefinition unknownDef = new StructuredPropertyDefinition();
    unknownDef.setVersion(null, SetMode.REMOVE_IF_NULL);
    unknownDef.setValueType(Urn.createFromString(DATA_TYPE_URN_PREFIX + "other"));
    unknownDef.setQualifiedName("mystery");
    when(unknownRetriever.getLatestAspectObjects(
            any(OperationFingerprint.class), eq(Set.of(unknownUrn)), anySet()))
        .thenReturn(
            Map.of(
                unknownUrn,
                Map.of(STRUCTURED_PROPERTY_DEFINITION_ASPECT_NAME, new Aspect(unknownDef.data()))));

    assertEquals(
        ESUtils.toKeywordField(
            mock(OperationFingerprint.class),
            "structuredProperties.mystery",
            false,
            unknownRetriever),
        "structuredProperties.mystery.keyword");
  }

  @Test
  public void testToKeywordFieldNonStructuredPropertyAppendsKeywordSuffix() {
    assertEquals(
        ESUtils.toKeywordField(
            mock(OperationFingerprint.class), "myTestField", false, aspectRetriever),
        "myTestField.keyword");
  }

  @Test
  public void testToKeywordFieldSkipKeywordSuffixFlag() {
    assertEquals(
        ESUtils.toKeywordField(
            mock(OperationFingerprint.class),
            "structuredProperties.ab.fgh.ten",
            true,
            aspectRetriever),
        "structuredProperties.ab_fgh_ten");
  }

  @Test
  public void testGetQueryBuilderFromStructPropEqualsValueV1() {

    final Criterion singleValueCriterion =
        buildCriterion("structuredProperties.ab.fgh.ten", Condition.EQUAL, "value1");

    OperationContext opContextV1 = mock(OperationContext.class);
    when(opContextV1.getAspectRetriever()).thenReturn(aspectRetrieverV1);
    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion,
            false,
            new HashMap<>(),
            opContextV1,
            QueryFilterRewriteChain.EMPTY);
    String expected =
        "{\n"
            + "  \"terms\" : {\n"
            + "    \"structuredProperties._versioned.ab_fgh_ten.00000000000001.string.keyword\" : [\n"
            + "      \"value1\"\n"
            + "    ],\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"structuredProperties.ab.fgh.ten\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);
  }

  @Test
  public void testGetQueryBuilderFromNamespacedStructPropEqualsValueV1() {

    final Criterion singleValueCriterion =
        buildCriterion(
            "structuredProperties.under.scores.and.dots_make_a_mess", Condition.EQUAL, "value1");

    OperationContext opContextV1 = mock(OperationContext.class);
    when(opContextV1.getAspectRetriever()).thenReturn(aspectRetrieverV1);
    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion,
            false,
            new HashMap<>(),
            opContextV1,
            QueryFilterRewriteChain.EMPTY);
    String expected =
        "{\n"
            + "  \"terms\" : {\n"
            + "    \"structuredProperties._versioned.under_scores_and_dots_make_a_mess.00000000000001.string.keyword\" : [\n"
            + "      \"value1\"\n"
            + "    ],\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"structuredProperties.under.scores.and.dots_make_a_mess\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);
  }

  @Test
  public void testGetQueryBuilderFromDatesWithDots() {

    final Criterion singleValueCriterion =
        buildCriterion(
            "structuredProperties.date_here.with_dot", Condition.GREATER_THAN, "1731974400000");

    OperationContext opContext = mock(OperationContext.class);
    when(opContext.getAspectRetriever()).thenReturn(aspectRetriever);
    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion, false, new HashMap<>(), opContext, QueryFilterRewriteChain.EMPTY);
    // structuredProperties.date_here_with_dot should not have .keyword at the end since this field
    // type is type long for dates
    String expected =
        "{\n"
            + "  \"range\" : {\n"
            + "    \"structuredProperties.date_here_with_dot\" : {\n"
            + "      \"from\" : 1731974400000,\n"
            + "      \"to\" : null,\n"
            + "      \"include_lower\" : false,\n"
            + "      \"include_upper\" : true,\n"
            + "      \"boost\" : 1.0,\n"
            + "      \"_name\" : \"structuredProperties.date_here.with_dot\"\n"
            + "    }\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);
  }

  @Test
  public void testGetQueryBuilderFromStructPropExists() {
    final Criterion singleValueCriterion = buildExistsCriterion("structuredProperties.ab.fgh.ten");

    OperationContext opContext = mock(OperationContext.class);
    when(opContext.getAspectRetriever()).thenReturn(aspectRetriever);
    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion, false, new HashMap<>(), opContext, QueryFilterRewriteChain.EMPTY);
    String expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"must\" : [\n"
            + "      {\n"
            + "        \"exists\" : {\n"
            + "          \"field\" : \"structuredProperties.ab_fgh_ten\",\n"
            + "          \"boost\" : 1.0\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"structuredProperties.ab.fgh.ten\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);

    // No diff in the timeseries field case for this condition.
    final Criterion timeseriesField = buildExistsCriterion("myTestField");

    result =
        ESUtils.getQueryBuilderFromCriterion(
            timeseriesField, true, new HashMap<>(), opContext, QueryFilterRewriteChain.EMPTY);
    expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"must\" : [\n"
            + "      {\n"
            + "        \"exists\" : {\n"
            + "          \"field\" : \"myTestField\",\n"
            + "          \"boost\" : 1.0\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"myTestField\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);
  }

  @Test
  public void testGetQueryBuilderFromStructPropExistsV1() {
    final Criterion singleValueCriterion = buildExistsCriterion("structuredProperties.ab.fgh.ten");

    OperationContext opContextV1 = mock(OperationContext.class);
    when(opContextV1.getAspectRetriever()).thenReturn(aspectRetrieverV1);
    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion,
            false,
            new HashMap<>(),
            opContextV1,
            QueryFilterRewriteChain.EMPTY);
    String expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"must\" : [\n"
            + "      {\n"
            + "        \"exists\" : {\n"
            + "          \"field\" : \"structuredProperties._versioned.ab_fgh_ten.00000000000001.string\",\n"
            + "          \"boost\" : 1.0\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"structuredProperties.ab.fgh.ten\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);

    // No diff in the timeseries field case for this condition.
    final Criterion timeseriesField = buildCriterion("myTestField", Condition.EXISTS);

    result =
        ESUtils.getQueryBuilderFromCriterion(
            timeseriesField, true, new HashMap<>(), opContextV1, QueryFilterRewriteChain.EMPTY);
    expected =
        "{\n"
            + "  \"bool\" : {\n"
            + "    \"must\" : [\n"
            + "      {\n"
            + "        \"exists\" : {\n"
            + "          \"field\" : \"myTestField\",\n"
            + "          \"boost\" : 1.0\n"
            + "        }\n"
            + "      }\n"
            + "    ],\n"
            + "    \"adjust_pure_negative\" : true,\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"myTestField\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);
  }

  @Test
  public void testGetQueryBuilderForObjectFields() {
    final Criterion singleValueCriterion =
        new Criterion()
            .setField("testObjectField.numericField")
            .setCondition(Condition.EQUAL)
            .setValues(new StringArray(ImmutableList.of("10")));

    Map<String, Set<SearchableAnnotation.FieldType>> searchableFieldTypes = new HashMap<>();
    searchableFieldTypes.put("testObjectField", Set.of(SearchableAnnotation.FieldType.DOUBLE));

    QueryBuilder result =
        ESUtils.getQueryBuilderFromCriterion(
            singleValueCriterion,
            false,
            searchableFieldTypes,
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);
    String expected =
        "{\n"
            + "  \"terms\" : {\n"
            + "    \"testObjectField.numericField\" : [\n"
            + "      10.0\n"
            + "    ],\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"testObjectField.numericField\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);

    final Criterion multiValueCriterion =
        new Criterion()
            .setField("testObjectField.numericField")
            .setCondition(Condition.EQUAL)
            .setValues(new StringArray(ImmutableList.of("10", "20")));

    result =
        ESUtils.getQueryBuilderFromCriterion(
            multiValueCriterion,
            false,
            searchableFieldTypes,
            mock(OperationContext.class),
            QueryFilterRewriteChain.EMPTY);
    expected =
        "{\n"
            + "  \"terms\" : {\n"
            + "    \"testObjectField.numericField\" : [\n"
            + "      10.0,\n"
            + "      20.0\n"
            + "    ],\n"
            + "    \"boost\" : 1.0,\n"
            + "    \"_name\" : \"testObjectField.numericField\"\n"
            + "  }\n"
            + "}";
    assertEquals(result.toString(), expected);
  }

  @Test
  public void testOptimizePassWithSingleShouldClause() {
    // Test the basic should clause optimization
    BoolQueryBuilder boolQuery =
        QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("field1", "value1"))
            .minimumShouldMatch("1");

    boolean changed = ESUtils.optimizePass(boolQuery, true);
    assertTrue(changed);
    assertEquals(0, boolQuery.should().size());
    assertEquals(1, boolQuery.must().size());
    Assert.assertNull(boolQuery.minimumShouldMatch());
  }

  @Test
  public void testOptimizePassWithSingleShouldClauseToFilter() {
    // Test should clause optimization when considerScore is false
    BoolQueryBuilder boolQuery =
        QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("field1", "value1"))
            .minimumShouldMatch("1");

    boolean changed = ESUtils.optimizePass(boolQuery, false);
    assertTrue(changed);
    assertEquals(0, boolQuery.should().size());
    assertEquals(1, boolQuery.filter().size());
    Assert.assertNull(boolQuery.minimumShouldMatch());
  }

  @Test
  public void testOptimizePassWithPercentageMinimumShouldMatch() {
    // Test with 100% minimum should match
    BoolQueryBuilder boolQuery =
        QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("field1", "value1"))
            .minimumShouldMatch("100%");

    boolean changed = ESUtils.optimizePass(boolQuery, true);
    assertTrue(changed);
    assertEquals(0, boolQuery.should().size());
    assertEquals(1, boolQuery.must().size());
  }

  @Test
  public void testOptimizePassNoOptimizationMultipleShouldClauses() {
    // Test that optimization doesn't happen with multiple should clauses
    BoolQueryBuilder boolQuery =
        QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("field1", "value1"))
            .should(QueryBuilders.termQuery("field2", "value2"))
            .minimumShouldMatch("1");

    boolean changed = ESUtils.optimizePass(boolQuery, true);
    Assert.assertFalse(changed);
    assertEquals(2, boolQuery.should().size());
  }

  @Test
  public void testOptimizePassNoOptimizationNoMinimumShouldMatch() {
    // Test that optimization doesn't happen without minimumShouldMatch
    BoolQueryBuilder boolQuery =
        QueryBuilders.boolQuery().should(QueryBuilders.termQuery("field1", "value1"));

    boolean changed = ESUtils.optimizePass(boolQuery, true);
    Assert.assertFalse(changed);
    assertEquals(1, boolQuery.should().size());
  }

  @Test
  public void testOptimizePassFlattenNestedFilters() {
    // Test flattening of nested filter clauses
    BoolQueryBuilder innerBool =
        QueryBuilders.boolQuery()
            .filter(QueryBuilders.termQuery("field1", "value1"))
            .filter(QueryBuilders.termQuery("field2", "value2"));

    BoolQueryBuilder outerBool = QueryBuilders.boolQuery().filter(innerBool);

    boolean changed = ESUtils.optimizePass(outerBool, false);
    assertTrue(changed);
    assertEquals(2, outerBool.filter().size());
    // Check that the filters are now at the top level
    assertTrue(outerBool.filter().stream().allMatch(q -> q instanceof TermQueryBuilder));
  }

  @Test
  public void testOptimizePassDeeplyNestedFilters() {
    // Test flattening of deeply nested filter clauses
    BoolQueryBuilder level3 =
        QueryBuilders.boolQuery()
            .filter(QueryBuilders.termsQuery("source.urn", "urn:li:dataset:test-dataset-1"))
            .filter(QueryBuilders.termQuery("relationshipType", "DownstreamOf"))
            .filter(QueryBuilders.termsQuery("destination.entityType", "dataset"));

    BoolQueryBuilder level2 = QueryBuilders.boolQuery().filter(level3);

    BoolQueryBuilder level1 = QueryBuilders.boolQuery().filter(level2);

    BoolQueryBuilder rootQuery = QueryBuilders.boolQuery().filter(level1);

    // Run multiple optimization passes
    boolean changed = false;
    do {
      changed = ESUtils.optimizePass(rootQuery, false);
    } while (changed);

    // All filters should now be at the root level
    assertEquals(3, rootQuery.filter().size());
    assertEquals(0, rootQuery.must().size());
    assertEquals(0, rootQuery.should().size());
    assertEquals(0, rootQuery.mustNot().size());
  }

  @Test
  public void testOptimizePassMixedBoolQuery() {
    // Test that filters with must/should/mustNot clauses are not flattened
    BoolQueryBuilder innerBool =
        QueryBuilders.boolQuery()
            .must(QueryBuilders.termQuery("field1", "value1"))
            .filter(QueryBuilders.termQuery("field2", "value2"))
            .should(QueryBuilders.termQuery("field3", "value3"));

    BoolQueryBuilder outerBool = QueryBuilders.boolQuery().filter(innerBool);

    boolean changed = ESUtils.optimizePass(outerBool, false);
    Assert.assertFalse(changed);
    assertEquals(1, outerBool.filter().size());
    assertEquals(innerBool, outerBool.filter().get(0));
  }

  @Test
  public void testOptimizePassRecursiveOptimization() {
    // Test that nested queries are optimized recursively
    BoolQueryBuilder innerBool =
        QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("field1", "value1"))
            .minimumShouldMatch("1");

    BoolQueryBuilder outerBool = QueryBuilders.boolQuery().must(innerBool);

    boolean changed = ESUtils.optimizePass(outerBool, true);
    assertTrue(changed);

    // The inner bool query should have been optimized
    BoolQueryBuilder optimizedInner = (BoolQueryBuilder) outerBool.must().get(0);
    assertEquals(0, optimizedInner.should().size());
    assertEquals(1, optimizedInner.must().size());
  }

  @Test
  public void testOptimizeFullQuery() {
    // Test the full optimize method
    BoolQueryBuilder boolQuery =
        QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("field1", "value1"))
            .minimumShouldMatch("1");

    QueryBuilder result = ESUtils.queryOptimize(boolQuery, true);

    // Should be unwrapped to just the term query
    assertTrue(result instanceof TermQueryBuilder);
    TermQueryBuilder termQuery = (TermQueryBuilder) result;
    assertEquals("field1", termQuery.fieldName());
    assertEquals("value1", termQuery.value());
  }

  @Test
  public void testOptimizeWithSingleFilterUnwrap() {
    // Test unwrapping of bool query with single filter
    BoolQueryBuilder boolQuery =
        QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("field1", "value1"));

    QueryBuilder result = ESUtils.queryOptimize(boolQuery, false);

    // Should be unwrapped to just the term query
    assertTrue(result instanceof TermQueryBuilder);
    TermQueryBuilder termQuery = (TermQueryBuilder) result;
    assertEquals("field1", termQuery.fieldName());
  }

  @Test
  public void testOptimizeWithSingleMustNotNoUnwrap() {
    // Test that single mustNot clause is not unwrapped (needs bool wrapper)
    BoolQueryBuilder boolQuery =
        QueryBuilders.boolQuery().mustNot(QueryBuilders.termQuery("field1", "value1"));

    QueryBuilder result = ESUtils.queryOptimize(boolQuery, false);

    // Should remain a bool query
    assertTrue(result instanceof BoolQueryBuilder);
    BoolQueryBuilder resultBool = (BoolQueryBuilder) result;
    assertEquals(1, resultBool.mustNot().size());
  }

  @Test
  public void testOptimizeNullQuery() {
    // Test null handling
    QueryBuilder result = ESUtils.queryOptimize(null, false);
    Assert.assertNull(result);
  }

  @Test
  public void testOptimizeNonBoolQuery() {
    // Test that non-bool queries are returned unchanged
    TermQueryBuilder termQuery = QueryBuilders.termQuery("field1", "value1");
    QueryBuilder result = ESUtils.queryOptimize(termQuery, false);
    assertEquals(termQuery, result);
  }

  @Test
  public void testOptimizeComplexNestedStructure() {
    // Test a complex nested structure with multiple optimizations
    BoolQueryBuilder innerFilter =
        QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("field1", "value1"));

    BoolQueryBuilder innerShould =
        QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("field2", "value2"))
            .minimumShouldMatch("1");

    BoolQueryBuilder middleQuery = QueryBuilders.boolQuery().filter(innerFilter).must(innerShould);

    BoolQueryBuilder outerQuery = QueryBuilders.boolQuery().filter(middleQuery);

    // Use the public queryOptimize method instead of manually running passes
    QueryBuilder result = ESUtils.queryOptimize(outerQuery, false);

    // The result should be optimized
    Assert.assertNotNull(result);

    // After full optimization, we expect:
    // 1. innerShould's should clause converted to must (then to filter since considerScore=false)
    // 2. innerFilter's filter flattened into middleQuery
    // 3. middleQuery's filters flattened into outerQuery
    // 4. Possible unwrapping if only one clause remains

    // The exact structure depends on the optimization order, but we should not have
    // deeply nested bool queries with only filters
    if (result instanceof BoolQueryBuilder) {
      BoolQueryBuilder optimized = (BoolQueryBuilder) result;

      // Check that we don't have nested bool queries with only filters
      for (QueryBuilder clause : optimized.filter()) {
        if (clause instanceof BoolQueryBuilder) {
          BoolQueryBuilder nestedBool = (BoolQueryBuilder) clause;
          // If there's a nested bool, it should have more than just filters
          boolean hasNonFilterClauses =
              !nestedBool.must().isEmpty()
                  || !nestedBool.should().isEmpty()
                  || !nestedBool.mustNot().isEmpty();
          assertTrue(
              hasNonFilterClauses || nestedBool.filter().isEmpty(),
              "Nested bool query should not have only filter clauses");
        }
      }
    }
  }

  @Test
  public void testIsOptimizableWithVariousMinimumShouldMatch() {
    // Test various minimumShouldMatch formats
    BoolQueryBuilder query1 =
        QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("field", "value"))
            .minimumShouldMatch("1");
    assertTrue(ESUtils.isOptimizableShould(query1));

    BoolQueryBuilder query2 =
        QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("field", "value"))
            .minimumShouldMatch("100%");
    assertTrue(ESUtils.isOptimizableShould(query2));

    BoolQueryBuilder query3 =
        QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("field", "value"))
            .minimumShouldMatch("50%");
    Assert.assertFalse(ESUtils.isOptimizableShould(query3));

    BoolQueryBuilder query4 =
        QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("field", "value"))
            .minimumShouldMatch("2");
    Assert.assertFalse(ESUtils.isOptimizableShould(query4));
  }

  @Test
  public void testCanFlattenFilters() {
    // Test the canFlattenFilters method
    BoolQueryBuilder flattenable =
        QueryBuilders.boolQuery()
            .filter(QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("field1", "value1")));
    assertTrue(ESUtils.canFlattenFilters(flattenable));

    BoolQueryBuilder notFlattenable =
        QueryBuilders.boolQuery()
            .filter(QueryBuilders.boolQuery().must(QueryBuilders.termQuery("field1", "value1")));
    Assert.assertFalse(ESUtils.canFlattenFilters(notFlattenable));

    BoolQueryBuilder noNestedBool =
        QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("field1", "value1"));
    Assert.assertFalse(ESUtils.canFlattenFilters(noNestedBool));
  }

  @Test
  public void testCanUnwrap() {
    // Test the canUnwrap method
    BoolQueryBuilder singleMust =
        QueryBuilders.boolQuery().must(QueryBuilders.termQuery("field", "value"));
    assertTrue(ESUtils.canUnwrap(singleMust));

    BoolQueryBuilder singleFilter =
        QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("field", "value"));
    assertTrue(ESUtils.canUnwrap(singleFilter));

    BoolQueryBuilder multipleClauses =
        QueryBuilders.boolQuery()
            .must(QueryBuilders.termQuery("field1", "value1"))
            .filter(QueryBuilders.termQuery("field2", "value2"));
    Assert.assertFalse(ESUtils.canUnwrap(multipleClauses));

    BoolQueryBuilder withMinShouldMatch =
        QueryBuilders.boolQuery()
            .should(QueryBuilders.termQuery("field", "value"))
            .minimumShouldMatch("1");
    Assert.assertFalse(ESUtils.canUnwrap(withMinShouldMatch));
  }

  @Test
  public void testOptimizeComplexNestedShouldWithFilters() {
    // Build the complex nested structure programmatically

    // First branch: DownstreamOf relationship
    BoolQueryBuilder downstreamQuery =
        QueryBuilders.boolQuery()
            .filter(
                QueryBuilders.termsQuery(
                    "source.urn", "urn:li:dataset:(urn:li:dataPlatform:hive,logging_events,PROD)"))
            .filter(QueryBuilders.termQuery("relationshipType", "DownstreamOf"))
            .filter(QueryBuilders.termsQuery("destination.entityType", "dataset"));

    // Second branch: DataProcessInstanceProduces relationship
    BoolQueryBuilder dataProcessQuery =
        QueryBuilders.boolQuery()
            .filter(
                QueryBuilders.termsQuery(
                    "destination.urn",
                    "urn:li:dataset:(urn:li:dataPlatform:hive,logging_events,PROD)"))
            .filter(QueryBuilders.termQuery("relationshipType", "DataProcessInstanceProduces"))
            .filter(QueryBuilders.termsQuery("source.entityType", "dataProcessInstance"));

    // Third branch: Produces relationship
    BoolQueryBuilder producesQuery =
        QueryBuilders.boolQuery()
            .filter(
                QueryBuilders.termsQuery(
                    "destination.urn",
                    "urn:li:dataset:(urn:li:dataPlatform:hive,logging_events,PROD)"))
            .filter(QueryBuilders.termQuery("relationshipType", "Produces"))
            .filter(QueryBuilders.termsQuery("source.entityType", "dataJob"));

    // Inner should with three branches
    BoolQueryBuilder innerShould =
        QueryBuilders.boolQuery()
            .should(downstreamQuery)
            .should(dataProcessQuery)
            .should(producesQuery)
            .minimumShouldMatch("1");

    // Outer should with single clause
    BoolQueryBuilder outerShould =
        QueryBuilders.boolQuery().should(innerShould).minimumShouldMatch("1");

    // Root query with filter
    BoolQueryBuilder rootQuery = QueryBuilders.boolQuery().filter(outerShould);

    // Optimize the query
    QueryBuilder optimized = ESUtils.queryOptimize(rootQuery, false);

    // Verify the optimization results
    assertTrue(optimized instanceof BoolQueryBuilder);
    BoolQueryBuilder optimizedBool = (BoolQueryBuilder) optimized;

    // After optimization:
    // 1. Outer should with 1 clause -> converted to filter
    // 2. Inner should with 1 clause -> converted to filter
    // 3. Multiple unwrapping steps bring the innermost bool to the root
    // Result: The inner bool query with 3 should clauses is now at the root

    assertEquals(0, optimizedBool.filter().size(), "Should have no filter clauses");
    assertEquals(0, optimizedBool.must().size(), "Should have no must clauses");
    assertEquals(3, optimizedBool.should().size(), "Should have 3 should clauses at root");
    assertEquals(0, optimizedBool.mustNot().size(), "Should have no mustNot clauses");
    assertEquals("1", optimizedBool.minimumShouldMatch(), "Should have minimumShouldMatch=1");

    // Each of the 3 should clauses should be a bool query with 3 filters
    for (QueryBuilder shouldClause : optimizedBool.should()) {
      assertTrue(shouldClause instanceof BoolQueryBuilder);
      BoolQueryBuilder shouldBool = (BoolQueryBuilder) shouldClause;
      assertEquals(3, shouldBool.filter().size(), "Each branch should have 3 filter clauses");
      assertEquals(0, shouldBool.must().size());
      assertEquals(0, shouldBool.should().size());
      assertEquals(0, shouldBool.mustNot().size());
    }

    // Verify the actual filters in each branch
    BoolQueryBuilder branch1 = (BoolQueryBuilder) optimizedBool.should().get(0);
    assertTrue(
        branch1.filter().stream()
            .anyMatch(
                f ->
                    f instanceof TermsQueryBuilder
                        && ((TermsQueryBuilder) f).fieldName().equals("source.urn")));

    BoolQueryBuilder branch2 = (BoolQueryBuilder) optimizedBool.should().get(1);
    assertTrue(
        branch2.filter().stream()
            .anyMatch(
                f ->
                    f instanceof TermQueryBuilder
                        && ((TermQueryBuilder) f).value().equals("DataProcessInstanceProduces")));

    BoolQueryBuilder branch3 = (BoolQueryBuilder) optimizedBool.should().get(2);
    assertTrue(
        branch3.filter().stream()
            .anyMatch(
                f ->
                    f instanceof TermQueryBuilder
                        && ((TermQueryBuilder) f).value().equals("Produces")));
  }

  @Test
  public void testOptimizeComplexQueryFullyFlattened() {
    // Test a variant where all optimizations can be applied

    // Create a deeply nested structure with single should clauses that can be optimized
    BoolQueryBuilder leaf1 =
        QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("field1", "value1"));

    BoolQueryBuilder leaf2 =
        QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("field2", "value2"));

    // Single should that can be optimized
    BoolQueryBuilder middle1 = QueryBuilders.boolQuery().should(leaf1).minimumShouldMatch("1");

    // Single should that can be optimized
    BoolQueryBuilder middle2 = QueryBuilders.boolQuery().should(leaf2).minimumShouldMatch("1");

    // Bool with only filters that can be flattened
    BoolQueryBuilder filterOnly = QueryBuilders.boolQuery().filter(middle1).filter(middle2);

    // Root query
    BoolQueryBuilder rootQuery = QueryBuilders.boolQuery().filter(filterOnly);

    // Optimize
    QueryBuilder optimized = ESUtils.queryOptimize(rootQuery, false);

    // After optimization:
    // 1. middle1 and middle2 should clauses converted to filters
    // 2. filterOnly flattened into root
    // 3. leaf1 and leaf2 flattened
    // Result should be a single bool query with 2 term filters

    assertTrue(optimized instanceof BoolQueryBuilder);
    BoolQueryBuilder optimizedBool = (BoolQueryBuilder) optimized;

    assertEquals(2, optimizedBool.filter().size(), "Should have 2 filters at root level");

    // Both filters should be term queries, not bool queries
    for (QueryBuilder filter : optimizedBool.filter()) {
      assertTrue(
          filter instanceof TermQueryBuilder,
          "Filters should be term queries after full optimization");
    }
  }

  @Test
  public void testOptimizeDeepNestedAllFilters() {
    // Test the specific case from the example - deeply nested filters only
    BoolQueryBuilder level4 =
        QueryBuilders.boolQuery()
            .filter(QueryBuilders.termsQuery("source.urn", "urn:li:dataset:test"))
            .filter(QueryBuilders.termQuery("relationshipType", "DownstreamOf"))
            .filter(QueryBuilders.termsQuery("destination.entityType", "dataset"));

    BoolQueryBuilder level3 = QueryBuilders.boolQuery().filter(level4);

    BoolQueryBuilder level2 = QueryBuilders.boolQuery().filter(level3);

    BoolQueryBuilder level1 = QueryBuilders.boolQuery().filter(level2);

    // Optimize
    QueryBuilder optimized = ESUtils.queryOptimize(level1, false);

    // All nested bool queries with only filters should be flattened
    assertTrue(optimized instanceof BoolQueryBuilder);
    BoolQueryBuilder optimizedBool = (BoolQueryBuilder) optimized;

    // Should have 3 filters at the root level
    assertEquals(3, optimizedBool.filter().size());
    assertEquals(0, optimizedBool.must().size());
    assertEquals(0, optimizedBool.should().size());
    assertEquals(0, optimizedBool.mustNot().size());

    // All filters should be non-bool queries
    assertTrue(optimizedBool.filter().get(0) instanceof TermsQueryBuilder);
    assertTrue(optimizedBool.filter().get(1) instanceof TermQueryBuilder);
    assertTrue(optimizedBool.filter().get(2) instanceof TermsQueryBuilder);
  }

  @Test
  public void testOptimizeMixedShouldAndFilterNesting() {
    // Test a case with mixed should/filter nesting to ensure correct optimization

    BoolQueryBuilder innerFilter =
        QueryBuilders.boolQuery().filter(QueryBuilders.termQuery("status", "active"));

    BoolQueryBuilder shouldWithFilter =
        QueryBuilders.boolQuery().should(innerFilter).minimumShouldMatch("1");

    BoolQueryBuilder rootQuery =
        QueryBuilders.boolQuery()
            .must(QueryBuilders.termQuery("type", "dataset"))
            .filter(shouldWithFilter);

    // Optimize
    QueryBuilder optimized = ESUtils.queryOptimize(rootQuery, true);

    assertTrue(optimized instanceof BoolQueryBuilder);
    BoolQueryBuilder optimizedBool = (BoolQueryBuilder) optimized;

    // Should have the must clause preserved
    assertEquals(1, optimizedBool.must().size());

    // The should->filter optimization should have occurred
    // And the inner filter should be flattened
    assertEquals(1, optimizedBool.filter().size());

    // The filter should be the term query directly
    assertTrue(optimizedBool.filter().get(0) instanceof TermQueryBuilder);
    TermQueryBuilder filterTerm = (TermQueryBuilder) optimizedBool.filter().get(0);
    assertEquals("status", filterTerm.fieldName());
    assertEquals("active", filterTerm.value());
  }

  @Test(expectedExceptions = APIThrottleException.class)
  public void testComputePointInTimeThrottling() throws Exception {
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);

    // Simulate TOO_MANY_REQUESTS response
    OpenSearchStatusException throttleException =
        new OpenSearchStatusException("Too many requests", RestStatus.TOO_MANY_REQUESTS);

    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    when(mockClient.createPit(any(OperationContext.class), any(CreatePitRequest.class), any()))
        .thenThrow(throttleException);

    // Should throw APIThrottleException with appropriate retry duration
    ESUtils.computePointInTime(
        TestOperationContexts.systemContextNoSearchAuthorization(),
        null,
        "5m",
        mockClient,
        "test-index");
  }

  @Test
  public void testComputePointInTimeThrottlingCauseChain() throws IOException {
    SearchClientShim<?> mockClient = mock(SearchClientShim.class);

    OpenSearchStatusException throttleException =
        new OpenSearchStatusException("Too many requests", RestStatus.TOO_MANY_REQUESTS);

    when(mockClient.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);
    when(mockClient.createPit(any(OperationContext.class), any(CreatePitRequest.class), any()))
        .thenThrow(throttleException);

    try {
      ESUtils.computePointInTime(
          TestOperationContexts.systemContextNoSearchAuthorization(),
          null,
          "5m",
          mockClient,
          "test-index");
      fail("Should have thrown APIThrottleException");
    } catch (APIThrottleException e) {
      // Verify the cause is set correctly
      assertEquals(e.getCause(), throttleException);
      // Verify retry duration matches keepAlive
      assertTrue(e.getDurationMs() > 0);
    }
  }

  @Test
  public void testPrefixMatchExactIndex() {
    String id = ESUtils.getOpaqueIdHeaderValue("v1", "chartindex_v2", "chartindex_v2_123");
    assertTrue(ESUtils.prefixMatch(id, "v1", "chartindex_v2"));
  }

  @Test
  public void testPrefixMatchDoesNotMatchSiblingPrefixIndex() {
    // Regression: "<version>|chartindex_v2" must NOT match a sibling index whose name merely
    // starts with "chartindex_v2" (e.g. "chartindex_v2_semantic"), which would otherwise cause a
    // reindex to falsely re-attach to an unrelated task. Guaranteed by the trailing delimiter.
    String siblingId =
        ESUtils.getOpaqueIdHeaderValue("v1", "chartindex_v2_semantic", "chartindex_v2_semantic_1");
    Assert.assertFalse(ESUtils.prefixMatch(siblingId, "v1", "chartindex_v2"));
  }

  @Test
  public void testPrefixMatchVersionMismatch() {
    String id = ESUtils.getOpaqueIdHeaderValue("v2", "chartindex_v2", "chartindex_v2_1");
    Assert.assertFalse(ESUtils.prefixMatch(id, "v1", "chartindex_v2"));
  }

  @Test
  public void testPrefixMatchNullId() {
    Assert.assertFalse(ESUtils.prefixMatch(null, "v1", "chartindex_v2"));
  }
}
