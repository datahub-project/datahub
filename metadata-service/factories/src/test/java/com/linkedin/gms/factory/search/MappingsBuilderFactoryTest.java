package com.linkedin.gms.factory.search;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.linkedin.common.UrnArray;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.SetMode;
import com.linkedin.gms.factory.config.ConfigurationProvider;
import com.linkedin.metadata.config.StructuredPropertiesConfiguration;
import com.linkedin.metadata.config.search.ElasticSearchConfiguration;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.config.search.SearchComponent;
import com.linkedin.metadata.config.search.SearchConfiguration;
import com.linkedin.metadata.config.search.SearchV3Configuration;
import com.linkedin.metadata.config.search.SemanticSearchConfiguration;
import com.linkedin.metadata.search.elasticsearch.client.shim.impl.Es8SearchClientShim;
import com.linkedin.metadata.search.elasticsearch.client.shim.impl.OpenSearchSearchClientShim;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder;
import com.linkedin.metadata.search.elasticsearch.index.MappingsBuilder.IndexMapping;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.Sha256UrnEntityDocumentIdHasher;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.V3IndexKeys;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.ESIndexBuilder;
import com.linkedin.metadata.search.elasticsearch.indexbuilder.V3DocumentIdScheme;
import com.linkedin.metadata.search.elasticsearch.update.ESBulkProcessor;
import com.linkedin.metadata.search.utils.ESUtils;
import com.linkedin.metadata.utils.elasticsearch.IndexConventionImpl;
import com.linkedin.metadata.utils.elasticsearch.SearchClientShim;
import com.linkedin.structured.StructuredPropertyDefinition;
import com.linkedin.util.Pair;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.datahubproject.test.search.PartialNgramEntityRegistry;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.springframework.beans.factory.ObjectProvider;
import org.testng.annotations.Test;

public class MappingsBuilderFactoryTest {

  /** Non-default so a builder that fell back to {@link ESUtils#KEYWORD_MAXLENGTH} is caught. */
  private static final int CONFIGURED_KEYWORD_MAX_LENGTH = 1000;

  /**
   * The factory must hand the configured keyword limit to every {@code V2MappingsBuilder} it
   * builds. Tests that construct the builder directly cannot catch a factory that drops it.
   */
  @Test
  public void testFactoryWiresKeywordMaxLengthIntoV2Builders() throws Exception {
    EntityIndexConfiguration entityIndex =
        EntityIndexConfiguration.builder()
            .semanticSearch(new SemanticSearchConfiguration())
            .build();
    ElasticSearchConfiguration elasticSearch =
        ElasticSearchConfiguration.builder().entityIndex(entityIndex).build();

    ConfigurationProvider configProvider = new ConfigurationProvider();
    configProvider.setElasticSearch(elasticSearch);
    configProvider.setStructuredProperties(
        StructuredPropertiesConfiguration.builder()
            .keywordMaxLength(CONFIGURED_KEYWORD_MAX_LENGTH)
            .build());

    SearchClientShim<?> client = mock(SearchClientShim.class);
    when(client.partialNgramConfig()).thenReturn(OpenSearchSearchClientShim.PARTIAL_NGRAM_CONFIG);
    when(client.getEngineType()).thenReturn(SearchClientShim.SearchEngineType.OPENSEARCH_2);

    SearchClusterRegistry registry =
        SearchClusterRegistry.singleCluster(
            elasticSearch, client, mock(ESBulkProcessor.class), mock(ESIndexBuilder.class));

    MappingsBuilderFactory factory = new MappingsBuilderFactory();
    MappingsBuilder legacy = factory.createLegacyMappingsBuilder(configProvider, registry);
    MappingsBuilder semantic =
        factory.createSemanticSearchMappingsBuilder(
            configProvider, IndexConventionImpl.noPrefix("MD5", entityIndex), registry);

    assertConfiguredIgnoreAbove(legacy);
    assertConfiguredIgnoreAbove(semantic);
  }

  private static void assertConfiguredIgnoreAbove(MappingsBuilder builder) throws Exception {
    StructuredPropertyDefinition stringProp =
        new StructuredPropertyDefinition()
            .setVersion(null, SetMode.REMOVE_IF_NULL)
            .setQualifiedName("myStringProp")
            .setDisplayName("My String")
            .setEntityTypes(new UrnArray(Urn.createFromString("urn:li:entityType:dataset")))
            .setValueType(Urn.createFromString("urn:li:logicalType:STRING"));

    Map<String, Object> mappings =
        builder.getIndexMappingsForStructuredProperty(
            List.of(
                Pair.of(UrnUtils.getUrn("urn:li:structuredProperty:myStringProp"), stringProp)));

    @SuppressWarnings("unchecked")
    Map<String, Object> stringMapping = (Map<String, Object>) mappings.get("myStringProp");
    int expected = ESUtils.keywordIgnoreAboveForMaxBytes(CONFIGURED_KEYWORD_MAX_LENGTH);
    assertNotEquals(
        expected,
        ESUtils.keywordIgnoreAboveForMaxBytes(ESUtils.KEYWORD_MAXLENGTH),
        "configured limit must differ from the default for this test to mean anything");
    assertEquals(
        stringMapping.get(ESUtils.IGNORE_ABOVE),
        expected,
        "STRING structured property ignore_above must come from structuredProperties.keywordMaxLength");
  }

  /** Search V3 does not support autocomplete, so its mappings have no autocomplete field. */
  @Test
  public void testV3MappingsHaveNoAutocompleteField() {
    Map<String, Object> properties =
        datasetV3Properties(
            v3ClientWithNgramConfig(OpenSearchSearchClientShim.PARTIAL_NGRAM_CONFIG));
    assertNotNull(properties.get("name"));
    assertNull(properties.get("autocomplete"));
    assertNull(properties.get("_search"));
  }

  /**
   * V3 partial-ngram fields take their shape from the V3 search client. ES8 strips {@code
   * doc_values: false} from {@code search_as_you_type}, so authoring it there would never match the
   * mapping the cluster returns and every system update would see a mapping diff.
   */
  @Test
  public void testV3PartialNgramFieldsUseV3ClientConfig() {
    OperationContext opContext =
        TestOperationContexts.systemContextNoSearchAuthorization(new PartialNgramEntityRegistry());

    List<Map<String, Object>> es8Partials =
        searchAsYouTypeFields(
            v3Mappings(
                v3ClientWithNgramConfig(Es8SearchClientShim.PARTIAL_NGRAM_CONFIG), opContext));
    assertFalse(
        es8Partials.isEmpty(), "the TEXT_PARTIAL subfield should map to search_as_you_type");
    es8Partials.forEach(field -> assertFalse(field.containsKey("doc_values"), field.toString()));

    List<Map<String, Object>> openSearchPartials =
        searchAsYouTypeFields(
            v3Mappings(
                v3ClientWithNgramConfig(OpenSearchSearchClientShim.PARTIAL_NGRAM_CONFIG),
                opContext));
    assertFalse(openSearchPartials.isEmpty());
    openSearchPartials.forEach(field -> assertEquals(field.get("doc_values"), "false"));
  }

  private static SearchClientShim<?> v3ClientWithNgramConfig(Map<String, String> ngramConfig) {
    SearchClientShim<?> v3Client = mock(SearchClientShim.class);
    when(v3Client.partialNgramConfig()).thenReturn(ngramConfig);
    return v3Client;
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> datasetV3Properties(SearchClientShim<?> v3Client) {
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    return (Map<String, Object>)
        v3IndexMappings(v3Client, opContext).stream()
            .filter(mapping -> mapping.getIndexName().endsWith("datasetindex_v3"))
            .findFirst()
            .orElseThrow()
            .getMappings()
            .get("properties");
  }

  private static List<Map<String, Object>> v3Mappings(
      SearchClientShim<?> v3Client, OperationContext opContext) {
    return v3IndexMappings(v3Client, opContext).stream()
        .map(IndexMapping::getMappings)
        .collect(Collectors.toList());
  }

  private static Collection<IndexMapping> v3IndexMappings(
      SearchClientShim<?> v3Client, OperationContext opContext) {
    SearchClusterRegistry searchClusterRegistry = mock(SearchClusterRegistry.class);
    doReturn(v3Client).when(searchClusterRegistry).clientFor(SearchComponent.SEARCH_V3);
    when(searchClusterRegistry.configFor(SearchComponent.SEARCH_V3))
        .thenReturn(
            ElasticSearchConfiguration.builder()
                .entityIndex(
                    EntityIndexConfiguration.builder()
                        .v3(EntityIndexVersionConfiguration.builder().enabled(true).build())
                        .build())
                .build());
    ConfigurationProvider configProvider = mock(ConfigurationProvider.class);
    when(configProvider.getStructuredProperties())
        .thenReturn(StructuredPropertiesConfiguration.builder().keywordMaxLength(512).build());

    MappingsBuilder mappingsBuilder =
        new MappingsBuilderFactory()
            .createMultiEntityMappingsBuilder(
                configProvider,
                searchClusterRegistry,
                null,
                new V3DocumentIdScheme(new Sha256UrnEntityDocumentIdHasher()));
    return mappingsBuilder.getIndexMappings(opContext);
  }

  @SuppressWarnings("unchecked")
  private static List<Map<String, Object>> searchAsYouTypeFields(Object node) {
    List<Map<String, Object>> found = new ArrayList<>();
    if (node instanceof Map<?, ?> map) {
      if ("search_as_you_type".equals(map.get("type"))) {
        found.add((Map<String, Object>) map);
      }
      map.values().forEach(child -> found.addAll(searchAsYouTypeFields(child)));
    } else if (node instanceof Collection<?> children) {
      children.forEach(child -> found.addAll(searchAsYouTypeFields(child)));
    }
    return found;
  }

  /**
   * The legacy bean exists whenever V2 or V3 is on, and the semantic bean also needs semantic
   * search. A fresh install leaves them out of the index build, and a hold that flips the live V2
   * flag includes them.
   */
  @Test
  public void testV3DefaultOmitsV2MappingsUntilTheLiveFlagIsOn() {
    MappingsBuilder legacy = mappingNamed("datasetindex_v2");
    MappingsBuilder v3 = mappingNamed("datasetindex_v3");
    MappingsBuilder semantic = mappingNamed("datasetindex_v2_semantic");
    ElasticSearchConfiguration config =
        ElasticSearchConfiguration.builder()
            .entityIndex(
                EntityIndexConfiguration.builder()
                    .v2(EntityIndexVersionConfiguration.builder().enabled(false).build())
                    .v3(EntityIndexVersionConfiguration.builder().enabled(true).build())
                    .build())
            .build();

    ConfigurationProvider configurationProvider = mock(ConfigurationProvider.class);
    when(configurationProvider.getElasticSearch()).thenReturn(config);
    ObjectProvider<ElasticSearchConfiguration> liveConfig = absentElasticSearchBean();

    MappingsBuilderFactory factory = new MappingsBuilderFactory();
    assertEquals(
        indexNames(factory.getInstance(configurationProvider, liveConfig, legacy, v3, semantic)),
        Set.of("datasetindex_v3"));

    config.getEntityIndex().getV2().setEnabled(true);
    assertEquals(
        indexNames(factory.getInstance(configurationProvider, liveConfig, legacy, v3, semantic)),
        Set.of("datasetindex_v2", "datasetindex_v3", "datasetindex_v2_semantic"));
  }

  /** No ElasticSearchConfiguration bean, as in tests that do not load the search factory. */
  @SuppressWarnings("unchecked")
  private static ObjectProvider<ElasticSearchConfiguration> absentElasticSearchBean() {
    ObjectProvider<ElasticSearchConfiguration> provider = mock(ObjectProvider.class);
    when(provider.getIfAvailable(any()))
        .thenAnswer(
            invocation -> {
              Supplier<ElasticSearchConfiguration> fallback = invocation.getArgument(0);
              return fallback.get();
            });
    return provider;
  }

  private static MappingsBuilder mappingNamed(String indexName) {
    MappingsBuilder builder = mock(MappingsBuilder.class);
    IndexMapping mapping = IndexMapping.builder().indexName(indexName).mappings(Map.of()).build();
    doReturn(List.of(mapping)).when(builder).getIndexMappings(any(OperationContext.class), any());
    return builder;
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testCreateMultiEntityMappingsBuilderWiresBusinessAttributeExpansionFlag() {
    OperationContext opContext = TestOperationContexts.systemContextNoSearchAuthorization();
    SearchClientShim<?> v3Client =
        v3ClientWithNgramConfig(OpenSearchSearchClientShim.PARTIAL_NGRAM_CONFIG);
    String schemaFieldIndexName =
        opContext
            .getSearchContext()
            .getIndexConvention()
            .getEntityIndexNameV3(
                opContext,
                V3IndexKeys.resolve(opContext.getEntityRegistry().getEntitySpec("schemaField")));

    Map<String, Object> defaultProps =
        schemaFieldV3Properties(v3Client, opContext, schemaFieldIndexName, false);
    assertEquals(defaultProps.get("businessAttributeRef"), Map.of("type", "keyword"));

    Map<String, Object> expandedProps =
        schemaFieldV3Properties(v3Client, opContext, schemaFieldIndexName, true);
    Map<String, Object> expandedRef =
        (Map<String, Object>) expandedProps.get("businessAttributeRef");
    assertTrue(
        ((Map<String, Object>) expandedRef.get("properties")).containsKey("urn"),
        expandedRef.toString());
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> schemaFieldV3Properties(
      SearchClientShim<?> v3Client,
      OperationContext opContext,
      String schemaFieldIndexName,
      boolean expansionEnabled) {
    SearchClusterRegistry searchClusterRegistry = mock(SearchClusterRegistry.class);
    doReturn(v3Client).when(searchClusterRegistry).clientFor(SearchComponent.SEARCH_V3);
    EntityIndexConfiguration entityIndex =
        EntityIndexConfiguration.builder()
            .v3(EntityIndexVersionConfiguration.builder().enabled(true).build())
            .build();
    when(searchClusterRegistry.configFor(SearchComponent.SEARCH_V3))
        .thenReturn(ElasticSearchConfiguration.builder().entityIndex(entityIndex).build());

    ConfigurationProvider configProvider = new ConfigurationProvider();
    configProvider.setStructuredProperties(
        StructuredPropertiesConfiguration.builder().keywordMaxLength(512).build());
    configProvider.setElasticSearch(
        ElasticSearchConfiguration.builder()
            .entityIndex(entityIndex)
            .search(
                SearchConfiguration.builder()
                    .v3(
                        new SearchV3Configuration()
                            .setBusinessAttributeExpansionEnabled(expansionEnabled))
                    .build())
            .build());

    MappingsBuilder mappingsBuilder =
        new MappingsBuilderFactory()
            .createMultiEntityMappingsBuilder(
                configProvider,
                searchClusterRegistry,
                null,
                new V3DocumentIdScheme(new Sha256UrnEntityDocumentIdHasher()));
    return (Map<String, Object>)
        mappingsBuilder.getIndexMappings(opContext).stream()
            .filter(mapping -> mapping.getIndexName().equals(schemaFieldIndexName))
            .findFirst()
            .orElseThrow()
            .getMappings()
            .get("properties");
  }

  private static Set<String> indexNames(MappingsBuilder builder) {
    return builder
        .getIndexMappings(TestOperationContexts.systemContextNoSearchAuthorization())
        .stream()
        .map(IndexMapping::getIndexName)
        .collect(Collectors.toSet());
  }
}
