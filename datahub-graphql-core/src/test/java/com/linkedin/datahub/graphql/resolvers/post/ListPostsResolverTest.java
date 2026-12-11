package com.linkedin.datahub.graphql.resolvers.post;

import static com.linkedin.datahub.graphql.TestUtils.*;
import static com.linkedin.metadata.Constants.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import com.datahub.authentication.Authentication;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.linkedin.common.Media;
import com.linkedin.common.MediaType;
import com.linkedin.common.url.Url;
import com.linkedin.common.urn.Urn;
import com.linkedin.datahub.graphql.QueryContext;
import com.linkedin.datahub.graphql.generated.AndFilterInput;
import com.linkedin.datahub.graphql.generated.FacetFilterInput;
import com.linkedin.datahub.graphql.generated.FilterOperator;
import com.linkedin.datahub.graphql.generated.ListPostsInput;
import com.linkedin.datahub.graphql.generated.ListPostsResult;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.config.search.EntityIndexConfiguration;
import com.linkedin.metadata.config.search.EntityIndexVersionConfiguration;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResult;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.search.elasticsearch.index.entity.v3.MappingConstants;
import com.linkedin.metadata.utils.StrictHandling;
import com.linkedin.metadata.utils.TolerantHandling;
import com.linkedin.metadata.utils.UnknownDataHandlingsForTests;
import com.linkedin.policy.DataHubRoleInfo;
import com.linkedin.post.PostContent;
import com.linkedin.post.PostContentType;
import com.linkedin.post.PostInfo;
import com.linkedin.post.PostType;
import graphql.schema.DataFetchingEnvironment;
import java.net.URISyntaxException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class ListPostsResolverTest {
  private static Map<Urn, EntityResponse> _entityResponseMap;
  private static final String POST_URN_STRING = "urn:li:post:examplePost";
  private static final MediaType POST_MEDIA_TYPE = MediaType.IMAGE;
  private static final String POST_MEDIA_LOCATION =
      "https://docs.datahub.com/img/datahub-logo-color-light-horizontal.svg";
  private static final PostContentType POST_CONTENT_TYPE = PostContentType.LINK;
  private static final String POST_TITLE = "title";
  private static final String POST_DESCRIPTION = "description";
  private static final String POST_LINK = "https://docs.datahub.com";
  private static final Media MEDIA =
      new Media().setType(POST_MEDIA_TYPE).setLocation(new Url(POST_MEDIA_LOCATION));
  private static final PostContent POST_CONTENT =
      new PostContent()
          .setType(POST_CONTENT_TYPE)
          .setTitle(POST_TITLE)
          .setDescription(POST_DESCRIPTION)
          .setLink(new Url(POST_LINK))
          .setMedia(MEDIA);
  private static final PostType POST_TYPE = PostType.HOME_PAGE_ANNOUNCEMENT;

  private EntityClient _entityClient;
  private ListPostsResolver _resolver;
  private DataFetchingEnvironment _dataFetchingEnvironment;
  private Authentication _authentication;

  private Map<Urn, EntityResponse> getMockPostsEntityResponse() throws URISyntaxException {
    Urn postUrn = Urn.createFromString(POST_URN_STRING);

    EntityResponse entityResponse = new EntityResponse().setUrn(postUrn);
    PostInfo postInfo = new PostInfo();
    postInfo.setType(POST_TYPE);
    postInfo.setContent(POST_CONTENT);
    DataHubRoleInfo dataHubRoleInfo = new DataHubRoleInfo();
    dataHubRoleInfo.setDescription(postUrn.toString());
    dataHubRoleInfo.setName(postUrn.toString());
    entityResponse.setAspects(
        new EnvelopedAspectMap(
            ImmutableMap.of(
                DATAHUB_ROLE_INFO_ASPECT_NAME,
                new EnvelopedAspect().setValue(new Aspect(dataHubRoleInfo.data())))));

    return ImmutableMap.of(postUrn, entityResponse);
  }

  @BeforeMethod
  public void setupTest() throws Exception {
    _entityResponseMap = getMockPostsEntityResponse();

    _entityClient = mock(EntityClient.class);
    _dataFetchingEnvironment = mock(DataFetchingEnvironment.class);
    _authentication = mock(Authentication.class);

    _resolver = new ListPostsResolver(_entityClient);
  }

  @Test
  public void testNotAuthorizedFails() {
    QueryContext mockContext = getMockDenyContext();
    when(_dataFetchingEnvironment.getContext()).thenReturn(mockContext);

    assertThrows(() -> _resolver.get(_dataFetchingEnvironment).join());
  }

  @Test
  public void testListPosts() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(_dataFetchingEnvironment.getContext()).thenReturn(mockContext);
    when(mockContext.getAuthentication()).thenReturn(_authentication);

    ListPostsInput input = new ListPostsInput();
    when(_dataFetchingEnvironment.getArgument("input")).thenReturn(input);
    final SearchResult roleSearchResult =
        new SearchResult()
            .setMetadata(new SearchResultMetadata())
            .setFrom(0)
            .setPageSize(10)
            .setNumEntities(1);
    roleSearchResult.setEntities(
        new SearchEntityArray(
            ImmutableList.of(new SearchEntity().setEntity(Urn.createFromString(POST_URN_STRING)))));

    when(_entityClient.search(
            any(), eq(POST_ENTITY_NAME), any(), eq(null), any(), anyInt(), anyInt()))
        .thenReturn(roleSearchResult);
    when(_entityClient.batchGetV2(any(), eq(POST_ENTITY_NAME), any(), any()))
        .thenReturn(_entityResponseMap);

    ListPostsResult result = _resolver.get(_dataFetchingEnvironment).join();
    assertEquals(result.getStart(), 0);
    assertEquals(result.getCount(), 10);
    assertEquals(result.getTotal(), 1);
    assertEquals(result.getPosts().size(), 1);
  }

  @Test
  public void testListPostsKeepsSearchOrder() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(_dataFetchingEnvironment.getContext()).thenReturn(mockContext);
    when(mockContext.getAuthentication()).thenReturn(_authentication);
    when(_dataFetchingEnvironment.getArgument("input")).thenReturn(new ListPostsInput());

    final Urn newerUrn = Urn.createFromString("urn:li:post:newer");
    final Urn olderUrn = Urn.createFromString("urn:li:post:older");
    final SearchResult searchResult =
        new SearchResult()
            .setMetadata(new SearchResultMetadata())
            .setFrom(0)
            .setPageSize(2)
            .setNumEntities(2);
    searchResult.setEntities(
        new SearchEntityArray(
            ImmutableList.of(
                new SearchEntity().setEntity(newerUrn), new SearchEntity().setEntity(olderUrn))));

    final Map<Urn, EntityResponse> responses = new LinkedHashMap<>();
    responses.put(
        olderUrn, new EntityResponse().setUrn(olderUrn).setAspects(new EnvelopedAspectMap()));
    responses.put(
        newerUrn, new EntityResponse().setUrn(newerUrn).setAspects(new EnvelopedAspectMap()));

    when(_entityClient.search(
            any(), eq(POST_ENTITY_NAME), any(), eq(null), any(), anyInt(), anyInt()))
        .thenReturn(searchResult);
    when(_entityClient.batchGetV2(any(), eq(POST_ENTITY_NAME), any(), any())).thenReturn(responses);

    ListPostsResult result = _resolver.get(_dataFetchingEnvironment).join();
    assertEquals(
        result.getPosts().stream().map(post -> post.getUrn()).collect(Collectors.toList()),
        ImmutableList.of(newerUrn.toString(), olderUrn.toString()));
  }

  @Test
  public void testListPostsWithResourceUrnPassesValuesOnlyFilter() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(_dataFetchingEnvironment.getContext()).thenReturn(mockContext);
    when(mockContext.getAuthentication()).thenReturn(_authentication);

    final String resourceUrn = "urn:li:dataset:(urn:li:dataPlatform:snowflake,db.tbl,PROD)";
    ListPostsInput input = new ListPostsInput();
    input.setResourceUrn(resourceUrn);
    when(_dataFetchingEnvironment.getArgument("input")).thenReturn(input);

    final SearchResult roleSearchResult =
        new SearchResult()
            .setMetadata(new SearchResultMetadata())
            .setFrom(0)
            .setPageSize(10)
            .setNumEntities(1);
    roleSearchResult.setEntities(
        new SearchEntityArray(
            ImmutableList.of(new SearchEntity().setEntity(Urn.createFromString(POST_URN_STRING)))));

    when(_entityClient.search(
            any(), eq(POST_ENTITY_NAME), any(), any(Filter.class), any(), anyInt(), anyInt()))
        .thenReturn(roleSearchResult);
    when(_entityClient.batchGetV2(any(), eq(POST_ENTITY_NAME), any(), any()))
        .thenReturn(_entityResponseMap);

    _resolver.get(_dataFetchingEnvironment).join();

    ArgumentCaptor<Filter> filterCaptor = ArgumentCaptor.forClass(Filter.class);
    verify(_entityClient)
        .search(any(), eq(POST_ENTITY_NAME), eq(""), filterCaptor.capture(), any(), eq(0), eq(20));

    Filter passed = filterCaptor.getValue();
    assertEquals(passed.getOr().get(0).getAnd().get(0).getValues().get(0), resourceUrn);
    assertEquals(passed.getOr().get(0).getAnd().get(0).getField(), "target");
  }

  @Test
  public void testAuditTimeFiltersMapToSystemFieldsOnlyForSearchV3() throws Exception {
    ListPostsResolver searchV2Resolver = new ListPostsResolver(_entityClient);
    assertEquals(filteredField(searchV2Resolver, "lastModified"), "lastModified");
    assertEquals(filteredField(searchV2Resolver, "created"), "created");

    EntityIndexConfiguration searchV3 =
        EntityIndexConfiguration.builder()
            .v2(EntityIndexVersionConfiguration.builder().enabled(false).build())
            .v3(EntityIndexVersionConfiguration.builder().enabled(true).build())
            .build();
    ListPostsResolver searchV3Resolver = new ListPostsResolver(_entityClient, searchV3);
    assertEquals(
        filteredField(searchV3Resolver, "lastModified"),
        MappingConstants.SYSTEM_MODIFIED_TIME_FIELD);
    assertEquals(
        filteredField(searchV3Resolver, "created"), MappingConstants.SYSTEM_CREATED_TIME_FIELD);
  }

  /** Lists posts filtered on the given field and returns the field the search was sent. */
  private String filteredField(ListPostsResolver resolver, String field) throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(_dataFetchingEnvironment.getContext()).thenReturn(mockContext);
    when(mockContext.getAuthentication()).thenReturn(_authentication);

    ListPostsInput input = new ListPostsInput();
    input.setOrFilters(
        List.of(
            new AndFilterInput(
                List.of(
                    new FacetFilterInput(
                        field, List.of("1700000000000"), false, FilterOperator.GREATER_THAN)))));
    when(_dataFetchingEnvironment.getArgument("input")).thenReturn(input);

    clearInvocations(_entityClient);
    when(_entityClient.search(
            any(), eq(POST_ENTITY_NAME), any(), any(Filter.class), any(), anyInt(), anyInt()))
        .thenReturn(
            new SearchResult()
                .setMetadata(new SearchResultMetadata())
                .setFrom(0)
                .setPageSize(0)
                .setNumEntities(0)
                .setEntities(new SearchEntityArray()));
    when(_entityClient.batchGetV2(any(), eq(POST_ENTITY_NAME), any(), any())).thenReturn(Map.of());

    resolver.get(_dataFetchingEnvironment).join();

    ArgumentCaptor<Filter> filterCaptor = ArgumentCaptor.forClass(Filter.class);
    verify(_entityClient)
        .search(
            any(), eq(POST_ENTITY_NAME), any(), filterCaptor.capture(), any(), anyInt(), anyInt());
    return filterCaptor.getValue().getOr().get(0).getAnd().get(0).getField();
  }

  @Test
  public void testListPostsLeavesOutPostOfTypeFromNewerVersion() throws Exception {
    QueryContext mockContext = getMockAllowContext();
    when(_dataFetchingEnvironment.getContext()).thenReturn(mockContext);
    when(mockContext.getAuthentication()).thenReturn(_authentication);
    when(_dataFetchingEnvironment.getArgument("input")).thenReturn(new ListPostsInput());
    final Urn knownUrn = Urn.createFromString("urn:li:post:known");
    final Urn newerUrn = Urn.createFromString("urn:li:post:newer");
    final SearchResult searchResult =
        new SearchResult()
            .setMetadata(new SearchResultMetadata())
            .setFrom(0)
            .setPageSize(10)
            .setNumEntities(2);
    searchResult.setEntities(
        new SearchEntityArray(
            ImmutableList.of(
                new SearchEntity().setEntity(knownUrn), new SearchEntity().setEntity(newerUrn))));
    when(_entityClient.search(
            any(), eq(POST_ENTITY_NAME), any(), eq(null), any(), anyInt(), anyInt()))
        .thenReturn(searchResult);
    final PostInfo newerInfo = postInfo();
    newerInfo.data().put("type", "POST_TYPE_FROM_NEWER_BUILD");
    when(_entityClient.batchGetV2(any(), eq(POST_ENTITY_NAME), any(), any()))
        .thenReturn(
            ImmutableMap.of(
                knownUrn,
                postResponse(knownUrn, postInfo()),
                newerUrn,
                postResponse(newerUrn, newerInfo)));

    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    try {
      ListPostsResult result = _resolver.get(_dataFetchingEnvironment).join();
      assertEquals(result.getPosts().size(), 1);
      assertEquals(result.getPosts().get(0).getUrn(), knownUrn.toString());
    } finally {
      UnknownDataHandlingsForTests.reset();
    }
    UnknownDataHandlingsForTests.use(StrictHandling.INSTANCE);
    try {
      assertThrows(() -> _resolver.get(_dataFetchingEnvironment).join());
    } finally {
      UnknownDataHandlingsForTests.reset();
    }
  }

  private static PostInfo postInfo() {
    return new PostInfo()
        .setType(POST_TYPE)
        .setContent(POST_CONTENT)
        .setCreated(0L)
        .setLastModified(0L);
  }

  private static EntityResponse postResponse(Urn urn, PostInfo info) {
    return new EntityResponse()
        .setUrn(urn)
        .setEntityName(POST_ENTITY_NAME)
        .setAspects(
            new EnvelopedAspectMap(
                ImmutableMap.of(
                    POST_INFO_ASPECT_NAME,
                    new EnvelopedAspect().setValue(new Aspect(info.data())))));
  }
}
