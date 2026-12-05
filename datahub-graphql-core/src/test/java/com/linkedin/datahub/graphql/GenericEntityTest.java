package com.linkedin.datahub.graphql;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.authorization.config.ViewAuthorizationConfiguration;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.generated.Dataset;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.GenericEntity;
import com.linkedin.datahub.graphql.generated.Restricted;
import com.linkedin.datahub.graphql.resolvers.load.BatchGetEntitiesResolver;
import com.linkedin.datahub.graphql.resolvers.load.EntityTypeBatchResolver;
import com.linkedin.datahub.graphql.resolvers.load.EntityTypeResolver;
import com.linkedin.datahub.graphql.types.common.mappers.UrnToEntityMapper;
import com.linkedin.datahub.graphql.types.dataset.DatasetType;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.PartialEntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import graphql.schema.DataFetchingEnvironment;
import graphql.schema.GraphQLObjectType;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.OperationContextConfig;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;
import org.dataloader.DataLoader;
import org.dataloader.DataLoaderRegistry;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class GenericEntityTest {
  private static final Urn PLUGIN = UrnUtils.getUrn("urn:li:pluginThing:(a,PROD)");
  private static final Urn STOCK_UNMODELLED = UrnUtils.getUrn("urn:li:telemetry:client");
  private static final Urn DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hdfs,/data/a,PROD)");

  private QueryContext context;
  private OperationContext opContext;
  private EntityClient entityClient;

  @BeforeMethod
  public void setup() {
    EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.findEntitySpec(anyString())).thenReturn(Optional.empty());
    when(registry.findEntitySpec("pluginThing"))
        .thenReturn(Optional.of(mock(PartialEntitySpec.class)));
    when(registry.findEntitySpec("telemetry")).thenReturn(Optional.of(mock(EntitySpec.class)));
    opContext = mock(OperationContext.class);
    when(opContext.getEntityRegistry()).thenReturn(registry);
    context = mock(QueryContext.class);
    when(context.getOperationContext()).thenReturn(opContext);
    entityClient = mock(EntityClient.class);
  }

  @Test
  public void testOnlyPluginDefinedTypesMapToGenericEntity() {
    GenericEntity plugin = (GenericEntity) UrnToEntityMapper.map(context, PLUGIN);
    assertEquals(plugin.getUrn(), PLUGIN.toString());
    assertEquals(plugin.getType(), EntityType.OTHER);
    assertEquals(plugin.getEntityName(), "pluginThing");
    // A stock type GraphQL doesn't model keeps mapping to null.
    assertNull(UrnToEntityMapper.map(context, STOCK_UNMODELLED));
  }

  @Test
  public void testRootLookupAnswersMissingGenericEntityAsNull() throws Exception {
    when(entityClient.exists(opContext, PLUGIN)).thenReturn(false);
    assertNull(GmsGraphQLEngine.mapRootEntity(context, PLUGIN, entityClient));

    when(entityClient.exists(opContext, PLUGIN)).thenReturn(true);
    assertTrue(
        GmsGraphQLEngine.mapRootEntity(context, PLUGIN, entityClient) instanceof GenericEntity);
  }

  @Test
  public void testRootLookupOfTypedEntityChecksNothing() throws Exception {
    assertTrue(GmsGraphQLEngine.mapRootEntity(context, DATASET, entityClient) instanceof Dataset);
    verify(entityClient, never()).exists(any(), any(Urn.class));
  }

  @Test
  public void testRootLookupOfGenericEntity() {
    assertTrue(resolve(denyingViewContext(u -> true), "Query") instanceof GenericEntity);
    // Unviewable answers as missing, so the lookup can't reveal the entity.
    assertNull(resolve(denyingViewContext(u -> false), "Query"));
  }

  @Test
  public void testSearchHitOfGenericEntity() {
    assertTrue(resolve(denyingViewContext(u -> true), "SearchResult") instanceof GenericEntity);
    assertTrue(resolve(denyingViewContext(u -> false), "SearchResult") instanceof Restricted);
  }

  @Test
  public void testValueEntitiesLeaveOutGenericEntity() {
    // A structured property holding a plugin entity urn and a dataset urn: the generic entity has
    // no loader, so the batch path leaves it out instead of failing the request.
    final Dataset loaded = new Dataset();
    loaded.setUrn(DATASET.toString());
    final DataFetchingEnvironment environment = batchEnvironment(List.of(loaded));
    final List<Entity> values =
        List.of(UrnToEntityMapper.map(context, PLUGIN), UrnToEntityMapper.map(context, DATASET));

    final List<Entity> resolved =
        new BatchGetEntitiesResolver(List.of(new DatasetType(entityClient)), env -> values)
            .get(environment)
            .join();

    assertEquals(resolved, List.of(loaded));
  }

  @Test
  public void testAutoCompleteEntitiesLeaveOutGenericEntity() {
    final DataFetchingEnvironment environment = batchEnvironment(List.of());
    final List<Entity> hits = List.of(UrnToEntityMapper.map(context, PLUGIN));

    final List<Entity> resolved =
        new EntityTypeBatchResolver(List.of(new DatasetType(entityClient)), env -> hits)
            .get(environment)
            .join();

    assertTrue(resolved.isEmpty());
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  private DataFetchingEnvironment batchEnvironment(final List<Entity> loaderResult) {
    final DataLoader loader = mock(DataLoader.class);
    when(loader.loadMany(any(), any())).thenReturn(CompletableFuture.completedFuture(loaderResult));
    final DataLoaderRegistry registry = mock(DataLoaderRegistry.class);
    when(registry.getDataLoader(anyString())).thenReturn(loader);
    final DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getDataLoaderRegistry()).thenReturn(registry);
    when(environment.getContext()).thenReturn(context);
    when(environment.getParentType())
        .thenReturn(GraphQLObjectType.newObject().name("StructuredPropertiesEntry").build());
    return environment;
  }

  private static Object resolve(final QueryContext context, final String parentType) {
    final GenericEntity entity =
        GenericEntity.builder()
            .setUrn(PLUGIN.toString())
            .setType(EntityType.OTHER)
            .setEntityName(PLUGIN.getEntityType())
            .build();
    final DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getContext()).thenReturn(context);
    when(environment.getParentType())
        .thenReturn(GraphQLObjectType.newObject().name(parentType).build());
    return new EntityTypeResolver(List.of(), env -> entity).get(environment).join();
  }

  /** A session with view authorization on, whose authorizer lets the actor view what matches. */
  private static QueryContext denyingViewContext(final Predicate<Urn> viewable) {
    final Authorizer authorizer = mock(Authorizer.class);
    when(authorizer.authorize(any(AuthorizationRequest.class)))
        .thenAnswer(
            invocation -> {
              final AuthorizationRequest request = invocation.getArgument(0);
              final boolean allowed =
                  request
                      .getResourceSpec()
                      .map(spec -> viewable.test(UrnUtils.getUrn(spec.getEntity())))
                      .orElse(false);
              return new AuthorizationResult(
                  request,
                  allowed ? AuthorizationResult.Type.ALLOW : AuthorizationResult.Type.DENY,
                  "");
            });
    final Authentication authentication = new Authentication(new Actor(ActorType.USER, "test"), "");
    final OperationContext opContext =
        TestOperationContexts.systemContext(
                () ->
                    OperationContextConfig.builder()
                        .viewAuthorizationConfiguration(
                            ViewAuthorizationConfiguration.builder().enabled(true).build())
                        .build(),
                null,
                null,
                null,
                null,
                null,
                null,
                null)
            .asSession(RequestContext.TEST, authorizer, authentication);
    final QueryContext context = mock(QueryContext.class);
    when(context.getOperationContext()).thenReturn(opContext);
    when(context.getAuthentication()).thenReturn(authentication);
    return context;
  }
}
