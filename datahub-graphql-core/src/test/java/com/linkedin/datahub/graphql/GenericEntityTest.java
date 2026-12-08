package com.linkedin.datahub.graphql;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import com.datahub.authentication.Actor;
import com.datahub.authentication.ActorType;
import com.datahub.authentication.Authentication;
import com.datahub.authorization.AuthorizationRequest;
import com.datahub.authorization.AuthorizationResult;
import com.datahub.authorization.config.ViewAuthorizationConfiguration;
import com.datahub.plugins.auth.authorization.Authorizer;
import com.linkedin.common.GlobalTags;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.Status;
import com.linkedin.common.TagAssociation;
import com.linkedin.common.TagAssociationArray;
import com.linkedin.common.urn.TagUrn;
import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.graphql.generated.Dataset;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.generated.GenericEntity;
import com.linkedin.datahub.graphql.resolvers.load.BatchGetEntitiesResolver;
import com.linkedin.datahub.graphql.resolvers.load.EntityTypeResolver;
import com.linkedin.datahub.graphql.types.common.mappers.UrnToEntityMapper;
import com.linkedin.datahub.graphql.types.dataset.DatasetType;
import com.linkedin.datahub.graphql.types.generic.GenericEntityMapper;
import com.linkedin.datahub.graphql.types.generic.GenericEntityType;
import com.linkedin.entity.Aspect;
import com.linkedin.entity.EntityResponse;
import com.linkedin.entity.EnvelopedAspect;
import com.linkedin.entity.EnvelopedAspectMap;
import com.linkedin.entity.client.EntityClient;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.PartialEntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.EntityKeyUtils;
import graphql.ExecutionResult;
import graphql.execution.DataFetcherResult;
import graphql.language.Field;
import graphql.language.SelectionSet;
import graphql.schema.DataFetchingEnvironment;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.OperationContextConfig;
import io.datahubproject.metadata.context.RequestContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import org.dataloader.DataLoader;
import org.dataloader.DataLoaderRegistry;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class GenericEntityTest {
  private static final Urn PLUGIN_A = UrnUtils.getUrn("urn:li:pluginThing:(a,PROD)");
  private static final Urn PLUGIN_B = UrnUtils.getUrn("urn:li:pluginThing:(b,PROD)");
  private static final Urn OTHER_PLUGIN = UrnUtils.getUrn("urn:li:otherThing:x");
  private static final Urn STOCK_UNMODELLED = UrnUtils.getUrn("urn:li:telemetry:client");
  private static final Urn DATASET =
      UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hdfs,/data/a,PROD)");

  private QueryContext context;
  private OperationContext opContext;
  private EntityClient entityClient;

  @BeforeMethod
  public void setup() {
    final EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.findEntitySpec(anyString())).thenReturn(Optional.empty());
    final PartialEntitySpec pluginThing =
        pluginSpec("pluginThing", "pluginThingKey", "ownership", "status", "pluginAspect");
    // Registry lookups ignore case; the registry's spelling is the entity name.
    when(registry.findEntitySpec("pluginThing")).thenReturn(Optional.of(pluginThing));
    when(registry.findEntitySpec("pluginthing")).thenReturn(Optional.of(pluginThing));
    final PartialEntitySpec otherThing = pluginSpec("otherThing", "otherThingKey");
    when(registry.findEntitySpec("otherThing")).thenReturn(Optional.of(otherThing));
    when(registry.findEntitySpec("telemetry")).thenReturn(Optional.of(mock(EntitySpec.class)));
    opContext = mock(OperationContext.class);
    when(opContext.getEntityRegistry()).thenReturn(registry);
    when(opContext.getOperationContextConfig())
        .thenReturn(
            OperationContextConfig.builder()
                .viewAuthorizationConfiguration(
                    ViewAuthorizationConfiguration.builder().enabled(false).build())
                .build());
    context = mock(QueryContext.class);
    when(context.getOperationContext()).thenReturn(opContext);
    entityClient = mock(EntityClient.class);
  }

  @Test
  public void testOnlyPluginDefinedTypesMapToGenericEntity() {
    final GenericEntity plugin = (GenericEntity) UrnToEntityMapper.map(context, PLUGIN_A);
    assertEquals(plugin.getUrn(), PLUGIN_A.toString());
    assertEquals(plugin.getType(), EntityType.OTHER);
    assertEquals(plugin.getEntityName(), "pluginThing");
    final Urn otherCase = UrnUtils.getUrn("urn:li:pluginthing:(a,PROD)");
    assertEquals(
        ((GenericEntity) UrnToEntityMapper.map(context, otherCase)).getEntityName(), "pluginThing");
    // A stock type GraphQL doesn't model keeps mapping to null.
    assertNull(UrnToEntityMapper.map(context, STOCK_UNMODELLED));
  }

  @Test
  public void testBatchLoadFetchesOncePerRegistryNameInInputOrder() throws Exception {
    when(entityClient.batchGetV2(eq(opContext), eq("pluginThing"), any(), any()))
        .thenReturn(
            Map.of(
                PLUGIN_A, response(PLUGIN_A, "pluginThing", Map.of()),
                PLUGIN_B, response(PLUGIN_B, "pluginThing", Map.of())));
    when(entityClient.batchGetV2(eq(opContext), eq("otherThing"), any(), any()))
        .thenReturn(Map.of(OTHER_PLUGIN, response(OTHER_PLUGIN, "otherThing", Map.of())));

    final List<DataFetcherResult<GenericEntity>> results =
        new GenericEntityType(entityClient)
            .batchLoad(
                List.of(PLUGIN_A.toString(), OTHER_PLUGIN.toString(), PLUGIN_B.toString()),
                context);

    assertEquals(
        results.stream().map(r -> r.getData().getUrn()).collect(Collectors.toList()),
        List.of(PLUGIN_A.toString(), OTHER_PLUGIN.toString(), PLUGIN_B.toString()));
    assertEquals(results.get(1).getData().getEntityName(), "otherThing");
    verify(entityClient, times(1))
        .batchGetV2(eq(opContext), eq("pluginThing"), eq(Set.of(PLUGIN_A, PLUGIN_B)), any());
    verify(entityClient, times(1))
        .batchGetV2(eq(opContext), eq("otherThing"), eq(Set.of(OTHER_PLUGIN)), any());
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testBatchLoadFetchesOnlySelectedAspectsTheTypeRegisters() throws Exception {
    when(context.getAspectLoadContext("GenericEntity"))
        .thenReturn(AspectLoadContext.fromRequiredAspects(Set.of("ownership", "globalTags")));
    when(entityClient.batchGetV2(any(), anyString(), any(), any())).thenReturn(Map.of());

    new GenericEntityType(entityClient).batchLoad(List.of(PLUGIN_A.toString()), context);

    final ArgumentCaptor<Set<String>> aspects = ArgumentCaptor.forClass(Set.class);
    verify(entityClient).batchGetV2(eq(opContext), eq("pluginThing"), any(), aspects.capture());
    // globalTags is selected but pluginThing doesn't register it.
    assertEquals(aspects.getValue(), Set.of("ownership", "pluginThingKey"));
  }

  @Test
  public void testMissingEntityAnswersWithKeyOnlyPlaceholder() throws Exception {
    // A batch get answers a missing urn with its key aspect only, as for every other type.
    when(entityClient.batchGetV2(eq(opContext), eq("pluginThing"), any(), any()))
        .thenReturn(
            Map.of(
                PLUGIN_A,
                response(PLUGIN_A, "pluginThing", Map.of("pluginThingKey", new Status()))));

    final GenericEntity entity =
        new GenericEntityType(entityClient)
            .batchLoad(List.of(PLUGIN_A.toString()), context)
            .get(0)
            .getData();

    assertEquals(entity.getUrn(), PLUGIN_A.toString());
    assertEquals(entity.getType(), EntityType.OTHER);
    assertEquals(entity.getEntityName(), "pluginThing");
    assertNull(entity.getOwnership());
    assertNull(entity.getStatus());
  }

  @Test
  public void testStandardAspectsMapToTypedFields() {
    final GlobalTags tags =
        new GlobalTags()
            .setTags(
                new TagAssociationArray(List.of(new TagAssociation().setTag(new TagUrn("pii")))));
    final GenericEntity entity =
        GenericEntityMapper.map(
            null,
            response(
                PLUGIN_A,
                "pluginThing",
                Map.of(
                    "ownership",
                    new Ownership().setOwners(new OwnerArray()).setOwners(new OwnerArray()),
                    "status",
                    new Status().setRemoved(true),
                    "globalTags",
                    tags)));

    assertNotNull(entity.getOwnership());
    assertTrue(entity.getStatus().getRemoved());
    assertEquals(entity.getTags().getTags().get(0).getTag().getUrn(), "urn:li:tag:pii");
    assertNull(entity.getGlossaryTerms());
  }

  @Test
  public void testUnviewableEntityIsRestricted() {
    final GenericEntity entity =
        GenericEntityMapper.map(
            denyingViewContext(urn -> false),
            response(
                PLUGIN_A,
                "pluginThing",
                Map.of(
                    "ownership",
                    new Ownership().setOwners(new OwnerArray()).setOwners(new OwnerArray()))));

    assertEquals(entity.getUrn(), PLUGIN_A.toString());
    assertEquals(entity.getType(), EntityType.OTHER);
    assertEquals(entity.getEntityName(), "pluginThing");
    assertNull(entity.getOwnership());
  }

  @Test
  @SuppressWarnings({"unchecked", "rawtypes"})
  public void testEntityLookupLoadsThroughGenericType() {
    final DataLoader loader = mock(DataLoader.class);
    when(loader.load(any())).thenReturn(CompletableFuture.completedFuture(null));
    final DataLoaderRegistry loaders = mock(DataLoaderRegistry.class);
    when(loaders.getDataLoader("GenericEntity")).thenReturn(loader);
    final DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getDataLoaderRegistry()).thenReturn(loaders);
    when(environment.getField())
        .thenReturn(
            Field.newField("entity")
                .selectionSet(
                    SelectionSet.newSelectionSet()
                        .selection(Field.newField("ownership").build())
                        .build())
                .build());
    final Entity placeholder = UrnToEntityMapper.map(context, PLUGIN_A);

    new EntityTypeResolver(
            List.of(new DatasetType(entityClient), new GenericEntityType(entityClient)),
            env -> placeholder)
        .get(environment);

    verify(loader).load(PLUGIN_A.toString());
  }

  @Test
  @SuppressWarnings({"unchecked", "rawtypes"})
  public void testAspectsAreKeyedByTheRegistryTypeFromTheUrn() {
    final DataLoader loader = mock(DataLoader.class);
    when(loader.load(any())).thenReturn(CompletableFuture.completedFuture(List.of()));
    final DataLoaderRegistry loaders = mock(DataLoaderRegistry.class);
    when(loaders.getDataLoader(WeaklyTypedAspectsResolver.LOADER_NAME)).thenReturn(loader);
    final DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getDataLoaderRegistry()).thenReturn(loaders);
    final Entity plugin = UrnToEntityMapper.map(context, PLUGIN_A);
    when(environment.getSource()).thenReturn(plugin);
    final Dataset dataset = new Dataset();
    dataset.setUrn(DATASET.toString());
    dataset.setType(EntityType.DATASET);

    new WeaklyTypedAspectsResolver().get(environment);
    when(environment.getSource()).thenReturn(dataset);
    new WeaklyTypedAspectsResolver().get(environment);

    final ArgumentCaptor<WeaklyTypedAspectsResolver.AspectsKey> keys =
        ArgumentCaptor.forClass(WeaklyTypedAspectsResolver.AspectsKey.class);
    verify(loader, times(2)).load(keys.capture());
    assertEquals(keys.getAllValues().get(0).getEntityType(), "pluginThing");
    assertEquals(keys.getAllValues().get(1).getEntityType(), "dataset");
  }

  @Test
  @SuppressWarnings({"unchecked", "rawtypes"})
  public void testBatchGetKeepsGenericEntitiesInPlace() {
    // As for entities(urns:) and a structured property's valueEntities: plugin entities load
    // through the generic type, and every result stays at its input's position.
    final GenericEntity loadedA = loaded(PLUGIN_A, "pluginThing");
    final GenericEntity loadedOther = loaded(OTHER_PLUGIN, "otherThing");
    final Dataset loadedDataset = new Dataset();
    loadedDataset.setUrn(DATASET.toString());
    loadedDataset.setType(EntityType.DATASET);
    final Map<String, List<Entity>> loaded = new HashMap<>();
    loaded.put("GenericEntity", List.of(loadedA, loadedOther));
    loaded.put("Dataset", List.of(loadedDataset));
    final DataLoaderRegistry loaders = mock(DataLoaderRegistry.class);
    loaded.forEach(
        (name, entities) -> {
          final DataLoader loader = mock(DataLoader.class);
          when(loader.loadMany(any(), any()))
              .thenReturn(CompletableFuture.completedFuture(entities));
          when(loaders.getDataLoader(name)).thenReturn(loader);
        });
    final DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getDataLoaderRegistry()).thenReturn(loaders);
    when(environment.getContext()).thenReturn(context);
    final List<Entity> values =
        List.of(
            UrnToEntityMapper.map(context, PLUGIN_A),
            UrnToEntityMapper.map(context, DATASET),
            UrnToEntityMapper.map(context, OTHER_PLUGIN));

    final List<Entity> resolved =
        new BatchGetEntitiesResolver(
                List.of(new DatasetType(entityClient), new GenericEntityType(entityClient)),
                env -> values)
            .get(environment)
            .join();

    assertEquals(resolved, List.of(loadedA, loadedDataset, loadedOther));
  }

  @Test
  public void testSharedInterfaceFragmentsMatchGenericEntity() throws Exception {
    // Real schema and wiring; the registry also knows a plugin-defined type.
    final QueryContext allowContext = TestUtils.getMockAllowContext();
    final OperationContext operationContext = spy(allowContext.getOperationContext());
    final EntityRegistry stockRegistry = operationContext.getEntityRegistry();
    final EntityRegistry pluginRegistry = spy(stockRegistry);
    doReturn(Optional.of(pluginSpec("pluginThing", "pluginThingKey", "status", "globalTags")))
        .when(pluginRegistry)
        .findEntitySpec("pluginThing");
    when(operationContext.getEntityRegistry()).thenReturn(pluginRegistry);
    when(allowContext.getOperationContext()).thenReturn(operationContext);
    final TagUrn tag = TagUrn.createFromString("urn:li:tag:pii");
    final EntityClient client =
        mock(
            EntityClient.class,
            invocation -> {
              if (!invocation.getMethod().getName().equals("batchGetV2")) {
                return Answers.RETURNS_DEFAULTS.answer(invocation);
              }
              final Map<Urn, EntityResponse> responses = new HashMap<>();
              for (final Object requested : (Set<?>) invocation.getArgument(2)) {
                final Urn urn = (Urn) requested;
                responses.put(
                    urn,
                    urn.equals(PLUGIN_A)
                        ? response(
                            urn,
                            "pluginThing",
                            Map.of(
                                "status",
                                new Status().setRemoved(true),
                                "globalTags",
                                new GlobalTags()
                                    .setTags(
                                        new TagAssociationArray(new TagAssociation().setTag(tag)))))
                        : keyOnlyResponse(stockRegistry, urn));
              }
              return responses;
            });

    final ExecutionResult result =
        MockedGmsGraphQLEngine.execute(
            "{ entity(urn: \""
                + PLUGIN_A
                + "\") { ... on HasStatus { status { removed } }"
                + " ... on HasTags { tags { tags { tag { urn } } } } } }",
            allowContext,
            client);

    assertTrue(result.getErrors().isEmpty(), result.getErrors().toString());
    assertEquals(
        result.getData().toString(),
        "{entity={status={removed=true}, tags={tags=[{tag={urn=" + tag + "}}]}}}");
  }

  private static EntityResponse keyOnlyResponse(final EntityRegistry registry, final Urn urn) {
    final AspectSpec keySpec = registry.getEntitySpec(urn.getEntityType()).getKeyAspectSpec();
    return response(
        urn,
        urn.getEntityType(),
        Map.of(keySpec.getName(), EntityKeyUtils.convertUrnToEntityKey(urn, keySpec)));
  }

  private static PartialEntitySpec pluginSpec(
      final String name, final String keyAspect, final String... aspects) {
    final PartialEntitySpec spec = mock(PartialEntitySpec.class);
    when(spec.getName()).thenReturn(name);
    when(spec.getKeyAspectName()).thenReturn(keyAspect);
    final Map<String, AspectSpec> aspectSpecs = new HashMap<>();
    aspectSpecs.put(keyAspect, mock(AspectSpec.class));
    for (final String aspect : aspects) {
      aspectSpecs.put(aspect, mock(AspectSpec.class));
    }
    when(spec.getAspectSpecMap()).thenReturn(aspectSpecs);
    return spec;
  }

  private static GenericEntity loaded(final Urn urn, final String entityName) {
    return GenericEntity.builder()
        .setUrn(urn.toString())
        .setType(EntityType.OTHER)
        .setEntityName(entityName)
        .build();
  }

  private static EntityResponse response(
      final Urn urn, final String entityName, final Map<String, RecordTemplate> aspects) {
    final Map<String, EnvelopedAspect> enveloped = new HashMap<>();
    aspects.forEach(
        (name, aspect) ->
            enveloped.put(
                name, new EnvelopedAspect().setName(name).setValue(new Aspect(aspect.data()))));
    return new EntityResponse()
        .setUrn(urn)
        .setEntityName(entityName)
        .setAspects(new EnvelopedAspectMap(enveloped));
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
