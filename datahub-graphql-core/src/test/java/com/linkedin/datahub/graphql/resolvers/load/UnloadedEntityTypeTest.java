package com.linkedin.datahub.graphql.resolvers.load;

import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.datahub.graphql.generated.DataContract;
import com.linkedin.datahub.graphql.generated.Dataset;
import com.linkedin.datahub.graphql.generated.Entity;
import com.linkedin.datahub.graphql.generated.EntityType;
import com.linkedin.datahub.graphql.types.common.mappers.UrnToEntityMapper;
import com.linkedin.datahub.graphql.types.dataset.DatasetType;
import com.linkedin.entity.client.EntityClient;
import graphql.language.Field;
import graphql.language.SelectionSet;
import graphql.schema.DataFetchingEnvironment;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;
import org.dataloader.DataLoader;
import org.dataloader.DataLoaderRegistry;
import org.testng.annotations.Test;

/**
 * A DataContract, which GraphQL names but whose type only a plugin may register, resolves to its
 * urn and type when no registered type loads it. Any other entity type without one still fails.
 */
public class UnloadedEntityTypeTest {

  private static final String CONTRACT = "urn:li:dataContract:orders";
  private static final String DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,orders,PROD)";

  private final EntityClient entityClient = mock(EntityClient.class);

  @Test
  public void testEntityNoTypeLoadsResolvesToItsUrnAndType() {
    final DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getField())
        .thenReturn(
            Field.newField("source")
                .selectionSet(
                    SelectionSet.newSelectionSet()
                        .selection(Field.newField("properties").build())
                        .build())
                .build());
    final Entity contract = UrnToEntityMapper.map(null, UrnUtils.getUrn(CONTRACT));

    final Object resolved =
        new EntityTypeResolver(List.of(new DatasetType(entityClient)), env -> contract)
            .get(environment)
            .join();

    assertSame(resolved, contract);
    assertEquals(((DataContract) resolved).getType(), EntityType.DATA_CONTRACT);
  }

  @Test
  @SuppressWarnings({"unchecked", "rawtypes"})
  public void testBatchGetKeepsEntitiesNoTypeLoadsInPlace() {
    final Dataset loadedDataset = new Dataset();
    loadedDataset.setUrn(DATASET);
    loadedDataset.setType(EntityType.DATASET);
    final DataLoader datasetLoader = mock(DataLoader.class);
    when(datasetLoader.loadMany(anyList()))
        .thenReturn(CompletableFuture.completedFuture(List.of(loadedDataset)));
    final DataLoaderRegistry loaders = mock(DataLoaderRegistry.class);
    when(loaders.getDataLoader("Dataset")).thenReturn(datasetLoader);
    final DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getDataLoaderRegistry()).thenReturn(loaders);
    final Entity contract = UrnToEntityMapper.map(null, UrnUtils.getUrn(CONTRACT));
    final List<Entity> values =
        List.of(contract, UrnToEntityMapper.map(null, UrnUtils.getUrn(DATASET)));

    final List<Entity> resolved =
        new BatchGetEntitiesResolver(List.of(new DatasetType(entityClient)), env -> values)
            .get(environment)
            .join();

    assertEquals(resolved, List.of(contract, loadedDataset));
  }

  @Test
  public void testOtherEntityNoTypeLoadsStillFails() {
    final DataFetchingEnvironment environment = mock(DataFetchingEnvironment.class);
    when(environment.getField())
        .thenReturn(
            Field.newField("entity")
                .selectionSet(
                    SelectionSet.newSelectionSet()
                        .selection(Field.newField("properties").build())
                        .build())
                .build());
    final Entity chart =
        UrnToEntityMapper.map(null, UrnUtils.getUrn("urn:li:chart:(looker,orders)"));

    assertThrows(
        NoSuchElementException.class,
        () ->
            new EntityTypeResolver(List.of(new DatasetType(entityClient)), env -> chart)
                .get(environment));
  }
}
