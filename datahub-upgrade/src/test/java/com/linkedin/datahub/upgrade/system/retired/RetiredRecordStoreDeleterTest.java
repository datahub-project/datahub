package com.linkedin.datahub.upgrade.system.retired;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;

import com.linkedin.common.urn.Urn;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.aspect.consistency.fix.DeleteIndexDocumentsFix;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.entity.HardDeleteService;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.ebean.PassThroughScopedTransactionFactory;
import com.linkedin.metadata.entity.ebean.PlainAspectTableResolver;
import com.linkedin.metadata.entity.storage.PrimaryStorageResolver;
import com.linkedin.metadata.entity.validation.ValidationApiUtils;
import com.linkedin.metadata.graph.GraphService;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.query.filter.Filter;
import com.linkedin.metadata.search.EntitySearchService;
import com.linkedin.metadata.search.ScrollResult;
import com.linkedin.metadata.search.SearchEntity;
import com.linkedin.metadata.search.SearchEntityArray;
import com.linkedin.metadata.search.SearchResultMetadata;
import com.linkedin.metadata.search.SearchService;
import com.linkedin.metadata.systemmetadata.ESSystemMetadataDAO;
import com.linkedin.metadata.timeseries.TimeseriesAspectService;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.ebean.Database;
import java.sql.Timestamp;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Schema fields of a retired type's entities, deleted by urn from each store. The entity registry
 * is the product's, which doesn't have the type, and the rows are in a real database. Search finds
 * the candidates; the index services are faked.
 */
public class RetiredRecordStoreDeleterTest {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final String TYPE = "oldThing";
  private static final String OLD_COLUMN = "urn:li:schemaField:(urn:li:oldThing:a,col_a)";
  private static final String DATASET = "urn:li:dataset:(urn:li:dataPlatform:hive,db.table_a,PROD)";
  private static final String DATASET_COLUMN = "urn:li:schemaField:(" + DATASET + ",col_a)";

  private Database database;
  private EbeanAspectDao aspectDao;
  private SearchService searchService;
  private TimeseriesAspectService timeseriesAspectService;
  private EntitySearchService entitySearchService;
  private GraphService graphService;
  private ESSystemMetadataDAO systemMetadataDAO;
  private RetiredRecordStoreDeleter deleter;

  @BeforeMethod
  public void setup() {
    String id = UUID.randomUUID().toString().replace("-", "");
    database = EbeanTestUtils.createNamedTestServer("retired_" + id, "retired_test_" + id);
    aspectDao =
        new EbeanAspectDao(
            PrimaryStorageResolver.forSingleEbeanDatabase(database),
            EbeanConfiguration.testDefault,
            null,
            Collections.emptyList(),
            null,
            new PlainAspectTableResolver(),
            new PassThroughScopedTransactionFactory(database));
    aspectDao.setConnectionValidated(true);
    searchService = mock(SearchService.class);
    timeseriesAspectService = mock(TimeseriesAspectService.class);
    entitySearchService = mock(EntitySearchService.class);
    graphService = mock(GraphService.class);
    systemMetadataDAO = mock(ESSystemMetadataDAO.class);
    deleter =
        new RetiredRecordStoreDeleter(
            aspectDao,
            timeseriesAspectService,
            new DeleteIndexDocumentsFix(systemMetadataDAO, entitySearchService, graphService));

    stored(
        OLD_COLUMN, "schemaFieldKey", "{\"parent\":\"urn:li:oldThing:a\",\"fieldPath\":\"col_a\"}");
    stored(OLD_COLUMN, "documentation", "{\"documentations\":[]}");
    stored(
        DATASET_COLUMN,
        "schemaFieldKey",
        "{\"parent\":\"" + DATASET + "\",\"fieldPath\":\"col_a\"}");
    found("schemaField");
  }

  @AfterMethod
  public void cleanup() {
    if (database != null) {
      database.shutdown();
    }
  }

  @Test
  public void testTheEntityServiceRefusesTheseUrns() {
    EntityRegistry registry = OP_CONTEXT.getEntityRegistry();
    assertFalse(registry.getEntitySpecs().keySet().stream().anyMatch(TYPE::equalsIgnoreCase));

    assertThrows(
        IllegalArgumentException.class,
        () -> ValidationApiUtils.validateUrn(registry, UrnUtils.getUrn(OLD_COLUMN)));
  }

  @Test
  public void testDeletesSchemaFieldsOfTheTypeFromEveryStore() {
    found("schemaField", OLD_COLUMN);
    RetiredTombstoneRun run = run();

    handle(run);

    assertEquals(run.getReport().get("count.schemaFields.deleted"), "1");
    assertEquals(run.getReport().get("count.schemaFields.failed"), "0");
    assertEquals(rowsOf(OLD_COLUMN), 0);
    // By exact urn: the dataset's schema field stays.
    assertEquals(rowsOf(DATASET_COLUMN), 1);

    Urn urn = UrnUtils.getUrn(OLD_COLUMN);
    verify(entitySearchService)
        .deleteDocument(
            OP_CONTEXT,
            urn.getEntityType(),
            OP_CONTEXT.getSearchContext().getIndexConvention().getEntityDocumentId(urn));
    verify(entitySearchService)
        .deleteDocumentBySearchGroup(eq(OP_CONTEXT), anyString(), anyString());
    verify(graphService).removeNode(OP_CONTEXT, urn);
    verify(systemMetadataDAO).deleteByUrn(OP_CONTEXT, OLD_COLUMN);
  }

  @Test
  public void testARecordWhoseRowsAreGoneHasItsIndicesDeleted() {
    String leftInIndices = "urn:li:schemaField:(urn:li:oldThing:b,col_b)";
    found("schemaField", leftInIndices);
    RetiredTombstoneRun run = run();

    handle(run);

    assertEquals(run.getReport().get("count.schemaFields.deleted"), "1");
    verify(graphService).removeNode(OP_CONTEXT, UrnUtils.getUrn(leftInIndices));
    verify(systemMetadataDAO).deleteByUrn(OP_CONTEXT, leftInIndices);
  }

  @Test
  public void testAFailedDeleteInOneIndexFailsTheRecord() {
    found("schemaField", OLD_COLUMN);
    doThrow(new RuntimeException("search timed out"))
        .when(entitySearchService)
        .deleteDocument(eq(OP_CONTEXT), anyString(), anyString());
    RetiredTombstoneRun run = run();

    // A failed record keeps the tombstone pending, so a later run scans again.
    assertThrows(IllegalStateException.class, () -> handle(run));

    assertEquals(run.getReport().get("count.schemaFields.deleted"), "0");
    assertEquals(run.getReport().get("count.schemaFields.failed"), "1");
    // The other indices are still tried.
    verify(graphService).removeNode(OP_CONTEXT, UrnUtils.getUrn(OLD_COLUMN));
    verify(systemMetadataDAO).deleteByUrn(OP_CONTEXT, OLD_COLUMN);
  }

  @Test
  public void testDeletesTheTimeseriesValuesOfTheRecordOnly() {
    Urn dataset = UrnUtils.getUrn(DATASET);

    deleter.delete(OP_CONTEXT, dataset);

    verify(timeseriesAspectService)
        .deleteAspectValues(
            OP_CONTEXT,
            "dataset",
            "datasetProfile",
            HardDeleteService.timeseriesFilter(dataset, null, null));
  }

  private void handle(RetiredTombstoneRun run) {
    new DeleteRetiredRecordsHandler(
            List.of(new SchemaFieldRecordLookup(searchService, deleter)),
            DeleteRetiredRecordsHandlerTest.inCombinedJob(),
            new RetiredWriterPool(1, millis -> {}, () -> 0L))
        .handle(run);
  }

  private void found(String entity, String... urns) {
    when(searchService.scrollAcrossEntities(
            any(OperationContext.class),
            eq(List.of(entity)),
            eq("*"),
            any(Filter.class),
            isNull(),
            isNull(),
            isNull(),
            anyInt()))
        .thenReturn(
            new ScrollResult()
                .setEntities(
                    new SearchEntityArray(
                        List.of(urns).stream()
                            .map(urn -> new SearchEntity().setEntity(UrnUtils.getUrn(urn)))
                            .toList()))
                .setNumEntities(urns.length)
                .setPageSize(urns.length)
                .setMetadata(new SearchResultMetadata()));
  }

  private void stored(String urn, String aspect, String metadata) {
    EbeanAspectV2 row = new EbeanAspectV2();
    row.setUrn(urn);
    row.setAspect(aspect);
    row.setVersion(0);
    row.setMetadata(metadata);
    row.setCreatedOn(new Timestamp(0L));
    row.setCreatedBy("urn:li:corpuser:admin");
    database.save(row);
  }

  private int rowsOf(String urn) {
    return database.find(EbeanAspectV2.class).where().eq("urn", urn).findCount();
  }

  private static RetiredTombstoneRun run() {
    return new RetiredTombstoneRun(
        OP_CONTEXT,
        "run-1",
        RetiredTombstone.ofEntityType(TYPE, false),
        false,
        Map.of(),
        () -> true);
  }
}
