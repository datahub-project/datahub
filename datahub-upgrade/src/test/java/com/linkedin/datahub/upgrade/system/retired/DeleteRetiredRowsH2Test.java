package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.expectThrows;

import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.entity.ebean.EbeanAspectDao;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.ebean.PassThroughScopedTransactionFactory;
import com.linkedin.metadata.entity.ebean.PlainAspectTableResolver;
import com.linkedin.metadata.entity.storage.PrimaryStorageResolver;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.ebean.Database;
import java.sql.Timestamp;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * The aspect row handler as the step builds it, on H2 storage, with the test entity registry: its
 * {@code dataset} type has the key aspect {@code datasetKey}.
 */
public class DeleteRetiredRowsH2Test {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final RetiredTombstone FOO = RetiredTombstone.ofEntityType("foo", false);
  private static final List<String> FOO_URNS =
      List.of("urn:li:foo:1", "urn:li:foo:2", "urn:li:foo:3");
  private static final List<String> OTHER_URNS =
      List.of("urn:li:foobar:1", "urn:li:dataset:(urn:li:foo:1,x)");

  private static final RetiredTombstone DATASET_STATUS =
      RetiredTombstone.ofAspect("dataset", "status", List.of(), List.of());
  private static final String DATASET_A = "urn:li:dataset:(urn:li:dataPlatform:hive,a,PROD)";
  private static final String DATASET_B = "urn:li:dataset:(urn:li:dataPlatform:hive,b,PROD)";

  /** Urns with the retired aspect that aren't the retired aspect's entity type. */
  private static final List<String> NOT_DATASET_URNS =
      List.of(
          // A type whose name starts with the retired aspect's type.
          "urn:li:datasets:1",
          // A urn that only contains a dataset urn.
          "urn:li:schemaField:(" + DATASET_A + ",col)",
          // Another type with the same aspect.
          "urn:li:chart:(looker,1)");

  private Database server;
  private EbeanAspectDao aspectDao;
  private DeleteRetiredRowsHandler aspectRows;

  @BeforeMethod
  public void setup() {
    server = EbeanTestUtils.createTestServer(getClass().getSimpleName() + System.nanoTime());
    final PassThroughScopedTransactionFactory txnFactory =
        new PassThroughScopedTransactionFactory(server);
    aspectDao =
        new EbeanAspectDao(
            PrimaryStorageResolver.forSingleEbeanDatabase(server),
            EbeanConfiguration.testDefault,
            null,
            List.of(),
            null,
            new PlainAspectTableResolver(),
            txnFactory);
    aspectRows = handler(new RetiredAspectRows(aspectDao));

    for (String urn : FOO_URNS) {
      insert(urn, "fooKey", 0);
      insert(urn, "status", 0);
    }
    for (String urn : OTHER_URNS) {
      insert(urn, "someKey", 0);
    }
  }

  /** Adds 4 status rows on two datasets, 3 versions on one, and status rows on other types. */
  private void insertStatusRows() {
    insert(DATASET_A, "datasetKey", 0);
    insert(DATASET_A, "schemaMetadata", 0);
    for (int version = 0; version < 3; version++) {
      insert(DATASET_A, "status", version);
    }
    insert(DATASET_B, "datasetKey", 0);
    insert(DATASET_B, "status", 0);
    for (String urn : NOT_DATASET_URNS) {
      insert(urn, "status", 0);
    }
  }

  @AfterMethod
  public void tearDown() {
    EbeanTestUtils.shutdownDatabase(server);
  }

  @Test
  public void testDeletesTheTypeAndASecondRunFindsNothing() {
    final RetiredTombstoneRun run = run(false);

    aspectRows.handle(run);

    assertEquals(
        run.getReport(),
        Map.of(
            "count.rows.found", "6",
            "count.rows.deleted", "6",
            "count.rows.failed", "0",
            "rows.deletedUrns", "3"));
    assertEquals(server.find(EbeanAspectV2.class).findCount(), OTHER_URNS.size());

    final RetiredTombstoneRun second = run(false);
    aspectRows.handle(second);
    assertEquals(second.getReport().get("count.rows.found"), "0");
  }

  @Test
  public void testReportOnlyChangesNothing() {
    final RetiredTombstoneRun run = run(true);

    aspectRows.handle(run);

    assertEquals(run.getReport(), Map.of("count.rows.found", "6"));
    assertEquals(
        server.find(EbeanAspectV2.class).findCount(), FOO_URNS.size() * 2 + OTHER_URNS.size());
  }

  @Test
  public void testAspectTombstoneDeletesEveryVersionOfThatAspectOfItsTypeOnly() {
    insertStatusRows();
    final RetiredTombstoneRun run = run(DATASET_STATUS, false, () -> true);

    aspectRows.handle(run);

    assertEquals(
        run.getReport(),
        Map.of(
            "count.rows.found", "4",
            "count.rows.deleted", "4",
            "count.rows.failed", "0",
            "rows.deletedUrns", "2"));
    assertEquals(aspectsOf(DATASET_A), List.of("datasetKey", "schemaMetadata"));
    assertEquals(aspectsOf(DATASET_B), List.of("datasetKey"));
    for (String urn : NOT_DATASET_URNS) {
      assertEquals(aspectsOf(urn), List.of("status"), urn);
    }
    assertEquals(server.find(EbeanAspectV2.class).findCount(), 6 + OTHER_URNS.size() + 3 + 3);

    final RetiredTombstoneRun second = run(DATASET_STATUS, false, () -> true);
    aspectRows.handle(second);
    assertEquals(second.getReport().get("count.rows.found"), "0");
    assertEquals(second.getReport().get("count.rows.deleted"), "0");
  }

  @Test
  public void testAspectTombstoneReportOnlyDeletesNothing() {
    insertStatusRows();
    final int before = server.find(EbeanAspectV2.class).findCount();
    final RetiredTombstoneRun run = run(DATASET_STATUS, true, () -> true);

    aspectRows.handle(run);

    assertEquals(run.getReport(), Map.of("count.rows.found", "4"));
    assertEquals(server.find(EbeanAspectV2.class).findCount(), before);
  }

  @Test
  public void testAspectTombstoneLostLockStopsBetweenBatches() {
    insertStatusRows();
    final DeleteRetiredRowsHandler oneUrnPerBatch =
        new DeleteRetiredRowsHandler(
            RetiredAspectRows.STORE, new RetiredAspectRows(aspectDao), r -> {}, 1, 0, millis -> {});
    final RetiredTombstoneRun run = run(DATASET_STATUS, false, () -> false);

    expectThrows(RetiredEntitiesLockLostException.class, () -> oneUrnPerBatch.handle(run));

    assertEquals(run.getReport().get("count.rows.deleted"), "3");
    assertFalse(run.getReport().containsKey("count.rows.failed"));
    assertEquals(aspectsOf(DATASET_A), List.of("datasetKey", "schemaMetadata"));
    assertEquals(aspectsOf(DATASET_B), List.of("datasetKey", "status"));
  }

  @Test
  public void testKeyAspectTombstoneDeletesNothing() {
    insertStatusRows();
    final int before = server.find(EbeanAspectV2.class).findCount();

    // The registry matches retired aspect names in any case, so a spelling in another case too.
    for (String keyAspect : List.of("datasetKey", "DatasetKey")) {
      final RetiredTombstoneRun run =
          run(
              RetiredTombstone.ofAspect("dataset", keyAspect, List.of(), List.of()),
              false,
              () -> true);
      aspectRows.handle(run);
      assertEquals(run.getReport(), Map.of("rows.skipReason", RetiredAspectRows.KEY_ASPECT_REASON));
    }

    assertEquals(server.find(EbeanAspectV2.class).findCount(), before);
  }

  @Test
  public void testAspectOfATypeTheRegistryDoesntHaveDeletesNothing() {
    final RetiredTombstoneRun run =
        run(RetiredTombstone.ofAspect("foo", "status", List.of(), List.of()), false, () -> true);

    aspectRows.handle(run);

    assertEquals(
        run.getReport(), Map.of("rows.skipReason", RetiredAspectRows.UNKNOWN_ENTITY_TYPE_REASON));
    assertEquals(aspectsOf("urn:li:foo:1"), List.of("fooKey", "status"));
  }

  private static DeleteRetiredRowsHandler handler(final RetiredUrnRows rows) {
    return new DeleteRetiredRowsHandler(rows.store(), rows, run -> {}, 2, 0, millis -> {});
  }

  private static RetiredTombstoneRun run(final boolean reportOnly) {
    return run(FOO, reportOnly, () -> true);
  }

  private static RetiredTombstoneRun run(
      final RetiredTombstone tombstone, final boolean reportOnly, final BooleanSupplier lockHeld) {
    return new RetiredTombstoneRun(OP_CONTEXT, "run-1", tombstone, reportOnly, Map.of(), lockHeld);
  }

  /** The urn's aspects, each once, in name order. */
  private List<String> aspectsOf(final String urn) {
    return server
        .find(EbeanAspectV2.class)
        .setDistinct(true)
        .select(EbeanAspectV2.ASPECT_COLUMN)
        .where()
        .eq(EbeanAspectV2.URN_COLUMN, urn)
        .orderBy()
        .asc(EbeanAspectV2.ASPECT_COLUMN)
        .<String>findSingleAttributeList();
  }

  private void insert(final String urn, final String aspect, final long version) {
    server.insert(
        new EbeanAspectV2(
            urn, aspect, version, "{}", new Timestamp(0), "urn:li:corpuser:test", null, null));
  }
}
