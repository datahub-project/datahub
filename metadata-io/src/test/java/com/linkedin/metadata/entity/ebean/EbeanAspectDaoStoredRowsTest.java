package com.linkedin.metadata.entity.ebean;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.entity.AspectWriteDisabledException;
import com.linkedin.metadata.entity.storage.PrimaryStorageTestUtils;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.ebean.Database;
import java.sql.Timestamp;
import java.util.List;
import java.util.OptionalLong;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** Finding and deleting a type's rows by urn prefix, without the entity registry, on H2. */
public class EbeanAspectDaoStoredRowsTest {

  private static final List<String> FOO_URNS =
      List.of("urn:li:foo:1", "urn:li:foo:2", "urn:li:foo:z");

  private final OperationContext opContext = TestOperationContexts.systemContextNoValidate();
  private Database server;
  private EbeanAspectDao dao;

  @BeforeMethod
  public void setup() {
    server = EbeanTestUtils.createTestServer(getClass().getSimpleName() + System.nanoTime());
    final PassThroughScopedTransactionFactory txnFactory =
        new PassThroughScopedTransactionFactory(server);
    dao =
        new EbeanAspectDao(
            PrimaryStorageTestUtils.ebeanResolver(server),
            EbeanConfiguration.testDefault,
            mock(MetricUtils.class),
            List.of(),
            null,
            new PlainAspectTableResolver(),
            txnFactory);

    insert("urn:li:foo:1", "fooKey", 0);
    insert("urn:li:foo:1", "status", 0);
    insert("urn:li:foo:1", "status", 1);
    insert("urn:li:foo:2", "fooKey", 0);
    insert("urn:li:foo:z", "fooKey", 0);
    // Another type whose name starts with the retired one, and a urn that only contains it.
    insert("urn:li:foobar:1", "foobarKey", 0);
    insert("urn:li:dataset:(urn:li:foo:1,x)", "datasetKey", 0);
  }

  @AfterMethod
  public void tearDown() {
    EbeanTestUtils.shutdownDatabase(server);
  }

  @Test
  public void testCountsAndListsOnlyTheType() {
    assertEquals(dao.countStoredRows(opContext, "foo", null), OptionalLong.of(5));
    assertEquals(dao.countStoredRows(opContext, "foo", "status"), OptionalLong.of(2));
    assertEquals(dao.listStoredUrns(opContext, "foo", null, null, 10), FOO_URNS);
    assertEquals(dao.listStoredUrns(opContext, "foo", "status", null, 10), List.of("urn:li:foo:1"));

    assertEquals(
        dao.listStoredUrns(opContext, "foo", null, null, 2),
        List.of("urn:li:foo:1", "urn:li:foo:2"));
    assertEquals(
        dao.listStoredUrns(opContext, "foo", null, "urn:li:foo:2", 2), List.of("urn:li:foo:z"));
    assertTrue(dao.listStoredUrns(opContext, "foo", null, "urn:li:foo:z", 2).isEmpty());
  }

  @Test
  public void testDeletesEveryRowOfTheUrnsAndNothingElse() {
    assertEquals(dao.deleteStoredRows(opContext, FOO_URNS, null), 5);

    assertEquals(dao.countStoredRows(opContext, "foo", null), OptionalLong.of(0));
    assertTrue(dao.listStoredUrns(opContext, "foo", null, null, 10).isEmpty());
    assertEquals(dao.countStoredRows(opContext, "foobar", null), OptionalLong.of(1));
    assertEquals(dao.countStoredRows(opContext, "dataset", null), OptionalLong.of(1));
  }

  @Test
  public void testDeletesEveryVersionOfTheNamedAspectOfTheTypeOnly() {
    for (int version = 0; version < 3; version++) {
      insert("urn:li:foo:2", "status", version);
    }
    // The same aspect on a type whose name starts with the retired one, on a urn that only
    // contains it, and on another type.
    insert("urn:li:foobar:1", "status", 0);
    insert("urn:li:dataset:(urn:li:foo:1,x)", "status", 0);
    insert("urn:li:bar:1", "status", 0);
    assertEquals(dao.countStoredRows(opContext, "foo", "status"), OptionalLong.of(5));

    int deleted = 0;
    for (List<String> page = dao.listStoredUrns(opContext, "foo", "status", null, 1);
        !page.isEmpty();
        page = dao.listStoredUrns(opContext, "foo", "status", page.get(page.size() - 1), 1)) {
      deleted += dao.deleteStoredRows(opContext, page, "status");
    }

    assertEquals(deleted, 5);
    assertEquals(dao.countStoredRows(opContext, "foo", "status"), OptionalLong.of(0));
    assertEquals(dao.countStoredRows(opContext, "foo", null), OptionalLong.of(3));
    assertEquals(dao.listStoredUrns(opContext, "foo", null, null, 10), FOO_URNS);
    assertEquals(dao.countStoredRows(opContext, "foobar", "status"), OptionalLong.of(1));
    assertEquals(dao.countStoredRows(opContext, "dataset", "status"), OptionalLong.of(1));
    assertEquals(dao.countStoredRows(opContext, "bar", "status"), OptionalLong.of(1));
  }

  @Test
  public void testReadOnlyStoreRefusesToDelete() {
    dao.setWritable(false);

    assertThrows(
        AspectWriteDisabledException.class, () -> dao.deleteStoredRows(opContext, FOO_URNS, null));
    assertEquals(dao.countStoredRows(opContext, "foo", null), OptionalLong.of(5));
  }

  private void insert(final String urn, final String aspect, final long version) {
    server.insert(
        new EbeanAspectV2(
            urn, aspect, version, "{}", new Timestamp(0), "urn:li:corpuser:test", null, null));
  }
}
