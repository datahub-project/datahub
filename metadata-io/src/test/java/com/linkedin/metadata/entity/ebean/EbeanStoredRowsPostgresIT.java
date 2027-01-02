package com.linkedin.metadata.entity.ebean;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.PostgresTestUtils;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.entity.storage.PrimaryStorageTestUtils;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.ebean.Database;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalLong;
import java.util.function.BiFunction;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Finding and deleting a type's rows by urn prefix on PostgreSQL, once with the database's default
 * collation for the urn columns ({@code en_US.utf8} in the DataHub image, which ignores punctuation
 * when it sorts, so a prefix is not a range of it) and once with {@code "C"}, which sorts by code
 * point.
 */
public class EbeanStoredRowsPostgresIT {

  private static final List<String> FOO_URNS =
      List.of("urn:li:foo:1", "urn:li:foo:2", "urn:li:foo:a-b", "urn:li:foo:z");
  private static final List<String> OTHER_URNS =
      List.of("urn:li:foobar:1", "urn:li:fooXbar:1", "urn:li:dataset:(urn:li:foo:1,x)");

  private final OperationContext opContext = TestOperationContexts.systemContextNoValidate();
  private Store defaultCollation;
  private Store codePointCollation;

  record Store(String name, Database server, EbeanAspectDao dao) {}

  @BeforeClass
  public void init() {
    final PostgreSQLContainer<?> postgres = PostgresTestUtils.startPostgres();
    defaultCollation = store(postgres, "default");
    codePointCollation = store(postgres, "C");
    codePointCollation
        .server()
        .sqlUpdate(
            "ALTER TABLE "
                + EbeanAspectV2.TABLE_NAME
                + " ALTER COLUMN urn TYPE varchar(500) COLLATE \"C\"")
        .execute();
  }

  @AfterClass(alwaysRun = true)
  public void tearDown() {
    // Arrays.asList, not List.of: a store whose setup failed is null.
    for (Store store : Arrays.asList(defaultCollation, codePointCollation)) {
      if (store != null) {
        EbeanTestUtils.shutdownDatabase(store.server());
      }
    }
  }

  @BeforeMethod
  public void resetRows() {
    for (Store store : List.of(defaultCollation, codePointCollation)) {
      store.server().sqlUpdate("DELETE FROM " + EbeanAspectV2.TABLE_NAME).execute();
      for (String urn : FOO_URNS) {
        insert(store, urn, "fooKey", 0);
        insert(store, urn, "status", 0);
        insert(store, urn, "status", 1);
      }
      for (String urn : OTHER_URNS) {
        insert(store, urn, "someKey", 0);
      }
    }
  }

  @DataProvider(name = "collations")
  public Object[][] collations() {
    return new Object[][] {{defaultCollation, false}, {codePointCollation, true}};
  }

  @Test(dataProvider = "collations")
  public void testCountsOnlyWhenTheUrnColumnSortsByCodePoint(Store store, boolean codePoint) {
    assertEquals(
        store.dao().countStoredRows(opContext, "foo", null),
        codePoint ? OptionalLong.of(12) : OptionalLong.empty(),
        store.name());
  }

  @Test(dataProvider = "collations")
  public void testPagesThroughEveryUrnOfTheTypeOnce(Store store, boolean codePoint) {
    assertEquals(
        pageThrough(
            (after, limit) -> store.dao().listStoredUrns(opContext, "foo", null, after, limit)),
        FOO_URNS.size(),
        store.name());
    assertEquals(
        pageThrough(
            (after, limit) -> store.dao().listStoredUrns(opContext, "foo", "status", after, limit)),
        FOO_URNS.size(),
        store.name());
    // An underscore in the name matches only itself.
    assertTrue(store.dao().listStoredUrns(opContext, "foo_bar", null, null, 10).isEmpty());
  }

  @Test(dataProvider = "collations")
  public void testDeletesTheTypeAndASecondRunFindsNothing(Store store, boolean codePoint) {
    int deleted = 0;
    for (List<String> page = store.dao().listStoredUrns(opContext, "foo", null, null, 3);
        !page.isEmpty();
        page = store.dao().listStoredUrns(opContext, "foo", null, page.get(page.size() - 1), 3)) {
      deleted += store.dao().deleteStoredRows(opContext, page, null);
    }

    assertEquals(deleted, 12, store.name());
    assertTrue(store.dao().listStoredUrns(opContext, "foo", null, null, 10).isEmpty());
    assertEquals(
        store.server().find(EbeanAspectV2.class).findCount(), OTHER_URNS.size(), store.name());
  }

  @Test(dataProvider = "collations")
  public void testDeletesEveryVersionOfTheNamedAspectOfTheTypeOnly(Store store, boolean codePoint) {
    // The same aspect on the other urns, which only look like the type's, and on another type.
    for (String urn : OTHER_URNS) {
      insert(store, urn, "status", 0);
    }
    insert(store, "urn:li:bar:1", "status", 0);
    assertEquals(
        store.dao().countStoredRows(opContext, "foo", "status"),
        codePoint ? OptionalLong.of(8) : OptionalLong.empty(),
        store.name());

    int deleted = 0;
    for (List<String> page = store.dao().listStoredUrns(opContext, "foo", "status", null, 3);
        !page.isEmpty();
        page =
            store.dao().listStoredUrns(opContext, "foo", "status", page.get(page.size() - 1), 3)) {
      deleted += store.dao().deleteStoredRows(opContext, page, "status");
    }

    assertEquals(deleted, 8, store.name());
    assertTrue(store.dao().listStoredUrns(opContext, "foo", "status", null, 10).isEmpty());
    assertEquals(store.dao().listStoredUrns(opContext, "foo", null, null, 10).size(), 4);
    assertEquals(
        store
            .server()
            .find(EbeanAspectV2.class)
            .where()
            .eq(EbeanAspectV2.ASPECT_COLUMN, "status")
            .findCount(),
        OTHER_URNS.size() + 1,
        store.name());
  }

  /** Lists every page, checking no urn comes twice, and returns how many urns there were. */
  private static int pageThrough(final BiFunction<String, Integer, List<String>> listPage) {
    final List<String> all = new ArrayList<>();
    for (List<String> page = listPage.apply(null, 1);
        !page.isEmpty();
        page = listPage.apply(page.get(page.size() - 1), 1)) {
      all.addAll(page);
    }
    assertEquals(new HashSet<>(all).size(), all.size(), "an urn came twice: " + all);
    assertEquals(new HashSet<>(all), new HashSet<>(FOO_URNS));
    return all.size();
  }

  private Store store(final PostgreSQLContainer<?> postgres, final String name) {
    final Database server =
        PostgresTestUtils.createEbeanPrimaryDatabase(
            postgres,
            PostgresTestUtils.uniqueServerName("stored_rows_" + name),
            PostgresTestUtils.newIntegrationNamespace("stored_rows_" + name));
    final PassThroughScopedTransactionFactory txnFactory =
        new PassThroughScopedTransactionFactory(server);
    final EbeanAspectDao dao =
        new EbeanAspectDao(
            PrimaryStorageTestUtils.ebeanResolver(server),
            EbeanConfiguration.testDefault,
            mock(MetricUtils.class),
            List.of(),
            null,
            new PlainAspectTableResolver(),
            txnFactory);
    dao.setConnectionValidated(true);
    return new Store(name, server, dao);
  }

  private static void insert(
      final Store store, final String urn, final String aspect, final long version) {
    store
        .server()
        .insert(
            new EbeanAspectV2(
                urn, aspect, version, "{}", new Timestamp(0), "urn:li:corpuser:test", null, null));
  }
}
