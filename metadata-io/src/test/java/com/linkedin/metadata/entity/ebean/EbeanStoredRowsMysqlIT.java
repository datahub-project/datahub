package com.linkedin.metadata.entity.ebean;

import static org.mockito.Mockito.mock;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.MysqlTestUtils;
import com.linkedin.metadata.config.EbeanConfiguration;
import com.linkedin.metadata.entity.storage.PrimaryStorageTestUtils;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import io.ebean.Database;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalLong;
import java.util.function.BiFunction;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Finding and deleting a type's rows by urn prefix on MySQL, with the urn columns in {@code
 * utf8mb4_bin}, DataHub's collation, and in {@code utf8mb4_0900_ai_ci}, MySQL's default, which
 * doesn't sort by code point.
 *
 * <p>{@code utf8mb4_bin} is a {@code PAD SPACE} collation: it compares a shorter string as if
 * padded with spaces. The urn below with a tab after the type's colon sorts below {@code
 * urn:li:foo:} there, so a lower bound that kept the colon would miss it.
 */
public class EbeanStoredRowsMysqlIT {

  private static final List<String> FOO_URNS =
      List.of("urn:li:foo:\tlow", "urn:li:foo:1", "urn:li:foo:2", "urn:li:foo:a-b", "urn:li:foo:z");
  private static final List<String> OTHER_URNS =
      List.of("urn:li:foobar:1", "urn:li:fooXbar:1", "urn:li:dataset:(urn:li:foo:1,x)");

  private final OperationContext opContext = TestOperationContexts.systemContextNoValidate();
  private Database server;
  private EbeanAspectDao dao;

  @BeforeClass
  public void init() {
    server =
        MysqlTestUtils.createEbeanPrimaryDatabase(
            MysqlTestUtils.startMysql(), MysqlTestUtils.uniqueServerName("stored_rows"));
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
    dao.setConnectionValidated(true);
  }

  @AfterClass(alwaysRun = true)
  public void tearDown() {
    if (server != null) {
      // The database is shared with the suite's other classes.
      setUrnCollation("utf8mb4_bin");
      EbeanTestUtils.shutdownDatabase(server);
    }
  }

  @DataProvider(name = "collations")
  public Object[][] collations() {
    return new Object[][] {{"utf8mb4_bin", true}, {"utf8mb4_0900_ai_ci", false}};
  }

  @Test(dataProvider = "collations")
  public void testCountsOnlyWhenTheUrnColumnSortsByCodePoint(String collation, boolean codePoint) {
    prepare(collation);

    assertEquals(
        dao.countStoredRows(opContext, "foo", null),
        codePoint ? OptionalLong.of(15) : OptionalLong.empty(),
        collation);
  }

  @Test(dataProvider = "collations")
  public void testPagesThroughEveryUrnOfTheTypeOnce(String collation, boolean codePoint) {
    prepare(collation);

    assertEquals(
        pageThrough((after, limit) -> dao.listStoredUrns(opContext, "foo", null, after, limit)),
        FOO_URNS.size(),
        collation);
    assertEquals(
        pageThrough((after, limit) -> dao.listStoredUrns(opContext, "foo", "status", after, limit)),
        FOO_URNS.size(),
        collation);
    // An underscore in the name matches only itself.
    assertTrue(dao.listStoredUrns(opContext, "foo_bar", null, null, 10).isEmpty(), collation);
  }

  @Test(dataProvider = "collations")
  public void testDeletesTheTypeAndASecondRunFindsNothing(String collation, boolean codePoint) {
    prepare(collation);

    int deleted = 0;
    for (List<String> page = dao.listStoredUrns(opContext, "foo", null, null, 2);
        !page.isEmpty();
        page = dao.listStoredUrns(opContext, "foo", null, page.get(page.size() - 1), 2)) {
      deleted += dao.deleteStoredRows(opContext, page, null);
    }

    assertEquals(deleted, 15, collation);
    assertTrue(dao.listStoredUrns(opContext, "foo", null, null, 10).isEmpty(), collation);
    assertEquals(server.find(EbeanAspectV2.class).findCount(), OTHER_URNS.size(), collation);
  }

  @Test(dataProvider = "collations")
  public void testDeletesEveryVersionOfTheNamedAspectOfTheTypeOnly(
      String collation, boolean codePoint) {
    prepare(collation);
    // The same aspect on the other urns, which only look like the type's, and on another type.
    for (String urn : OTHER_URNS) {
      insert(urn, "status", 0);
    }
    insert("urn:li:bar:1", "status", 0);
    assertEquals(
        dao.countStoredRows(opContext, "foo", "status"),
        codePoint ? OptionalLong.of(10) : OptionalLong.empty(),
        collation);

    int deleted = 0;
    for (List<String> page = dao.listStoredUrns(opContext, "foo", "status", null, 2);
        !page.isEmpty();
        page = dao.listStoredUrns(opContext, "foo", "status", page.get(page.size() - 1), 2)) {
      deleted += dao.deleteStoredRows(opContext, page, "status");
    }

    assertEquals(deleted, 10, collation);
    assertTrue(dao.listStoredUrns(opContext, "foo", "status", null, 10).isEmpty(), collation);
    assertEquals(dao.listStoredUrns(opContext, "foo", null, null, 10).size(), 5, collation);
    assertEquals(statusRows(), OTHER_URNS.size() + 1, collation);
  }

  /** Sets the urn columns' collation and loads the rows again. */
  private void prepare(final String collation) {
    setUrnCollation(collation);
    server.sqlUpdate("DELETE FROM " + EbeanAspectV2.TABLE_NAME).execute();
    for (String urn : FOO_URNS) {
      insert(urn, "fooKey", 0);
      insert(urn, "status", 0);
      insert(urn, "status", 1);
    }
    for (String urn : OTHER_URNS) {
      insert(urn, "someKey", 0);
    }
  }

  private void setUrnCollation(final String collation) {
    server
        .sqlUpdate(
            "ALTER TABLE "
                + EbeanAspectV2.TABLE_NAME
                + " MODIFY urn VARCHAR(500) CHARACTER SET utf8mb4 COLLATE "
                + collation
                + " NOT NULL")
        .execute();
  }

  /** Lists every page, checking no urn comes twice, and returns how many urns there were. */
  private static int pageThrough(final BiFunction<String, Integer, List<String>> listPage) {
    final List<String> all = new ArrayList<>();
    for (List<String> page = listPage.apply(null, 2);
        !page.isEmpty();
        page = listPage.apply(page.get(page.size() - 1), 2)) {
      all.addAll(page);
    }
    assertEquals(new HashSet<>(all).size(), all.size(), "an urn came twice: " + all);
    assertEquals(new HashSet<>(all), new HashSet<>(FOO_URNS));
    return all.size();
  }

  private int statusRows() {
    return server
        .find(EbeanAspectV2.class)
        .where()
        .eq(EbeanAspectV2.ASPECT_COLUMN, "status")
        .findCount();
  }

  private void insert(final String urn, final String aspect, final long version) {
    server.insert(
        new EbeanAspectV2(
            urn, aspect, version, "{}", new Timestamp(0), "urn:li:corpuser:test", null, null));
  }
}
