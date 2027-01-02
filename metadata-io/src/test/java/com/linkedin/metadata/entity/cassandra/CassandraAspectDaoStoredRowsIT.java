package com.linkedin.metadata.entity.cassandra;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.datastax.oss.driver.api.core.CqlSession;
import com.datastax.oss.driver.api.core.cql.SimpleStatement;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.metadata.CassandraTestUtils;
import com.linkedin.metadata.entity.AspectWriteDisabledException;
import com.linkedin.metadata.entity.storage.PrimaryStorageTestUtils;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.testcontainers.cassandra.CassandraContainer;
import org.testng.annotations.AfterClass;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Finding and deleting a type's rows by its entity column on Cassandra, paging by urn token. Pages
 * are cut by rows, so most pages end partway through a urn's rows.
 */
public class CassandraAspectDaoStoredRowsIT {

  private static final List<String> FOO_URNS =
      IntStream.range(0, 25).mapToObj(i -> "urn:li:foo:" + i).toList();
  private static final List<String> OTHER_URNS =
      List.of(
          "urn:li:foobar:1",
          "urn:li:foobar:2",
          "urn:li:dataset:(urn:li:foo:1,x)",
          "urn:li:dataset:(urn:li:foo:2,x)");

  private final OperationContext opContext = TestOperationContexts.systemContextNoValidate();
  private CassandraContainer container;
  private CqlSession session;
  private CassandraAspectDao dao;

  @BeforeClass
  public void setupContainer() {
    container = CassandraTestUtils.setupContainer();
  }

  @AfterClass(alwaysRun = true)
  public void stopContainer() {
    container.stop();
  }

  @BeforeMethod
  public void setup() {
    CassandraTestUtils.purgeData(container);
    session = CassandraTestUtils.createTestSession(container);
    dao =
        new CassandraAspectDao(PrimaryStorageTestUtils.cassandraResolver(session), List.of(), null);
    dao.setConnectionValidated(true);
    for (String urn : FOO_URNS) {
      insert(urn, "fooKey", 0);
      insert(urn, "status", 0);
      insert(urn, "status", 1);
    }
    for (String urn : OTHER_URNS) {
      insert(urn, "someKey", 0);
    }
  }

  @AfterMethod(alwaysRun = true)
  public void closeSession() {
    CassandraTestUtils.closeSession(session);
    session = null;
  }

  @Test
  public void testCountIsLeftOut() {
    assertEquals(dao.countStoredRows(opContext, "foo", null), OptionalLong.empty());
  }

  @Test
  public void testPagesThroughEveryUrnOfTheTypeOnce() {
    final List<String> all = new ArrayList<>();
    for (List<String> page = dao.listStoredUrns(opContext, "foo", null, null, 4);
        !page.isEmpty();
        page = dao.listStoredUrns(opContext, "foo", null, page.get(page.size() - 1), 4)) {
      all.addAll(page);
    }

    assertEquals(new HashSet<>(all).size(), all.size(), "an urn came twice: " + all);
    assertEquals(new HashSet<>(all), new HashSet<>(FOO_URNS));
  }

  @Test
  public void testDeletesTheTypeAndASecondRunFindsNothing() {
    assertEquals(deleteAll(null), FOO_URNS.size() * 3);

    assertTrue(dao.listStoredUrns(opContext, "foo", null, null, 10).isEmpty());
    assertEquals(deleteAll(null), 0);
    assertEquals(storedUrns(), new HashSet<>(OTHER_URNS));
  }

  @Test
  public void testDeletesEveryVersionOfTheNamedAspectOfTheTypeOnly() {
    // The same aspect on the other urns: a type whose name starts with the retired one, and urns
    // of another type that only contain the retired type's urns.
    for (String urn : OTHER_URNS) {
      insert(urn, "status", 0);
    }
    assertEquals(dao.countStoredRows(opContext, "foo", "status"), OptionalLong.empty());

    assertEquals(deleteAll("status"), FOO_URNS.size() * 2);

    assertTrue(dao.listStoredUrns(opContext, "foo", "status", null, 10).isEmpty());
    final Set<String> left = storedUrns();
    assertTrue(left.containsAll(FOO_URNS));
    for (String urn : FOO_URNS) {
      assertEquals(rowsOf(urn, "fooKey"), 1L, urn);
      assertEquals(rowsOf(urn, "status"), 0L, urn);
    }
    for (String urn : OTHER_URNS) {
      assertEquals(rowsOf(urn, "status"), 1L, urn);
    }
  }

  @Test
  public void testReadOnlyStoreRefusesToDelete() {
    dao.setWritable(false);

    assertThrows(
        AspectWriteDisabledException.class, () -> dao.deleteStoredRows(opContext, FOO_URNS, null));
    assertEquals(storedUrns().size(), FOO_URNS.size() + OTHER_URNS.size());
  }

  /** Deletes page by page, as the cleanup does, and returns how many rows were deleted. */
  private int deleteAll(final String aspectName) {
    int deleted = 0;
    for (List<String> page = dao.listStoredUrns(opContext, "foo", aspectName, null, 4);
        !page.isEmpty();
        page = dao.listStoredUrns(opContext, "foo", aspectName, page.get(page.size() - 1), 4)) {
      deleted += dao.deleteStoredRows(opContext, page, aspectName);
    }
    return deleted;
  }

  private long rowsOf(final String urn, final String aspect) {
    return session
        .execute(
            SimpleStatement.newInstance(
                "SELECT count(*) FROM metadata_aspect_v2 WHERE urn = ? AND aspect = ?",
                urn,
                aspect))
        .one()
        .getLong(0);
  }

  private Set<String> storedUrns() {
    return session.execute("SELECT urn FROM metadata_aspect_v2").all().stream()
        .map(row -> row.getString(0))
        .collect(Collectors.toSet());
  }

  private void insert(final String urn, final String aspect, final long version) {
    session.execute(
        SimpleStatement.newInstance(
            "INSERT INTO metadata_aspect_v2"
                + " (urn, aspect, version, metadata, systemmetadata, createdon, createdby, entity)"
                + " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            urn,
            aspect,
            version,
            "{}",
            null,
            Instant.EPOCH,
            "urn:li:corpuser:test",
            UrnUtils.getUrn(urn).getEntityType()));
  }
}
