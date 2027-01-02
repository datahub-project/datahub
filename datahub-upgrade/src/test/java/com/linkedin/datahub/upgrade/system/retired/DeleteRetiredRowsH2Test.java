package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;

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
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** The aspect row handler as the step builds it, on H2 storage. */
public class DeleteRetiredRowsH2Test {

  private static final OperationContext OP_CONTEXT =
      TestOperationContexts.systemContextNoSearchAuthorization();
  private static final RetiredTombstone FOO = RetiredTombstone.ofEntityType("foo");
  private static final List<String> FOO_URNS =
      List.of("urn:li:foo:1", "urn:li:foo:2", "urn:li:foo:3");
  private static final List<String> OTHER_URNS =
      List.of("urn:li:foobar:1", "urn:li:dataset:(urn:li:foo:1,x)");

  private Database server;
  private DeleteRetiredRowsHandler aspectRows;

  @BeforeMethod
  public void setup() {
    server = EbeanTestUtils.createTestServer(getClass().getSimpleName() + System.nanoTime());
    final PassThroughScopedTransactionFactory txnFactory =
        new PassThroughScopedTransactionFactory(server);
    final EbeanAspectDao aspectDao =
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
      insert(urn, "fooKey");
      insert(urn, "status");
    }
    for (String urn : OTHER_URNS) {
      insert(urn, "someKey");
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

  private static DeleteRetiredRowsHandler handler(final RetiredUrnRows rows) {
    return new DeleteRetiredRowsHandler(rows.store(), rows, run -> {}, 2, 0, millis -> {});
  }

  private static RetiredTombstoneRun run(final boolean reportOnly) {
    return new RetiredTombstoneRun(OP_CONTEXT, "run-1", FOO, reportOnly, () -> true);
  }

  private void insert(final String urn, final String aspect) {
    server.insert(
        new EbeanAspectV2(
            urn, aspect, 0, "{}", new Timestamp(0), "urn:li:corpuser:test", null, null));
  }
}
