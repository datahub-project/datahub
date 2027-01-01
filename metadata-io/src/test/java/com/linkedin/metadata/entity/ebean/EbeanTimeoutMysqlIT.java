package com.linkedin.metadata.entity.ebean;

import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;

import com.google.common.base.Throwables;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.MysqlTestUtils;
import io.ebean.Database;
import jakarta.persistence.PersistenceException;
import java.net.SocketTimeoutException;
import java.sql.SQLTimeoutException;
import java.sql.Timestamp;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.testcontainers.containers.MySQLContainer;
import org.testng.annotations.Test;

/** Both timeouts must reach Connector/J and end a statement the server is still running. */
public class EbeanTimeoutMysqlIT {

  private static final int SLEEP_SECONDS = 20;

  @Test
  public void socketTimeoutEndsASilentRead() {
    Database server = createServer(Map.of("socketTimeout", "1000"));
    try {
      long start = System.nanoTime();
      PersistenceException e =
          expectThrows(
              PersistenceException.class,
              () -> server.sqlQuery("SELECT SLEEP(" + SLEEP_SECONDS + ")").findOne());

      assertCause(e, SocketTimeoutException.class);
      assertEndedEarly(start);
    } finally {
      EbeanTestUtils.shutdownDatabase(server);
    }
  }

  @Test
  public void queryTimeoutEndsASlowStream() {
    Database server = createServer(Map.of());
    String urn = "urn:li:corpuser:" + MysqlTestUtils.shortId();
    try {
      EbeanAspectV2 row = new EbeanAspectV2();
      row.setKey(new EbeanAspectV2.PrimaryKey(urn, "status", 0L));
      row.setMetadata("{}");
      row.setCreatedOn(new Timestamp(System.currentTimeMillis()));
      row.setCreatedBy("urn:li:corpuser:test");
      server.insert(row);

      long start = System.nanoTime();
      PersistenceException e =
          expectThrows(
              PersistenceException.class,
              () -> {
                try (Stream<EbeanAspectV2> stream =
                    server
                        .find(EbeanAspectV2.class)
                        .where()
                        .eq(EbeanAspectV2.URN_COLUMN, urn)
                        .raw("SLEEP(" + SLEEP_SECONDS + ") = 0")
                        .query()
                        .setTimeout(1)
                        .findStream()) {
                  stream.count();
                }
              });

      assertCause(e, SQLTimeoutException.class);
      assertEndedEarly(start);
    } finally {
      server
          .sqlUpdate("DELETE FROM metadata_aspect_v2 WHERE urn = :urn")
          .setParameter("urn", urn)
          .execute();
      EbeanTestUtils.shutdownDatabase(server);
    }
  }

  private static Database createServer(Map<String, String> driverProperties) {
    MySQLContainer<?> mysql = MysqlTestUtils.startMysql();
    return MysqlTestUtils.createEbeanPrimaryDatabase(
        mysql, MysqlTestUtils.uniqueServerName("timeouts"), driverProperties);
  }

  private static void assertCause(Throwable e, Class<? extends Throwable> type) {
    assertTrue(
        Throwables.getCausalChain(e).stream().anyMatch(type::isInstance),
        "expected " + type.getSimpleName() + " in " + Throwables.getStackTraceAsString(e));
  }

  private static void assertEndedEarly(long startNanos) {
    long elapsed = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - startNanos);
    assertTrue(elapsed < SLEEP_SECONDS / 2, "took " + elapsed + "s");
  }
}
