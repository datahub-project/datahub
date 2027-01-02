package com.linkedin.metadata.entity.ebean;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import com.linkedin.metadata.entity.ebean.UrnPrefixScan.UrnOrder;
import io.ebean.Database;
import io.ebean.SqlQuery;
import io.ebean.SqlRow;
import io.ebean.annotation.Platform;
import java.util.Map;
import javax.annotation.Nullable;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * Which urn column collations the prefix range may rely on, as each database reports them. The
 * Testcontainers ITs cover the collations DataHub's images use; these are the rest.
 */
public class UrnPrefixScanCollationTest {

  @DataProvider(name = "mysql")
  public Object[][] mysql() {
    return new Object[][] {
      {"utf8mb4_bin", UrnOrder.CODE_POINT},
      {"binary", UrnOrder.CODE_POINT},
      {"utf8mb4_0900_ai_ci", UrnOrder.OTHER},
      {"utf8mb4_0900_as_cs", UrnOrder.OTHER},
      {null, UrnOrder.NO_ROWS},
    };
  }

  @Test(dataProvider = "mysql")
  public void testMysql(@Nullable String collation, UrnOrder expected) {
    // With no row, the query finds nothing: the table is empty.
    final Database server =
        server(
            Platform.MYSQL,
            collation == null ? Map.of() : Map.of("COLLATION(", row("collation_name", collation)));

    assertEquals(order(server), expected);
  }

  @DataProvider(name = "postgresColumn")
  public Object[][] postgresColumn() {
    return new Object[][] {
      {"\"C\"", UrnOrder.CODE_POINT},
      {"pg_catalog.\"POSIX\"", UrnOrder.CODE_POINT},
      {"ucs_basic", UrnOrder.CODE_POINT},
      {"pg_c_utf8", UrnOrder.CODE_POINT},
      {"\"en_US.utf8\"", UrnOrder.OTHER},
      {"\"und-x-icu\"", UrnOrder.OTHER},
    };
  }

  @Test(dataProvider = "postgresColumn")
  public void testPostgresColumnCollation(String collation, UrnOrder expected) {
    final Database server =
        server(Platform.POSTGRES, Map.of("pg_collation_for", row("collation_name", collation)));

    assertEquals(order(server), expected);
  }

  @DataProvider(name = "postgresDatabase")
  public Object[][] postgresDatabase() {
    return new Object[][] {
      // Before PostgreSQL 15 there is no provider column: libc.
      {null, "C", UrnOrder.CODE_POINT},
      {"c", "POSIX", UrnOrder.CODE_POINT},
      {"c", "en_US.utf8", UrnOrder.OTHER},
      // builtin sorts by code point whatever the locale; ICU sorts by its locale.
      {"b", "C.UTF-8", UrnOrder.CODE_POINT},
      {"i", "C", UrnOrder.OTHER},
    };
  }

  @Test(dataProvider = "postgresDatabase")
  public void testPostgresDatabaseCollation(
      @Nullable String provider, String libcLocale, UrnOrder expected) {
    final SqlRow database = mock(SqlRow.class);
    when(database.getString("provider")).thenReturn(provider);
    when(database.getString("libc_locale")).thenReturn(libcLocale);
    final Database server =
        server(
            Platform.POSTGRES,
            Map.of("pg_collation_for", row("collation_name", "default"), "pg_database", database));

    assertEquals(order(server), expected);
  }

  @Test
  public void testPostgresEmptyTableHasNoRows() {
    assertEquals(order(server(Platform.POSTGRES, Map.of())), UrnOrder.NO_ROWS);
  }

  @Test
  public void testOtherDatabasesDontUseTheRange() {
    assertEquals(order(server(Platform.ORACLE, Map.of())), UrnOrder.OTHER);
    assertEquals(order(server(Platform.H2, Map.of())), UrnOrder.CODE_POINT);
  }

  private static UrnOrder order(final Database server) {
    return UrnPrefixScan.urnCollation(server, () -> " metadata_aspect_v2 ", "urn").order();
  }

  /**
   * A database of the platform whose queries containing each key return that row; any other query
   * finds none.
   */
  private static Database server(final Platform platform, final Map<String, SqlRow> rows) {
    final Database server = mock(Database.class);
    when(server.platform()).thenReturn(platform);
    // Mockito can't stub one mock while another's stubbing is open, so build the queries first.
    final SqlQuery none = query(null);
    when(server.sqlQuery(anyString())).thenReturn(none);
    for (Map.Entry<String, SqlRow> entry : rows.entrySet()) {
      final SqlQuery query = query(entry.getValue());
      when(server.sqlQuery(contains(entry.getKey()))).thenReturn(query);
    }
    return server;
  }

  private static SqlQuery query(@Nullable final SqlRow row) {
    final SqlQuery query = mock(SqlQuery.class);
    when(query.findOne()).thenReturn(row);
    return query;
  }

  private static SqlRow row(final String column, final String value) {
    final SqlRow row = mock(SqlRow.class);
    when(row.getString(column)).thenReturn(value);
    return row;
  }
}
