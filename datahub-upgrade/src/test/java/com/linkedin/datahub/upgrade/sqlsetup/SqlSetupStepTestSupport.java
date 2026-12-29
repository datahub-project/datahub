package com.linkedin.datahub.upgrade.sqlsetup;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import io.ebean.Database;
import io.ebean.SqlUpdate;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.BiPredicate;
import javax.sql.DataSource;

final class SqlSetupStepTestSupport {

  private SqlSetupStepTestSupport() {}

  /** Stubs successful statements against a database whose existence checks find nothing. */
  static void stubJdbc(
      Database database,
      DataSource dataSource,
      Connection connection,
      PreparedStatement preparedStatement,
      ResultSet resultSet,
      SqlUpdate sqlUpdate)
      throws SQLException {
    when(database.dataSource()).thenReturn(dataSource);
    when(dataSource.getConnection()).thenReturn(connection);
    when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
    when(preparedStatement.executeQuery()).thenReturn(resultSet);
    when(preparedStatement.executeUpdate()).thenReturn(1);
    when(resultSet.next()).thenReturn(false);
    when(database.sqlUpdate(anyString())).thenReturn(sqlUpdate);
    when(sqlUpdate.execute()).thenReturn(1);
  }

  static void assertContainsKeyRequiresValue(
      BiPredicate<Map<String, Optional<String>>, String> containsKey) {
    Map<String, Optional<String>> args = new HashMap<>();
    args.put("key1", Optional.of("value1"));
    args.put("key2", Optional.of("value2"));
    args.put("key3", Optional.empty());

    assertTrue(containsKey.test(args, "key1"));
    assertFalse(containsKey.test(args, "key3"));
    assertFalse(containsKey.test(args, "key4"));
  }

  static void assertContainsKeyRejectsNullKey(
      BiPredicate<Map<String, Optional<String>>, String> containsKey) {
    Map<String, Optional<String>> args = new HashMap<>();
    args.put("key1", Optional.of("value1"));

    assertFalse(containsKey.test(args, null));
  }
}
