package io.openlineage.client.utils.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import org.junit.jupiter.api.Test;

/**
 * Guards DataHub's copy of {@link JdbcUrlSanitizer}. Goes through the public {@link
 * JdbcDatasetUtils} so it also fails if upstream's copy ships instead of ours.
 */
class JdbcUrlSanitizerTest {

  private static String namespace(String jdbcUrl) {
    return JdbcDatasetUtils.getDatasetIdentifier(jdbcUrl, "schema.table1", new Properties())
        .getNamespace();
  }

  @Test
  void passwordsWithUrlDelimitersNeverReachTheNamespace() {
    // Upstream's sanitizer only recognises [A-Za-z0-9_%] credentials: each of these kept the user
    // name and all or part of the password ("test_password...") in the namespace.
    List<String> urls =
        Arrays.asList(
            "jdbc:postgresql://etl_user:test_password?ss@pg.internal:5432/app",
            "jdbc:postgresql://etl_user:test_password#x@pg.internal:5432/app",
            "jdbc:postgresql://etl_user:test_password@ss@pg.internal:5432/app",
            "jdbc:mysql://etl_user:test_password/ss@my.internal:3306/app",
            "jdbc:sqlserver://etl_user:test_password;ss@srv:1433",
            "jdbc:unknown://etl_user:test_password ss@host.internal:5432/app",
            "jdbc:unknown://srv:1433;user=etl_user;password=test_password@ss;db=x",
            "jdbc:unknown://srv:1433;password=test_password)ss",
            "jdbc:unknown://srv:1433;password=test_password(ss;db=x",
            "jdbc:unknown://srv:1433;password=test_password,,ss;db=x",
            "jdbc:unknown://srv:1433;password=test_password),ss;db=x",
            "jdbc:unknown://(host=srv,port=1433,password=test_password),ss",
            "jdbc:unknown:thin:etl_user/test_password?ss@ora.internal:1521/SVC");
    for (String url : urls) {
      String namespace = namespace(url);
      assertFalse(
          namespace.contains("etl_user") || namespace.contains("test_password"),
          url + " -> " + namespace);
    }
  }

  @Test
  void keepsThePlainHostWhenTheCredentialsAreCleanlyRemoved() {
    assertEquals(
        "unknown://host.internal:5432",
        namespace("jdbc:unknown://etl_user:test_password%20ss@host.internal:5432/app"));
  }

  @Test
  void fallsBackToTheSchemeWhenTheHostCannotBeTrusted() {
    assertEquals(
        "postgresql://",
        namespace("jdbc:postgresql://etl_user:test_password?ss@pg.internal:5432/app"));
    assertEquals("sqlserver://", namespace("jdbc:sqlserver://etl_user:test_password;ss@srv:1433"));
    // The rest of a cut password can read as a second host, so the scheme alone is kept.
    assertEquals(
        "unknown://", namespace("jdbc:unknown://srv:1433;password=test_password,,ss;db=x"));
  }

  @Test
  void urlsWithoutCredentialsKeepUpstreamOutput() {
    assertEquals(
        "unknown://hostname:ssl=true;applicationName=MyApp",
        namespace("jdbc:unknown://hostname:ssl=true;applicationName=MyApp"));
    assertEquals(
        "mysql://address=(host=myhost1)(port=1111),address=(host=myhost2)(port=2222)",
        namespace(
            "jdbc:mysql://address=(host=myhost1)(port=1111)(user=etl_user)(password=test_password),"
                + "address=(host=myhost2)(port=2222)(user=etl_user)(password=test_password)"));
  }
}
