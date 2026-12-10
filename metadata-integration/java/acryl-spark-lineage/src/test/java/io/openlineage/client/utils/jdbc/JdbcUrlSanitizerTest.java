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
            "jdbc:postgresql://etl_user:test_password?leaktail@pg.internal:5432/app",
            "jdbc:postgresql://etl_user:test_password#x@pg.internal:5432/app",
            "jdbc:postgresql://etl_user:test_password@leaktail@pg.internal:5432/app",
            "jdbc:mysql://etl_user:test_password/leaktail@my.internal:3306/app",
            "jdbc:sqlserver://etl_user:test_password;leaktail@srv:1433",
            "jdbc:unknown://etl_user:test_password leaktail@host.internal:5432/app",
            "jdbc:unknown://srv:1433;user=etl_user;password=test_password@leaktail;db=x",
            "jdbc:unknown://srv:1433;password=test_password)leaktail",
            "jdbc:unknown://srv:1433;password=test_password(leaktail;db=x",
            "jdbc:unknown://srv:1433;password=test_password,,leaktail;db=x",
            "jdbc:unknown://srv:1433;password=test_password),leaktail;db=x",
            "jdbc:unknown://srv:1433;password=test_password;db=leaktail",
            "jdbc:unknown://(host=srv,port=1433,password=test_password),leaktail",
            "jdbc:unknown://etl_user:test_password,leaktail@h1.internal:5432",
            "jdbc:unknown://etl_user:test_password,leaktail@h1.internal:5432,h2.internal:5432",
            "jdbc:unknown://etl_user:test_password@leaktail,x@h1.internal:5432,h2.internal:5432",
            "jdbc:unknown://abc:pwd=test_password,leaktail:1234",
            "jdbc:unknown:thin:etl_user/test_password?leaktail@ora.internal:1521/SVC");
    for (String url : urls) {
      String namespace = namespace(url);
      assertFalse(
          namespace.contains("etl_user")
              || namespace.contains("test_password")
              || namespace.contains("leaktail"),
          url + " -> " + namespace);
    }
  }

  @Test
  void keepsOnlyThePlainHostOfAUrlWithCredentials() {
    assertEquals(
        "unknown://host.internal:5432",
        namespace("jdbc:unknown://etl_user:test_password%20leaktail@host.internal:5432/app"));
    // Whatever follows a password, even a tail that reads as another parameter, comes after the
    // host and is dropped with it.
    assertEquals(
        "unknown://srv:1433",
        namespace("jdbc:unknown://srv:1433;password=test_password;db=leaktail"));
    assertEquals(
        "unknown://srv:1433",
        namespace("jdbc:unknown://srv:1433/db?password=test_password:leaktail&x=1"));
    // Opaque forms: which ":" tokens are the driver's cannot be told from a user name.
    assertEquals(
        "unknown://ora.internal:1521",
        namespace("jdbc:unknown:thin:etluser:test_password@ora.internal:1521/SVC"));
    assertEquals(
        "unknown://h1:5432,h2:5432",
        namespace("jdbc:unknown://etl_user:test_password@h1:5432,etl_user:test_password@h2:5432"));
    // Failover list with the userinfo written once, before the first host.
    assertEquals(
        "unknown://h1:5432,h2:5432",
        namespace("jdbc:unknown://etl_user:test_password@h1:5432,h2:5432/app"));
  }

  @Test
  void fallsBackToTheSchemeWhenTheHostCannotBeTrusted() {
    assertEquals(
        "postgresql://",
        namespace("jdbc:postgresql://etl_user:test_password?leaktail@pg.internal:5432/app"));
    assertEquals(
        "sqlserver://", namespace("jdbc:sqlserver://etl_user:test_password;leaktail@srv:1433"));
    // Hosts with different userinfo: a "," inside the password split it.
    assertEquals("unknown://", namespace("jdbc:unknown://etl_user:test_password,leaktail@h1:5432"));
    // Parameter groups are not a plain host list.
    assertEquals(
        "mysql://",
        namespace(
            "jdbc:mysql://(host=myhost1,port=1111,user=etl_user,password=test_password),"
                + "(host=myhost2,port=2222)"));
  }

  @Test
  void urlsWithoutCredentialsKeepUpstreamOutput() {
    assertEquals(
        "unknown://hostname:ssl=true;applicationName=MyApp",
        namespace("jdbc:unknown://hostname:ssl=true;applicationName=MyApp"));
    assertEquals(
        "mysql://address=(host=myhost1)(port=1111),address=(host=myhost2)(port=2222)",
        namespace(
            "jdbc:mysql://address=(host=myhost1)(port=1111),address=(host=myhost2)(port=2222)"));
  }
}
