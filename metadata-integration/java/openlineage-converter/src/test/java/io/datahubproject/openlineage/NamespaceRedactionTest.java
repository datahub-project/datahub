package io.datahubproject.openlineage;

import static org.testng.Assert.assertEquals;

import io.datahubproject.openlineage.converter.OpenLineageToDataHub;
import org.testng.annotations.Test;

public class NamespaceRedactionTest {

  @Test
  public void namespacesWithoutAnAuthorityAreLoggedUnchanged() {
    for (String namespace : new String[] {"hive", "arn:aws:glue:us-east-1:123456789012"}) {
      assertEquals(OpenLineageToDataHub.redactedNamespace(namespace), namespace);
    }
  }

  @Test
  public void onlyTheSchemeOfAnAuthorityIsLogged() {
    // What OpenLineage's own JDBC sanitizer leaves when a password holds "?": indistinguishable
    // from host:port, so no authority is logged.
    assertEquals(
        OpenLineageToDataHub.redactedNamespace("postgresql://etl_user:test_password"),
        "postgresql://<redacted>");
    assertEquals(
        OpenLineageToDataHub.redactedNamespace("sqlserver://srv:1433;password=test_password;ss"),
        "sqlserver://<redacted>");
  }
}
