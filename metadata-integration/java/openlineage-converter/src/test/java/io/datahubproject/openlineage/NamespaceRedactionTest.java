package io.datahubproject.openlineage;

import static org.testng.Assert.assertEquals;

import io.datahubproject.openlineage.converter.OpenLineageToDataHub;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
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
        OpenLineageToDataHub.redactedNamespace("sqlserver://srv:1433;password=test_password;x"),
        "sqlserver://<redacted>");
  }

  @Test
  public void anUnmatchedKeyIsShownWithTheConfiguredKeysOfItsScheme() {
    Set<String> configured =
        new HashSet<>(
            Arrays.asList(
                "postgresql://pg2.internal:5432", "mysql://my.internal:3306", "postgresql://pg1"));
    assertEquals(
        OpenLineageToDataHub.configuredKeysWithScheme(configured, "postgresql://pg1:5432"),
        Arrays.asList("postgresql://pg1", "postgresql://pg2.internal:5432"));
    assertEquals(
        OpenLineageToDataHub.configuredKeysWithScheme(configured, "hive"), Collections.emptyList());
  }
}
