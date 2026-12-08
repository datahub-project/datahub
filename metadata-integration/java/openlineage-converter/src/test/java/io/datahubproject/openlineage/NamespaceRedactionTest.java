package io.datahubproject.openlineage;

import static org.testng.Assert.assertEquals;

import io.datahubproject.openlineage.converter.OpenLineageToDataHub;
import org.testng.annotations.Test;

public class NamespaceRedactionTest {

  @Test
  public void plainNamespacesAreLoggedUnchanged() {
    for (String namespace :
        new String[] {
          "postgres://pg.internal:5432",
          "kafka://broker1:9092,broker2:9092",
          "s3://bucket/warehouse/events",
          "arn:aws:glue:us-east-1:123456789012",
          "hive"
        }) {
      assertEquals(OpenLineageToDataHub.redactedNamespace(namespace), namespace);
    }
  }

  @Test
  public void namespacesThatMayHoldCredentialsAreRedacted() {
    // What OpenLineage's own JDBC sanitizer leaves when a password holds "#" or ";".
    assertEquals(
        OpenLineageToDataHub.redactedNamespace(
            "postgresql://etl_user:test_password#x@pg.internal:5432/app"),
        "postgresql://<redacted>");
    assertEquals(
        OpenLineageToDataHub.redactedNamespace("sqlserver://srv:1433;password=test_password;ss"),
        "sqlserver://<redacted>");
  }
}
