package com.linkedin.metadata.connectionregistry;

import static org.testng.Assert.assertEquals;

import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SharedAddressesTest {

  @DataProvider(name = "namespaces")
  public static Object[][] namespaces() {
    return new Object[][] {
      // Every AWS account in a region uses one Athena endpoint.
      {"athena://athena.us-east-1.amazonaws.com", true},
      {"athena://athena.cn-north-1.amazonaws.com.cn", true},
      {"athena://us-east-1:123456789012", false},
      // OpenLineage leaves the account-unique part out of a Redshift endpoint.
      {"redshift://main.us-east-1:5439", true},
      {"redshift://main.us-gov-west-1:5439", true},
      {"redshift://main.abc123xyz789.us-east-1.redshift.amazonaws.com:5439", false},
      {"redshift://wg.123456789012.eu-west-1.redshift-serverless.amazonaws.com:5439", false},
      {"redshift://warehouse.internal:5439", false},
      // A private address can be reused on two networks, but nothing in it says so.
      {"postgres://10.0.0.5:5432", false},
      {"postgres://main.us-east-1:5432", false},
      {"snowflake://myorg-acct1", false},
    };
  }

  @Test(dataProvider = "namespaces")
  public void testOnlyAddressesKnownToCoverSeveralServersAreShared(
      String namespace, boolean shared) {
    assertEquals(SharedAddresses.contains(namespace), shared, namespace);
  }
}
