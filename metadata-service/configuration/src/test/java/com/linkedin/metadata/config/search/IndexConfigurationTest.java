package com.linkedin.metadata.config.search;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import org.testng.Assert;
import org.testng.annotations.Test;

public class IndexConfigurationTest {

  @Test
  public void testGetFinalPrefix_WithPrefix() {
    // Arrange
    IndexConfiguration config = new IndexConfiguration();
    config.setPrefix("prod");

    // Act
    String result = config.getFinalPrefix();

    // Assert
    Assert.assertEquals(result, "prod_");
  }

  @Test
  public void testGetFinalPrefix_EmptyPrefix() {
    // Arrange
    IndexConfiguration config = new IndexConfiguration();
    config.setPrefix("");

    // Act
    String result = config.getFinalPrefix();

    // Assert
    Assert.assertEquals(result, "");
  }

  @Test
  public void testGetFinalPrefix_NullPrefix() {
    // Arrange
    IndexConfiguration config = new IndexConfiguration();
    config.setPrefix(null);

    // Act
    String result = config.getFinalPrefix();

    // Assert
    Assert.assertEquals(result, "");
  }

  @Test
  public void testGetFinalPrefix_DefaultConstructor() {
    // Arrange
    IndexConfiguration config = new IndexConfiguration();
    // prefix is null by default

    // Act
    String result = config.getFinalPrefix();

    // Assert
    Assert.assertEquals(result, "");
  }

  @Test
  public void testGetFinalPrefix_WithComplexPrefix() {
    // Arrange
    IndexConfiguration config = new IndexConfiguration();
    config.setPrefix("kbcpyv7ss3-staging-test");

    // Act
    String result = config.getFinalPrefix();

    // Assert
    Assert.assertEquals(result, "kbcpyv7ss3-staging-test_");
  }

  @Test
  public void testGetFinalPrefix_WithWhitespacePrefix() {
    // Arrange
    IndexConfiguration config = new IndexConfiguration();
    config.setPrefix("   ");

    // Act
    String result = config.getFinalPrefix();

    // Assert
    // Whitespace-only string is not considered empty by isEmpty()
    Assert.assertEquals(result, "   _");
  }

  private static final String DATAJOB_CAPPED = "datajob_datahubingestioncheckpointaspect_v1";

  @Test
  public void testBuiltInCapLimitsTheCheckpointIndexBelowTheConfiguredBatch() {
    assertEquals(new IndexConfiguration().batchSizeFor(DATAJOB_CAPPED, 1000), 10);
  }

  @Test
  public void testBuiltInCapNeverRaisesABatchBelowIt() {
    assertEquals(new IndexConfiguration().batchSizeFor(DATAJOB_CAPPED, 5), 5);
  }

  @Test
  public void testUncappedIndexGetsTheConfiguredBatch() {
    assertEquals(new IndexConfiguration().batchSizeFor("prod_datasetindex_v2", 1000), 1000);
  }

  @Test
  public void testTenantPrefixAndRebuildTimestampResolveToTheLogicalName() {
    IndexConfiguration config = IndexConfiguration.builder().prefix("prod").build();

    assertEquals(config.batchSizeFor("prod_" + DATAJOB_CAPPED, 1000), 10);
    assertEquals(config.batchSizeFor("prod_" + DATAJOB_CAPPED + "_1765000000000", 1000), 10);
    assertEquals(
        config.batchSizeFor("prod_" + DATAJOB_CAPPED + "_0_13_1-0_1765000000000", 1000), 10);
  }

  @Test
  public void testUserOverrideReplacesTheConfiguredBatchForItsIndexOnly() {
    IndexConfiguration config =
        IndexConfiguration.builder()
            .prefix("prod")
            .batchSizeOverrides("{\"dataset_v2\": 50}")
            .build();

    assertEquals(config.batchSizeFor("prod_dataset_v2", 1000), 50);
    assertEquals(config.batchSizeFor("prod_dataset_v3", 1000), 1000);
    assertEquals(config.batchSizeFor("prod_dataset_v2_semantic_1765000000000", 1000), 1000);
    assertEquals(
        config.batchSizeFor("prod_dataset_v2_semantic_v2_5_0-1_1765000000000", 1000), 1000);
    assertEquals(config.batchSizeFor("prod_dataset_v2_v2_5_0-1_1765000000000", 1000), 50);
  }

  @Test
  public void testRebuildNamesWithUntaggedVersionResolveToTheirLogicalIndex() {
    IndexConfiguration config =
        IndexConfiguration.builder()
            .prefix("prod")
            .batchSizeOverrides("{\"dataset_v2\": 50}")
            .build();

    assertEquals(config.batchSizeFor("prod_dataset_v2_abcdef1-0_1765000000000", 1000), 50);
    assertEquals(config.batchSizeFor("prod_dataset_v2_1-0_1765000000000", 1000), 50);
    assertEquals(
        config.batchSizeFor("prod_dataset_v2_semantic_abcdef1-0_1765000000000", 1000), 1000);
  }

  @Test
  public void testUserOverrideReplacesTheBuiltInCap() {
    IndexConfiguration config =
        IndexConfiguration.builder()
            .batchSizeOverrides("{\"" + DATAJOB_CAPPED + "\": 100}")
            .build();

    assertEquals(config.batchSizeFor(DATAJOB_CAPPED, 1000), 100);
  }

  @Test
  public void testUserOverrideNamesAreCaseInsensitive() {
    IndexConfiguration config =
        IndexConfiguration.builder().batchSizeOverrides("{\"DataSet_V2\": 50}").build();

    assertEquals(config.batchSizeFor("dataset_v2", 1000), 50);
  }

  @Test
  public void testUnsetOverridesParseToNone() {
    for (String unset : new String[] {null, "", "  ", "null", "#{null}"}) {
      assertTrue(IndexConfiguration.parseBatchSizeOverrides(unset).isEmpty(), unset);
    }
  }

  @Test
  public void testOverridesMustBeAJsonObject() {
    assertThrows(
        IllegalArgumentException.class, () -> IndexConfiguration.parseBatchSizeOverrides("[10]"));
  }

  @Test
  public void testOverridesMustBePositiveWholeNumbers() {
    for (String invalid : new String[] {"{\"a\": 0}", "{\"a\": 1.5}", "{\"a\": \"10\"}"}) {
      assertThrows(
          IllegalArgumentException.class,
          () -> IndexConfiguration.parseBatchSizeOverrides(invalid));
    }
  }

  @Test
  public void testOverridesNameEachIndexOnce() {
    assertThrows(
        IllegalArgumentException.class,
        () -> IndexConfiguration.parseBatchSizeOverrides("{\"Dataset_V2\": 1, \"dataset_v2\": 2}"));
  }
}
