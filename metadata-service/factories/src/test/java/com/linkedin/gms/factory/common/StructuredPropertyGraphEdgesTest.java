package com.linkedin.gms.factory.common;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import org.testng.annotations.Test;

public class StructuredPropertyGraphEdgesTest {

  @Test
  public void testEnabledOnElasticsearch() {
    assertTrue(StructuredPropertyGraphEdges.enabled(true, "elasticsearch"));
  }

  @Test
  public void testDisabledOnNeo4j() {
    assertFalse(StructuredPropertyGraphEdges.enabled(true, "neo4j"));
  }

  @Test
  public void testDisabledByFlag() {
    assertFalse(StructuredPropertyGraphEdges.enabled(false, "elasticsearch"));
  }
}
