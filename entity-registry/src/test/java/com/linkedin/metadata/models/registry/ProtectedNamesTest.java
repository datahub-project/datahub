package com.linkedin.metadata.models.registry;

import static org.testng.Assert.*;

import org.testng.annotations.Test;

public class ProtectedNamesTest {

  @Test
  public void testPlatformAndDeleteHookEntityTypesAreProtected() {
    assertTrue(ProtectedNames.isProtectedEntityType("dataset"));
    assertTrue(ProtectedNames.isProtectedEntityType("structuredProperty"));
    assertTrue(ProtectedNames.isProtectedEntityType("dataHubIngestionSource"));
    // Entity types match without regard to case, like the registry's lookups.
    assertTrue(ProtectedNames.isProtectedEntityType("STRUCTUREDPROPERTY"));
    assertFalse(ProtectedNames.isProtectedEntityType("dataHubView"));
  }

  @Test
  public void testStatusAndKeyAspectsAreProtected() {
    assertTrue(ProtectedNames.isProtectedAspect("status", null));
    assertTrue(ProtectedNames.isProtectedAspect("chartKey", "chartKey"));
    assertFalse(ProtectedNames.isProtectedAspect("chartInfo", "chartKey"));
    assertFalse(ProtectedNames.isProtectedAspect("chartKey", null));
    // Aspect names match without regard to case, like the tombstones they guard.
    assertTrue(ProtectedNames.isProtectedAspect("Status", null));
    assertTrue(ProtectedNames.isProtectedAspect("ChartKey", "chartKey"));
  }
}
