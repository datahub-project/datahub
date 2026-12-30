package com.linkedin.metadata.utils;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertTrue;

import java.util.List;
import java.util.Set;
import org.testng.TestNG;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;
import org.testng.xml.XmlClass;
import org.testng.xml.XmlSuite;
import org.testng.xml.XmlTest;

/**
 * Real TestNG runs: {@link UnknownDataHandlingsForTests#use} refuses a tolerating handling from a
 * setup method of a class not on the allowlist, and allows it in a test or for strict handling.
 */
public class TolerantSetupGuardTest {

  // The nested classes are also discovered as tests on their own; they only act inside a run here.
  private static volatile boolean inNestedRun;
  private static volatile IllegalStateException refusal;

  @Test
  public void testRefusedInBeforeMethod() {
    assertNotEquals(run(TolerantInBeforeMethod.class), 0);
    assertTrue(refusal.getMessage().contains("TolerantInBeforeMethod.useTolerant"));
  }

  @Test
  public void testRefusedForOneKindFromAHelperInBeforeClass() {
    assertNotEquals(run(EnumOnlyFromHelperInBeforeClass.class), 0);
    assertTrue(refusal.getMessage().contains("EnumOnlyFromHelperInBeforeClass.setUp"));
  }

  @Test
  public void testRefusedForASetupMethodInheritedFromAnUnlistedClass() {
    assertNotEquals(run(InheritsTolerantSetup.class), 0);
    assertTrue(refusal != null);
  }

  @Test
  public void testAllowedInATest() {
    assertEquals(run(TolerantInTest.class), 0);
    assertNull(refusal);
  }

  @Test
  public void testStrictAllowedInSetup() {
    assertEquals(run(StrictInBeforeMethod.class), 0);
    assertNull(refusal);
  }

  @Test
  public void testAllowlistMatchesTheClassDeclaringTheSetupMethod() {
    Set<String> listed = Set.of(TolerantInBeforeMethod.class.getName(), Outer.class.getName());

    assertTrue(TolerantSetupAllowlist.allows(TolerantInBeforeMethod.class, listed));
    assertTrue(TolerantSetupAllowlist.allows(Outer.Inner.class, listed));
    // A subclass of a listed class that declares its own tolerant setup method is not covered.
    assertFalse(TolerantSetupAllowlist.allows(OwnSetupInSubclass.class, listed));
    assertFalse(TolerantSetupAllowlist.allows(TolerantInTest.class, listed));
  }

  @Test
  public void testAllowlistIsLoaded() {
    assertTrue(
        TolerantSetupAllowlist.LISTED.contains("com.linkedin.metadata.entity.EntityServiceTest"));
    assertFalse(TolerantSetupAllowlist.LISTED.stream().anyMatch(name -> name.startsWith("#")));
  }

  /** The nested run's status: 0 when every test passed. */
  private static int run(Class<?> testClass) {
    XmlSuite suite = new XmlSuite();
    suite.setName("nested");
    XmlTest test = new XmlTest(suite);
    test.setName("nested-test");
    test.setXmlClasses(List.of(new XmlClass(testClass)));
    TestNG testng = new TestNG(false);
    testng.setXmlSuites(List.of(suite));
    refusal = null;
    inNestedRun = true;
    try {
      testng.run();
    } finally {
      inNestedRun = false;
      UnknownDataHandlingsForTests.reset();
    }
    assertSame(UnknownDataHandlings.handling(), StrictHandling.INSTANCE);
    return testng.getStatus();
  }

  private static void use(UnknownDataHandling handling) {
    if (!inNestedRun) {
      return;
    }
    try {
      UnknownDataHandlingsForTests.use(handling);
    } catch (IllegalStateException e) {
      refusal = e;
      throw e;
    }
  }

  public static class TolerantInBeforeMethod {
    @BeforeMethod
    public void useTolerant() {
      use(TolerantHandling.INSTANCE);
    }

    @AfterMethod(alwaysRun = true)
    public void resetHandling() {
      UnknownDataHandlingsForTests.reset();
    }

    @Test
    public void runs() {}
  }

  public static class InheritsTolerantSetup extends TolerantInBeforeMethod {}

  public static class OwnSetupInSubclass extends TolerantInBeforeMethod {
    @BeforeMethod
    public void useTolerantAgain() {
      use(TolerantHandling.INSTANCE);
    }
  }

  public static class EnumOnlyFromHelperInBeforeClass {
    @BeforeClass
    public void setUp() {
      useEnumOnly();
    }

    private static void useEnumOnly() {
      use(TolerantHandling.of(false, true, entityType -> true));
    }

    @Test
    public void runs() {}
  }

  public static class TolerantInTest {
    @AfterMethod(alwaysRun = true)
    public void resetHandling() {
      UnknownDataHandlingsForTests.reset();
    }

    @Test
    public void runs() {
      use(TolerantHandling.INSTANCE);
    }
  }

  public static class StrictInBeforeMethod {
    @BeforeMethod
    public void useStrict() {
      use(StrictHandling.INSTANCE);
    }

    @Test
    public void runs() {}
  }

  public static class Outer {
    public static class Inner {}
  }
}
