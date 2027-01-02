package com.linkedin.metadata.utils;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertSame;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import com.linkedin.metadata.models.registry.EntityRegistry;
import java.util.Optional;
import java.util.ServiceLoader;
import org.testng.ITestClass;
import org.testng.ITestNGListener;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class UnknownDataHandlingsTest {

  private static final UnknownDataHandling ENTITY_ONLY =
      TolerantHandling.of(true, false, t -> true);

  @BeforeMethod
  @AfterMethod(alwaysRun = true)
  public void startUninstalled() {
    UnknownDataHandlingsForTests.reset();
    UnknownDataHandlingsForTests.uninstall();
  }

  @Test
  public void testTestOverrideLeavesTheInstalledHandling() {
    UnknownDataHandlings.install(ENTITY_ONLY);

    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    assertSame(UnknownDataHandlingsForTests.unwrapped(), TolerantHandling.INSTANCE);

    UnknownDataHandlingsForTests.reset();
    assertSame(UnknownDataHandlingsForTests.unwrapped(), ENTITY_ONLY);
    // Still installed: different flags still fail.
    assertThrows(
        IllegalStateException.class,
        () -> UnknownDataHandlings.install(TolerantHandling.of(false, true, t -> true)));
  }

  @Test
  public void testStrictUntilInstalled() {
    assertSame(UnknownDataHandlingsForTests.unwrapped(), StrictHandling.INSTANCE);

    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);
    UnknownDataHandlingsForTests.reset();

    assertSame(UnknownDataHandlingsForTests.unwrapped(), StrictHandling.INSTANCE);
  }

  @Test
  public void testInstallingTheSameFlagsAgainKeepsTheFirstHandling() {
    UnknownDataHandlings.install(ENTITY_ONLY);

    UnknownDataHandlings.install(TolerantHandling.of(true, false, t -> false));

    assertSame(UnknownDataHandlingsForTests.unwrapped(), ENTITY_ONLY);
  }

  @Test
  public void testInstalledHandlingSkipsRetiredNames() {
    EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.getRetiredNames()).thenReturn(RetiredNamesForTests.TOMBSTONE);
    UnknownDataHandlings.install(StrictHandling.INSTANCE);

    assertFalse(
        UnknownDataHandlings.handling()
            .admit(
                UnknownDataGuard.forSite(UnknownDataHandlingsTest.class, "test row"),
                registry,
                Optional.empty(),
                RetiredNamesForTests.RETIRED_ENTITY_TYPE,
                null,
                RetiredNamesForTests.RETIRED_ENTITY_URN));
  }

  @Test
  public void testUninstalledHandlingSkipsRetiredNamesAsAnInstalledOneDoes() {
    EntityRegistry registry = mock(EntityRegistry.class);
    when(registry.getRetiredNames()).thenReturn(RetiredNamesForTests.TOMBSTONE);
    UnknownDataGuard site = UnknownDataGuard.forSite(UnknownDataHandlingsTest.class, "test row");
    UnknownDataHandling handling = UnknownDataHandlings.handling();

    assertFalse(
        handling.admitUrn(
            site, registry, Optional.empty(), RetiredNamesForTests.RETIRED_ENTITY_URN, null));
    // A name the handling tolerates must also resolve through it, as a rollback looks its spec up.
    assertTrue(
        handling.toleratesUnknown(
            registry,
            RetiredNamesForTests.RETIRED_ASPECT_ENTITY_TYPE,
            RetiredNamesForTests.RETIRED_ASPECT));
    assertTrue(
        handling
            .aspectSpecForData(
                registry,
                RetiredNamesForTests.RETIRED_ASPECT_ENTITY_TYPE,
                RetiredNamesForTests.RETIRED_ASPECT)
            .isEmpty());
  }

  @Test
  public void testListenerRemovesAClassOverrideAndKeepsTheInstalledHandling() {
    UnknownDataHandlings.install(ENTITY_ONLY);
    // The class switches and never resets.
    UnknownDataHandlingsForTests.use(TolerantHandling.INSTANCE);

    new UnknownDataHandlingIsolationListener().onAfterClass(mock(ITestClass.class));

    assertSame(UnknownDataHandlingsForTests.unwrapped(), ENTITY_ONLY);
  }

  @Test
  public void testListenerIsLoadedForEveryTestRun() {
    // TestNG loads listeners through META-INF/services: without the entry, nothing resets.
    boolean registered = false;
    for (ITestNGListener listener : ServiceLoader.load(ITestNGListener.class)) {
      registered |= listener instanceof UnknownDataHandlingIsolationListener;
    }
    assertTrue(registered, "UnknownDataHandlingIsolationListener isn't in META-INF/services");
  }
}
