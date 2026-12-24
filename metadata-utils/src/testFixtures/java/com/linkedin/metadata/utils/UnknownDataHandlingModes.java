package com.linkedin.metadata.utils;

import javax.annotation.Nonnull;
import org.testng.annotations.DataProvider;

/**
 * Runs a test once per unknown-data handling a deployment can select with its flags, so a test
 * whose outcome depends on them asserts each one: strict (flags off, the behavior before unknown
 * data was tolerated), both kinds tolerated, and each kind alone.
 *
 * <pre>{@code
 * @Test(dataProvider = UnknownDataHandlingModes.MODES, dataProviderClass = UnknownDataHandlingModes.class)
 * public void testSomething(UnknownDataHandlingModes.Mode mode) {
 *   mode.use();
 *   if (mode.toleratesUnknownEnum()) { ... } else { ... }
 * }
 * }</pre>
 */
public final class UnknownDataHandlingModes {

  public static final String MODES = "unknownDataHandlingModes";

  private UnknownDataHandlingModes() {}

  /** One handling, named for the flags that select it. */
  public static final class Mode {
    private final String name;
    private final UnknownDataHandling handling;

    private Mode(@Nonnull final String name, @Nonnull final UnknownDataHandling handling) {
      this.name = name;
      this.handling = handling;
    }

    /** Installs this handling as the test override, until the class's reset. */
    public void use() {
      UnknownDataHandlingsForTests.use(handling);
    }

    public boolean toleratesUnknownEntityAspect() {
      return handling.toleratesUnknownEntityAspect();
    }

    public boolean toleratesUnknownEnum() {
      return handling.toleratesUnknownEnum();
    }

    /**
     * Whether either kind is tolerated. Some rules apply under either kind, such as leaving a row
     * stamped with a newer schema version as stored.
     */
    public boolean toleratesAny() {
      return toleratesUnknownEntityAspect() || toleratesUnknownEnum();
    }

    @Override
    public String toString() {
      return name;
    }
  }

  @DataProvider(name = MODES)
  public static Object[][] modes() {
    return new Object[][] {
      {new Mode("strict", StrictHandling.INSTANCE)},
      {new Mode("tolerant", TolerantHandling.INSTANCE)},
      {new Mode("entityAspectOnly", TolerantHandling.of(true, false, entityType -> true))},
      {new Mode("enumOnly", TolerantHandling.of(false, true, entityType -> true))},
    };
  }
}
