package com.linkedin.datahub.upgrade;

import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;
import picocli.CommandLine;

/**
 * The upgrade job's command line options. {@link UpgradeCli} and any bean that depends on an option
 * parse the raw arguments with this class, so both read an option the same way. Spring's {@code
 * ApplicationArguments} option parser does not fit: it only recognises {@code --name=value}, so it
 * misses {@code -n X} and {@code --nonblocking-classname X}.
 */
@Getter
public final class UpgradeCliArgs {

  @Nullable
  @CommandLine.Option(names = {"-u", "--upgrade-id"})
  private String upgradeId;

  @Nullable
  @CommandLine.Option(names = {"-a", "--arg"})
  private List<String> args;

  @Nullable
  @CommandLine.Option(
      names = {"-n", "--nonblocking-classname"},
      description =
          "Run only the specified non-blocking upgrade(s). Supports comma-delimited list "
              + "(e.g., BackfillBrowsePathsV2,BackfillPolicyFields). Only applicable with SystemUpdateNonBlocking.")
  private String nonBlockingClassnames;

  private UpgradeCliArgs() {}

  @Nonnull
  public static UpgradeCliArgs parse(@Nonnull final String... cmdLineArgs) {
    final UpgradeCliArgs parsed = new UpgradeCliArgs();
    new CommandLine(parsed).setCaseInsensitiveEnumValuesAllowed(true).parseArgs(cmdLineArgs);
    return parsed;
  }

  /**
   * The arguments handed to the upgrade: each {@code -a} value, then {@code
   * nonBlockingClassnames=<value>} when {@code -n} is set and not blank.
   */
  @Nonnull
  public List<String> upgradeArgs() {
    final List<String> upgradeArgs = args != null ? new ArrayList<>(args) : new ArrayList<>();
    if (nonBlockingClassnames != null && !nonBlockingClassnames.isBlank()) {
      upgradeArgs.add("nonBlockingClassnames=" + nonBlockingClassnames.trim());
    }
    return upgradeArgs;
  }
}
