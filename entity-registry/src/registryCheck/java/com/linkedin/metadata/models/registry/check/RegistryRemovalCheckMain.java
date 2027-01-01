package com.linkedin.metadata.models.registry.check;

import static com.linkedin.metadata.models.registry.check.RegistryRemovalCheck.CORE_REGISTRY_PATH;
import static com.linkedin.metadata.models.registry.check.RegistryRemovalCheck.RELEASE_BRANCH;
import static com.linkedin.metadata.models.registry.check.RegistryRemovalCheck.firstLine;

import com.linkedin.metadata.models.registry.check.RegistryRemovalCheck.Failure;
import com.linkedin.metadata.models.registry.check.RegistryRemovalCheck.SourceFile;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nonnull;

/**
 * Runs {@link RegistryRemovalCheck} on a working tree: {@code <repository root> <base ref>}, as
 * {@code ./gradlew :entity-registry:checkRegistryRemovals -PregistryBaseRef=<ref>} does. The base
 * is the core {@code entity-registry.yml} at the merge base of the ref and {@code HEAD}, or an
 * empty registry if the file didn't exist there. Prints each failure on its own line and exits 1 if
 * there is any.
 */
public final class RegistryRemovalCheckMain {

  /**
   * Every bootstrap MCP template and GraphQL schema in the repository, fork modules included.
   * Untracked files count too, so a local run sees a template that isn't added yet.
   */
  private static final List<String> BOOTSTRAP_TEMPLATE_PATHSPECS =
      List.of(
          ":(glob)**/src/main/resources/bootstrap_mcps/**/*.yaml",
          ":(glob)**/src/main/resources/bootstrap_mcps/**/*.yml");

  private static final List<String> GRAPHQL_PATHSPECS =
      List.of(":(glob)**/src/main/resources/**/*.graphql");

  /** A git call this check makes takes well under a second; this only stops a hung one. */
  private static final long GIT_TIMEOUT_SECONDS = 300;

  private RegistryRemovalCheckMain() {}

  public static void main(final String[] args) throws InterruptedException {
    if (args.length != 2) {
      System.err.println("Usage: RegistryRemovalCheckMain <repository root> <base ref>");
      System.exit(2);
    }
    final int exitCode;
    try {
      exitCode = run(Path.of(args[0]), args[1], System.out, System.err);
    } catch (IOException | IllegalStateException e) {
      System.err.println("Registry removal check couldn't run: " + e.getMessage());
      System.exit(2);
      return;
    } catch (RuntimeException e) {
      // A bug in the check, not a problem with the change: exit 2 like the other errors, so it
      // isn't read as failures, and keep the stack trace for whoever fixes it.
      System.err.println("Registry removal check couldn't run: " + e);
      e.printStackTrace(System.err);
      System.exit(2);
      return;
    }
    System.exit(exitCode);
  }

  /** Runs the check and returns the exit code: 0 when it passes, 1 when it fails. */
  static int run(
      @Nonnull final Path repoRoot,
      @Nonnull final String baseRef,
      @Nonnull final PrintStream out,
      @Nonnull final PrintStream err)
      throws IOException, InterruptedException {
    final String mergeBase = mergeBase(repoRoot, baseRef);
    final RegistryFile base;
    try {
      base = RegistryFile.parse(fileAt(repoRoot, mergeBase, CORE_REGISTRY_PATH));
    } catch (IOException e) {
      throw new IllegalStateException(
          String.format(
              "%s at %s (merge base of %s) can't be parsed: %s",
              CORE_REGISTRY_PATH, mergeBase, baseRef, e.getMessage()),
          e);
    }
    final RegistryFile pr;
    try {
      pr = RegistryFile.parse(workingFile(repoRoot, CORE_REGISTRY_PATH));
    } catch (IOException e) {
      err.printf(
          "%s: can't be parsed, so the check can't compare it (%s). Fix: make it valid.%n",
          CORE_REGISTRY_PATH, firstLine(e.getMessage()));
      return 1;
    }
    final List<SourceFile> templates = workingFiles(repoRoot, BOOTSTRAP_TEMPLATE_PATHSPECS);
    final List<SourceFile> graphqlFiles = workingFiles(repoRoot, GRAPHQL_PATHSPECS);
    final boolean releaseBranch = RELEASE_BRANCH.matcher(baseRef).matches();
    final List<Failure> failures =
        RegistryRemovalCheck.check(base, pr, releaseBranch, templates, graphqlFiles);
    final String compared =
        String.format(
            "%s compared with %s%s at %s; %d bootstrap templates and %d GraphQL files read",
            CORE_REGISTRY_PATH,
            baseRef,
            releaseBranch ? " (a release branch: no new tombstones)" : "",
            mergeBase.substring(0, Math.min(10, mergeBase.length())),
            templates.size(),
            graphqlFiles.size());
    if (failures.isEmpty()) {
      out.println("Registry removal check passed: " + compared + ".");
      return 0;
    }
    failures.forEach(failure -> err.println(failure.message()));
    err.printf(
        "Registry removal check failed with %d problem(s): %s. Every removal from the registry"
            + " needs a tombstone; there is no override.%n",
        failures.size(), compared);
    return 1;
  }

  @Nonnull
  private static String mergeBase(@Nonnull final Path repoRoot, @Nonnull final String baseRef)
      throws IOException, InterruptedException {
    final GitResult result = git(repoRoot, "merge-base", baseRef, "HEAD");
    if (result.exitCode() != 0 || result.stdout().isBlank()) {
      throw new IllegalStateException(
          String.format(
              "can't find the merge base of %s and HEAD (%s). Fetch the base branch, for example"
                  + " `git fetch origin master`, or pass -PregistryBaseRef=<ref>.",
              baseRef, result.stderr().strip()));
    }
    return result.stdout().strip();
  }

  /**
   * The file's content at the commit, or an empty string if it doesn't exist there. Any other git
   * error throws, so a broken lookup never reads as a missing file and passes every removal.
   */
  @Nonnull
  static String fileAt(
      @Nonnull final Path repoRoot, @Nonnull final String commit, @Nonnull final String path)
      throws IOException, InterruptedException {
    // ls-tree prints the path when it exists, nothing when it doesn't, and fails on a bad commit.
    final GitResult listing = git(repoRoot, "ls-tree", "--name-only", commit, "--", path);
    if (listing.exitCode() != 0) {
      throw new IllegalStateException(
          String.format("can't list %s at %s: %s", path, commit, listing.stderr().strip()));
    }
    if (listing.stdout().isBlank()) {
      return "";
    }
    final String object = commit + ":" + path;
    final GitResult result = git(repoRoot, "show", object);
    if (result.exitCode() != 0) {
      throw new IllegalStateException(
          String.format("can't read %s: %s", object, result.stderr().strip()));
    }
    return result.stdout();
  }

  @Nonnull
  private static String workingFile(@Nonnull final Path repoRoot, @Nonnull final String path)
      throws IOException {
    final Path file = repoRoot.resolve(path);
    return Files.exists(file) ? Files.readString(file, StandardCharsets.UTF_8) : "";
  }

  /** The working tree's files that match, tracked or untracked but not ignored, sorted by path. */
  @Nonnull
  private static List<SourceFile> workingFiles(
      @Nonnull final Path repoRoot, @Nonnull final List<String> pathspecs)
      throws IOException, InterruptedException {
    final List<String> args =
        new ArrayList<>(
            List.of("ls-files", "-z", "--cached", "--others", "--exclude-standard", "--"));
    args.addAll(pathspecs);
    final GitResult result = git(repoRoot, args.toArray(String[]::new));
    if (result.exitCode() != 0) {
      throw new IllegalStateException("git ls-files failed: " + result.stderr().strip());
    }
    final List<SourceFile> files = new ArrayList<>();
    for (final String path :
        Arrays.stream(result.stdout().split("\0"))
            .filter(path -> !path.isEmpty())
            .distinct()
            .sorted()
            .toList()) {
      final Path file = repoRoot.resolve(path);
      // A file deleted from the working tree but still in the index is gone from the change.
      if (Files.isRegularFile(file)) {
        files.add(new SourceFile(path, Files.readString(file, StandardCharsets.UTF_8)));
      }
    }
    return files;
  }

  private record GitResult(int exitCode, @Nonnull String stdout, @Nonnull String stderr) {}

  @Nonnull
  private static GitResult git(@Nonnull final Path repoRoot, @Nonnull final String... args)
      throws IOException, InterruptedException {
    final List<String> command = new ArrayList<>(List.of("git", "-C", repoRoot.toString()));
    command.addAll(List.of(args));
    final Process process = new ProcessBuilder(command).start();
    process.getOutputStream().close();
    // Read both streams on their own threads, so a full pipe can't block git and a hung git can't
    // block this thread past the timeout.
    final CompletableFuture<String> stdout =
        CompletableFuture.supplyAsync(() -> readAll(process.getInputStream()));
    final CompletableFuture<String> stderr =
        CompletableFuture.supplyAsync(() -> readAll(process.getErrorStream()));
    if (!process.waitFor(GIT_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
      process.destroyForcibly();
      throw new IllegalStateException(
          String.format(
              "`git %s` didn't finish in %d seconds", String.join(" ", args), GIT_TIMEOUT_SECONDS));
    }
    return new GitResult(process.exitValue(), stdout.join(), stderr.join());
  }

  @Nonnull
  private static String readAll(@Nonnull final InputStream stream) {
    try (stream) {
      return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
