package com.linkedin.metadata.models.registry.check;

import static com.linkedin.metadata.models.registry.check.RegistryRemovalCheck.CORE_REGISTRY_PATH;
import static com.linkedin.metadata.models.registry.check.RegistryRemovalCheck.RELEASE_BRANCH;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertThrows;
import static org.testng.Assert.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** Reads the base registry through git, at the merge base of the base ref and HEAD. */
public class RegistryRemovalCheckMainTest {

  private static final String WITH_CONSTRAINT =
      """
      entities:
        - name: dataset
          keyAspect: datasetKey
          aspects: []
        - name: constraint
          keyAspect: constraintKey
          aspects: []
      """;

  private Path repo;

  @BeforeMethod
  public void createRepo() throws IOException {
    repo = Files.createTempDirectory("registry-removal-check");
  }

  @AfterMethod(alwaysRun = true)
  public void deleteRepo() throws IOException {
    // Runs even when createRepo failed, so there may be nothing to delete.
    if (repo == null || !Files.exists(repo)) {
      return;
    }
    try (Stream<Path> paths = Files.walk(repo)) {
      for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
        Files.delete(path);
      }
    }
    repo = null;
  }

  @Test
  public void comparesWithTheMergeBaseAndTreatsAMissingFileAsEmpty() throws Exception {
    git("init", "--quiet");
    git("checkout", "--quiet", "-b", "main");
    Files.writeString(repo.resolve("README.md"), "repo\n");
    commit("before the registry");
    git("branch", "before-registry");
    writeRegistry(WITH_CONSTRAINT);
    commit("add the registry");
    git("checkout", "--quiet", "-b", "feature");
    git("checkout", "--quiet", "main");
    // Added on the base branch after the feature branched: the feature doesn't remove it.
    writeRegistry(
        WITH_CONSTRAINT
            + "  - name: addedOnMain\n    keyAspect: addedOnMainKey\n    aspects: []\n");
    commit("add an entity type on main");
    git("checkout", "--quiet", "feature");
    writeRegistry(WITH_CONSTRAINT.replace("constraint", "renamed"));

    Output failed = run("main");
    assertEquals(failed.exitCode(), 1);
    assertTrue(failed.err().contains("'constraint'"), failed.err());
    assertFalse(failed.err().contains("addedOnMain"), failed.err());

    Output passed = run("before-registry");
    assertEquals(passed.exitCode(), 0, passed.err());
  }

  @Test
  public void aTombstoneAddedAgainstAReleaseBranchFails() throws Exception {
    git("init", "--quiet");
    git("checkout", "--quiet", "-b", "main");
    writeRegistry(WITH_CONSTRAINT);
    commit("add the registry");
    git("branch", "releases/v2.5.0");
    git("checkout", "--quiet", "-b", "feature");
    writeRegistry(
        WITH_CONSTRAINT.replace(
                "  - name: constraint\n    keyAspect: constraintKey\n    aspects: []\n", "")
            + "retired:\n  entities:\n    - constraint\n");

    assertEquals(run("main").exitCode(), 0);
    Output failed = run("releases/v2.5.0");
    assertEquals(failed.exitCode(), 1);
    assertTrue(failed.err().contains("'constraint' is retired on a release branch"), failed.err());
  }

  @Test
  public void releaseAndHotfixBaseRefsAreReleaseBranches() {
    for (String ref :
        List.of(
            "releases/v2.5.0",
            "origin/releases/v2.5.0",
            "origin/hotfixes/v2.4.0",
            "refs/heads/hotfixes/v2.4.0",
            "refs/remotes/origin/releases/v2.5.0")) {
      assertTrue(RELEASE_BRANCH.matcher(ref).matches(), ref);
    }
    for (String ref : List.of("origin/master", "main", "origin/releases-notes", "releasesx/v1")) {
      assertFalse(RELEASE_BRANCH.matcher(ref).matches(), ref);
    }
  }

  @Test
  public void aBaseThatCantBeReadFailsInsteadOfCountingAsEmpty() throws Exception {
    git("init", "--quiet");
    writeRegistry(WITH_CONSTRAINT);
    commit("add the registry");

    // An empty base would pass every removal, so a lookup git rejects must not read as one.
    assertThrows(
        IllegalStateException.class,
        () -> RegistryRemovalCheckMain.fileAt(repo, "0".repeat(40), CORE_REGISTRY_PATH));
  }

  private record Output(int exitCode, String err) {}

  private Output run(String baseRef) throws Exception {
    ByteArrayOutputStream err = new ByteArrayOutputStream();
    int exitCode =
        RegistryRemovalCheckMain.run(
            repo,
            baseRef,
            new PrintStream(new ByteArrayOutputStream(), true, StandardCharsets.UTF_8),
            new PrintStream(err, true, StandardCharsets.UTF_8));
    return new Output(exitCode, err.toString(StandardCharsets.UTF_8));
  }

  private void writeRegistry(String yaml) throws IOException {
    Path file = repo.resolve(CORE_REGISTRY_PATH);
    Files.createDirectories(file.getParent());
    Files.writeString(file, yaml);
  }

  private void commit(String message) throws Exception {
    git("add", "--all");
    git("commit", "--quiet", "--no-gpg-sign", "-m", message);
  }

  /** Runs git in the test repository, isolated from the user's and the system's git config. */
  private void git(String... args) throws Exception {
    List<String> command = new ArrayList<>(List.of("git", "-C", repo.toString()));
    command.addAll(List.of(args));
    ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true);
    builder
        .environment()
        .putAll(
            Map.of(
                "HOME", repo.toString(),
                "GIT_CONFIG_NOSYSTEM", "1",
                "GIT_AUTHOR_NAME", "test",
                "GIT_AUTHOR_EMAIL", "test@example.com",
                "GIT_COMMITTER_NAME", "test",
                "GIT_COMMITTER_EMAIL", "test@example.com"));
    Process process = builder.start();
    String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    assertEquals(process.waitFor(), 0, String.join(" ", args) + ": " + output);
  }
}
