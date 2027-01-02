package com.linkedin.datahub.upgrade.system.retired;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.function.Consumer;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Writes a container's termination message, which Kubernetes keeps in the pod status after the
 * container exits, so a caller reads a job's result without parsing its log.
 */
@Slf4j
public final class TerminationMessage {

  /** Kubernetes' default {@code terminationMessagePath}. */
  public static final Path DEFAULT_PATH = Path.of("/dev/termination-log");

  private TerminationMessage() {}

  /**
   * Writes the message to {@code path}, replacing what it holds. Kubernetes creates the file, so
   * where it doesn't exist, such as on Docker Compose, nothing is written. A write that fails is
   * logged rather than thrown: the job's log has the same line.
   */
  @Nonnull
  public static Consumer<String> toFile(@Nonnull final Path path) {
    return message -> {
      if (!Files.isRegularFile(path)) {
        log.debug("No termination message file at {}; not writing one", path);
        return;
      }
      try {
        Files.writeString(path, message, StandardCharsets.UTF_8);
      } catch (IOException | RuntimeException e) {
        log.warn("Couldn't write the termination message to {}", path, e);
      }
    };
  }
}
