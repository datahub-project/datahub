package com.linkedin.datahub.upgrade.system.retired;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import org.testng.SkipException;
import org.testng.annotations.Test;

public class TerminationMessageTest {

  @Test
  public void testReplacesWhatTheFileHolds() throws Exception {
    Path file = Files.createTempFile("termination-log", "");
    Files.writeString(file, "an older and longer message");

    TerminationMessage.toFile(file).accept("{\"verdict\":\"SAFE_TO_DELETE\"}");

    assertEquals(Files.readString(file), "{\"verdict\":\"SAFE_TO_DELETE\"}");
  }

  @Test
  public void testWritesNothingWhereKubernetesMadeNoFile() throws Exception {
    Path file = Files.createTempDirectory("no-kubernetes").resolve("termination-log");

    TerminationMessage.toFile(file).accept("{}");

    assertFalse(Files.exists(file));
  }

  @Test
  public void testAWriteThatFailsDoesNotFailTheJob() throws Exception {
    Path file = Files.createTempFile("termination-log", "");
    assertTrue(file.toFile().setWritable(false));
    if (Files.isWritable(file)) {
      // Root writes past the permission bits, so the write can't be made to fail here.
      throw new SkipException("the file stays writable for this user");
    }

    TerminationMessage.toFile(file).accept("{}");

    assertEquals(Files.readString(file), "");
  }
}
