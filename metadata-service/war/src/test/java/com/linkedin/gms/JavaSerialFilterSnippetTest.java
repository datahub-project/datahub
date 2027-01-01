package com.linkedin.gms;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

import java.io.File;
import java.io.IOException;
import java.io.ObjectInputFilter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Enumeration;
import java.util.List;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Checks the JVM-wide serial filter that docker/snippets/java_serial_filter.sh writes into every
 * image's java.security.
 *
 * <p>Some classes parse data from the stream when they are deserialized: Jackson's
 * NodeSerialization re-parses JSON in readResolve, and protobuf's
 * GeneratedMessageLite$SerializedForm parses message bytes in readResolve. Libraries bundle
 * relocated copies of both, and the filter must reject each copy. This test finds every such class
 * on the test classpath, under any prefix, and fails if the filter does not reject it.
 *
 * <p>The test lives in metadata-service/war because its test runtime classpath holds the full GMS
 * runtime classpath. It does not see jars that only other images ship (datahub-frontend, the
 * standalone consumers, datahub-upgrade), so a relocated copy that only those images bundle is not
 * checked here.
 */
public class JavaSerialFilterSnippetTest {

  private static final String SNIPPET = "docker/snippets/java_serial_filter.sh";
  private static final Pattern FILTER_START_LINE =
      Pattern.compile("^JAVA_SERIAL_FILTER='([^'\"$`\\\\]*)'$");
  private static final Pattern FILTER_APPEND_LINE =
      Pattern.compile("^JAVA_SERIAL_FILTER=\"\\$\\{JAVA_SERIAL_FILTER\\};([^'\"$`\\\\]*)\"$");
  private static final String NODE_SERIALIZATION = "/databind/node/NodeSerialization.class";
  private static final String PROTOBUF_SERIALIZED_FORM =
      "/GeneratedMessageLite$SerializedForm.class";

  /**
   * One class per rule group on the GMS classpath, so that a removed rule fails here too. Names
   * carry no library version: the classpath scans below cover version-named relocations such as
   * Prometheus's shaded protobuf. The parquet, hadoop-thirdparty, curator and Woodstox rules target
   * jars that only datahub-upgrade ships, so they are not listed here.
   */
  private static final List<String> KNOWN_PARSING_CLASSES =
      List.of(
          "com.datastax.oss.driver.shaded.guava.common.collect.ImmutableList",
          "org.apache.kafka.shaded.com.google.protobuf.GeneratedMessageLite$SerializedForm",
          "software.amazon.awssdk.thirdparty.jackson.core.JsonPointer$Serialization",
          "com.hazelcast.shaded.com.fasterxml.jackson.databind.node.NodeSerialization",
          "com.hazelcast.shaded.tools.jackson.databind.node.NodeSerialization",
          "com.fasterxml.jackson.databind.node.NodeSerialization",
          "com.google.protobuf.GeneratedMessageLite$SerializedForm");

  /**
   * Classes DataHub serializes (Hazelcast values, bucket4j's entry processor) or that sit next to a
   * rule (ByteString next to GeneratedMessageLite, ObjectNode next to NodeSerialization). The
   * filter must leave them to the per-library filters.
   */
  private static final List<String> UNDECIDED_CLASSES =
      List.of(
          "java.util.ArrayList",
          "com.fasterxml.jackson.databind.node.ObjectNode",
          "com.google.protobuf.ByteString",
          "org.javatuples.Pair",
          "com.linkedin.metadata.systemmetadata.cache.KeyAspectEntityCountCacheKey",
          "com.linkedin.metadata.systemmetadata.KeyAspectEntityCountResult",
          "io.github.bucket4j.grid.hazelcast.HazelcastEntryProcessor");

  private ObjectInputFilter filter;

  @BeforeClass
  public void loadFilter() throws IOException {
    filter = ObjectInputFilter.Config.createFilter(readFilter(findSnippet()));
  }

  @Test
  public void rejectsEveryNodeSerializationOnTheClasspath() throws IOException {
    assertEveryCopyRejected(
        NODE_SERIALIZATION, "com.fasterxml.jackson.databind.node.NodeSerialization");
  }

  @Test
  public void rejectsEveryProtobufSerializedFormOnTheClasspath() throws IOException {
    assertEveryCopyRejected(
        PROTOBUF_SERIALIZED_FORM, "com.google.protobuf.GeneratedMessageLite$SerializedForm");
  }

  @Test
  public void rejectsKnownRelocatedParsers() {
    for (String className : KNOWN_PARSING_CLASSES) {
      assertEquals(status(className), ObjectInputFilter.Status.REJECTED, className);
    }
  }

  @Test
  public void leavesDataHubTypesUndecided() {
    for (String className : UNDECIDED_CLASSES) {
      assertNotEquals(status(className), ObjectInputFilter.Status.REJECTED, className);
    }
  }

  /**
   * Finds every class whose path ends with {@code suffix}, under any prefix, and fails if the
   * filter does not reject each one. {@code unshaded} must be among them, as a check of the scan
   * itself.
   */
  private void assertEveryCopyRejected(String suffix, String unshaded) throws IOException {
    List<String> found = findClasses(suffix);
    assertTrue(found.contains(unshaded), "classpath scan did not find " + unshaded + ": " + found);
    assertTrue(found.size() > 1, "expected relocated copies too: " + found);
    List<String> allowed = new ArrayList<>();
    for (String className : found) {
      if (status(className) != ObjectInputFilter.Status.REJECTED) {
        allowed.add(className);
      }
    }
    assertTrue(
        allowed.isEmpty(),
        "Add a !<package>.** rule to "
            + SNIPPET
            + " for these copies of "
            + suffix
            + ": "
            + allowed);
  }

  private ObjectInputFilter.Status status(String className) {
    Class<?> type;
    try {
      type = Class.forName(className, false, getClass().getClassLoader());
    } catch (ClassNotFoundException e) {
      fail(className + " is not on the test classpath; update the test", e);
      return null;
    }
    return filter.checkInput(new ClassOnlyFilterInfo(type));
  }

  /** Reads the filter value the snippet builds: one quoted start, then "${VAR};..." appends. */
  static String readFilter(Path snippet) throws IOException {
    StringBuilder value = null;
    for (String line : Files.readAllLines(snippet)) {
      if (!line.startsWith("JAVA_SERIAL_FILTER=")) {
        continue;
      }
      Matcher first = FILTER_START_LINE.matcher(line);
      Matcher append = FILTER_APPEND_LINE.matcher(line);
      if (value == null && first.matches()) {
        value = new StringBuilder(first.group(1));
      } else if (value != null && append.matches()) {
        value.append(';').append(append.group(1));
      } else {
        fail("Unexpected JAVA_SERIAL_FILTER line in " + snippet + ": " + line);
      }
    }
    assertTrue(value != null, "no JAVA_SERIAL_FILTER in " + snippet);
    assertFalse(value.toString().contains(";;"), value.toString());
    return value.toString();
  }

  private static Path findSnippet() {
    for (Path dir = Path.of("").toAbsolutePath(); dir != null; dir = dir.getParent()) {
      Path candidate = dir.resolve(SNIPPET);
      if (Files.isRegularFile(candidate)) {
        return candidate;
      }
    }
    throw new AssertionError(SNIPPET + " not found above " + Path.of("").toAbsolutePath());
  }

  /** Class names of every classpath entry whose path ends with {@code suffix}. */
  private static List<String> findClasses(String suffix) throws IOException {
    TreeSet<String> names = new TreeSet<>();
    for (String entry : System.getProperty("java.class.path").split(File.pathSeparator)) {
      Path path = Path.of(entry);
      if (Files.isDirectory(path)) {
        try (Stream<Path> files = Files.walk(path)) {
          files
              .map(p -> path.relativize(p).toString().replace(File.separatorChar, '/'))
              .filter(p -> p.endsWith(suffix))
              .forEach(p -> names.add(toClassName(p)));
        }
      } else if (Files.isRegularFile(path) && entry.endsWith(".jar")) {
        try (ZipFile zip = new ZipFile(path.toFile())) {
          for (Enumeration<? extends ZipEntry> e = zip.entries(); e.hasMoreElements(); ) {
            String name = e.nextElement().getName();
            if (name.endsWith(suffix) && !name.startsWith("META-INF/")) {
              names.add(toClassName(name));
            }
          }
        }
      }
    }
    return new ArrayList<>(names);
  }

  private static String toClassName(String path) {
    return path.substring(0, path.length() - ".class".length()).replace('/', '.');
  }

  /** Filter input for one class, with no array, depth or size to check. */
  private record ClassOnlyFilterInfo(Class<?> serialClass) implements ObjectInputFilter.FilterInfo {
    @Override
    public long arrayLength() {
      return -1;
    }

    @Override
    public long depth() {
      return 1;
    }

    @Override
    public long references() {
      return 1;
    }

    @Override
    public long streamBytes() {
      return 0;
    }
  }
}
