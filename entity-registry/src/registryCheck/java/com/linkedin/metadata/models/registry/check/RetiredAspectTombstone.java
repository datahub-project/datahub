package com.linkedin.metadata.models.registry.check;

import com.fasterxml.jackson.databind.node.TextNode;
import com.linkedin.metadata.models.AspectIndexNames;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.ConfigEntityRegistry;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.models.registry.ProtectedNames;
import com.linkedin.metadata.models.registry.config.RetiredAspect;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;

/**
 * Prints the {@code retired.aspects} entry, a {@link RetiredAspect}, that retires an aspect from an
 * entity type: {@code <entity-registry.yml> <entity type> <aspect>}, as {@code ./gradlew
 * :entity-registry:retiredAspectTombstone -Pentity=<entity type> -Paspect=<aspect>} runs it. Its
 * search fields and relationships come from the aspect's annotations ({@link AspectIndexNames}), so
 * run it while the registry still attaches the aspect and its PDL is still there.
 *
 * <p>Exits 0 with the entry, 1 when the registry doesn't attach the aspect to the entity type or
 * the aspect can't be retired, and 2 when it can't run.
 */
public final class RetiredAspectTombstone {

  private static final String USAGE =
      "Usage: ./gradlew :entity-registry:retiredAspectTombstone -Pentity=<entity type>"
          + " -Paspect=<aspect>";

  /** A name YAML reads as that string without quotes, in flow style. */
  private static final Pattern YAML_PLAIN_SCALAR = Pattern.compile("[A-Za-z_][A-Za-z0-9_.]*");

  /** Plain names YAML 1.1, which the registry's reader follows, reads as booleans or null. */
  private static final Set<String> NON_STRING_WORDS =
      Set.of("y", "n", "yes", "no", "true", "false", "on", "off", "null");

  /** Why no entry can be printed. */
  static final class NoEntryException extends Exception {
    NoEntryException(@Nonnull final String message) {
      super(message);
    }
  }

  private RetiredAspectTombstone() {}

  public static void main(final String[] args) {
    System.exit(run(args, System.out, System.err));
  }

  /** Prints the entry and returns the exit code. */
  static int run(
      @Nonnull final String[] args,
      @Nonnull final PrintStream out,
      @Nonnull final PrintStream err) {
    if (args.length != 3 || args[1].isBlank() || args[2].isBlank()) {
      err.println(USAGE);
      return 2;
    }
    final EntityRegistry registry;
    try (InputStream registryFile = Files.newInputStream(Path.of(args[0]))) {
      registry = new ConfigEntityRegistry(registryFile);
    } catch (IOException | RuntimeException e) {
      err.println("Can't load the entity registry " + args[0] + ": " + e);
      e.printStackTrace(err);
      return 2;
    }
    try {
      out.println(entry(registry, args[1].strip(), args[2].strip()));
      return 0;
    } catch (NoEntryException e) {
      err.println(e.getMessage());
      return 1;
    }
  }

  /**
   * The entry, in flow style, such as {@code - {entity: dataset, name: oldAspect, searchFields: [a,
   * b], relationships: [R]}}. Names match in any case, as tombstones do; the entry spells them as
   * the registry does.
   */
  @Nonnull
  static String entry(
      @Nonnull final EntityRegistry registry,
      @Nonnull final String entityType,
      @Nonnull final String aspectName)
      throws NoEntryException {
    final EntitySpec entitySpec =
        registry
            .findEntitySpec(entityType)
            .orElseThrow(
                () ->
                    new NoEntryException(
                        String.format(
                            "The entity registry has no entity type '%s'. To retire a whole"
                                + " entity type, add it under retired.entities instead.",
                            entityType)));
    final AspectSpec aspectSpec =
        entitySpec.getAspectSpecs().stream()
            .filter(spec -> spec.getName().equalsIgnoreCase(aspectName))
            .findFirst()
            .orElseThrow(
                () ->
                    new NoEntryException(
                        String.format(
                            "Entity type '%s' has no aspect '%s'. Run this before you remove the"
                                + " aspect from the entity registry and delete its PDL.",
                            entitySpec.getName(), aspectName)));
    if (ProtectedNames.isProtectedAspect(aspectSpec.getName(), entitySpec.getKeyAspectName())) {
      throw new NoEntryException(
          String.format(
              "Aspect '%s' of entity type '%s' is protected, as status or the entity type's key"
                  + " aspect, so it can't be retired.",
              aspectSpec.getName(), entitySpec.getName()));
    }
    final AspectIndexNames names = AspectIndexNames.of(aspectSpec);
    return String.format(
        "- {entity: %s, name: %s, searchFields: %s, relationships: %s}",
        yamlName(entitySpec.getName()),
        yamlName(aspectSpec.getName()),
        yamlList(names.searchFields()),
        yamlList(names.relationships()));
  }

  /** The name as a YAML scalar: plain when YAML reads it back as the same string, else quoted. */
  @Nonnull
  static String yamlName(@Nonnull final String name) {
    if (YAML_PLAIN_SCALAR.matcher(name).matches()
        && !NON_STRING_WORDS.contains(name.toLowerCase(Locale.ROOT))) {
      return name;
    }
    // A JSON string is a YAML double-quoted scalar.
    return TextNode.valueOf(name).toString();
  }

  @Nonnull
  private static String yamlList(@Nonnull final List<String> names) {
    return names.stream()
        .map(RetiredAspectTombstone::yamlName)
        .collect(Collectors.joining(", ", "[", "]"));
  }
}
