package com.linkedin.metadata.utils.retired;

import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import lombok.extern.slf4j.Slf4j;

/**
 * Every aspect field that can hold a reference to an entity type, with the rule for what to do when
 * it holds one to a retired type. The fields come from the registry's schemas; the rules come from
 * {@value #RULES_RESOURCE}. A field with no rule there is {@link ReferenceRule#UNCLASSIFIED}, which
 * callers treat as {@link ReferenceRule#SUPPORT}.
 */
@Slf4j
public final class ReferenceCatalog {

  public static final String RULES_RESOURCE = "/retired/reference-catalog.tsv";
  static final int COLUMNS = 8;
  static final String NO_FIX = "-";

  private final List<ReferenceField> fields;
  private final Map<String, ReferenceField> byKey = new HashMap<>();
  private final Map<String, List<ReferenceField>> byAspect;

  private ReferenceCatalog(@Nonnull final List<ReferenceField> fields) {
    this.fields = List.copyOf(fields);
    fields.forEach(field -> byKey.put(key(field.aspect(), field.path()), field));
    this.byAspect =
        this.fields.stream()
            .collect(
                Collectors.groupingBy(
                    ReferenceField::aspect,
                    Collectors.collectingAndThen(Collectors.toList(), List::copyOf)));
  }

  /** Builds the catalog from the registry and the bundled rules file. */
  @Nonnull
  public static ReferenceCatalog load(@Nonnull final EntityRegistry entityRegistry) {
    return build(entityRegistry, readRules());
  }

  /** The rows of the bundled rules file. */
  @Nonnull
  static List<ReferenceField> readRules() {
    try (InputStream in = ReferenceCatalog.class.getResourceAsStream(RULES_RESOURCE)) {
      if (in == null) {
        throw new IllegalStateException("Missing " + RULES_RESOURCE);
      }
      return parse(new InputStreamReader(in, StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Builds the catalog from the registry and the given rule rows. Scanned fields take their rule
   * from the row with the same aspect and path. A row for a field the scan doesn't find (a type
   * name in a field the name pattern misses) is added when its path is a string field of the
   * aspect, with the shape and lookup the schema gives it.
   */
  @Nonnull
  static ReferenceCatalog build(
      @Nonnull final EntityRegistry entityRegistry, @Nonnull final List<ReferenceField> rows) {
    final Map<String, ReferenceField> rowsByKey = new LinkedHashMap<>();
    rows.forEach(row -> rowsByKey.put(key(row.aspect(), row.path()), row));

    final List<ReferenceField> fields = new ArrayList<>();
    for (ReferenceField scanned : ReferenceFieldScanner.scan(entityRegistry)) {
      final ReferenceField row = rowsByKey.remove(key(scanned.aspect(), scanned.path()));
      fields.add(
          row == null
              ? scanned.withRule(ReferenceRule.UNCLASSIFIED, null)
              : scanned.withRule(row.rule(), row.fix()));
    }
    if (!rowsByKey.isEmpty()) {
      final Map<String, AspectSpec> aspects = new HashMap<>();
      ReferenceFieldScanner.uniqueAspects(entityRegistry)
          .forEach(spec -> aspects.put(spec.getName(), spec));
      for (ReferenceField row : rowsByKey.values()) {
        final ReferenceField described = describe(entityRegistry, aspects, row);
        if (described == null) {
          // The snapshot test fails on such rows; at runtime the field is simply gone.
          log.warn("Ignoring reference rule for unknown field {} {}", row.aspect(), row.path());
        } else {
          fields.add(described);
        }
      }
    }
    fields.sort(Comparator.comparing(ReferenceField::aspect).thenComparing(ReferenceField::path));
    return new ReferenceCatalog(fields);
  }

  /**
   * The row with the shape and lookup the schema gives its path, or null when there's no such
   * string field.
   */
  static ReferenceField describe(
      @Nonnull final EntityRegistry entityRegistry,
      @Nonnull final Map<String, AspectSpec> aspects,
      @Nonnull final ReferenceField row) {
    final AspectSpec aspectSpec = aspects.get(row.aspect());
    if (aspectSpec == null) {
      return null;
    }
    final ReferenceField field =
        ReferenceFieldScanner.stringFields(entityRegistry, aspectSpec).get(row.path());
    return field == null
        ? null
        : new ReferenceField(
            row.aspect(),
            row.path(),
            row.kind(),
            row.holds(),
            field.shape(),
            field.lookup(),
            row.rule(),
            row.fix());
  }

  /**
   * Reads rule rows: tab-separated, one field per line; blank lines and {@code #} lines are
   * skipped.
   */
  @Nonnull
  static List<ReferenceField> parse(@Nonnull final Reader reader) throws IOException {
    final List<ReferenceField> rows = new ArrayList<>();
    final BufferedReader lines = new BufferedReader(reader);
    String line;
    int number = 0;
    while ((line = lines.readLine()) != null) {
      number++;
      if (line.isBlank() || line.startsWith("#")) {
        continue;
      }
      final String[] columns = line.split("\t", -1);
      if (columns.length != COLUMNS) {
        throw new IllegalArgumentException(
            String.format("Line %d has %d columns, expected %d", number, columns.length, COLUMNS));
      }
      try {
        rows.add(
            new ReferenceField(
                columns[0],
                columns[1],
                ReferenceKind.valueOf(columns[2]),
                new TreeSet<>(Arrays.asList(columns[3].split(","))),
                FieldShape.valueOf(columns[4]),
                ReferenceLookup.valueOf(columns[5]),
                ReferenceRule.valueOf(columns[6]),
                NO_FIX.equals(columns[7]) ? null : ReferenceFix.valueOf(columns[7])));
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException("Line " + number + ": " + e.getMessage(), e);
      }
    }
    return rows;
  }

  /** The line a field has in the rules file. */
  @Nonnull
  public static String format(@Nonnull final ReferenceField field) {
    return String.join(
        "\t",
        field.aspect(),
        field.path(),
        field.kind().name(),
        String.join(",", new TreeSet<>(field.holds())),
        field.shape().name(),
        field.lookup().name(),
        field.rule().name(),
        field.fix() == null ? NO_FIX : field.fix().name());
  }

  @Nonnull
  public List<ReferenceField> fields() {
    return fields;
  }

  /** The reference fields of one aspect, in path order; empty when it has none. */
  @Nonnull
  public List<ReferenceField> fieldsOf(@Nonnull final String aspect) {
    return byAspect.getOrDefault(aspect, List.of());
  }

  /**
   * The field at a schema path ({@code *} for array elements and map values). A path below a record
   * that contains itself resolves to the row where the scan stopped ({@code .../**}).
   */
  @Nonnull
  public Optional<ReferenceField> field(@Nonnull final String aspect, @Nonnull final String path) {
    final ReferenceField exact = byKey.get(key(aspect, path));
    if (exact != null) {
      return Optional.of(exact);
    }
    for (int end = path.lastIndexOf('/'); end >= 0; end = path.lastIndexOf('/', end - 1)) {
      final ReferenceField recursive =
          byKey.get(key(aspect, path.substring(0, end) + "/" + ReferenceFieldScanner.RECURSION));
      if (recursive != null) {
        return Optional.of(recursive);
      }
      if (end == 0) {
        break;
      }
    }
    return Optional.empty();
  }

  /** The rule for a field, or {@link ReferenceRule#UNCLASSIFIED} when it has none. */
  @Nonnull
  public ReferenceRule rule(@Nonnull final String aspect, @Nonnull final String path) {
    return field(aspect, path).map(ReferenceField::rule).orElse(ReferenceRule.UNCLASSIFIED);
  }

  @Nonnull
  private static String key(@Nonnull final String aspect, @Nonnull final String path) {
    return aspect + "\t" + path;
  }
}
