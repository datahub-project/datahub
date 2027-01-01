package com.linkedin.metadata.entity.ebean;

import io.ebean.Database;
import io.ebean.ExpressionList;
import io.ebean.SqlRow;
import io.ebean.annotation.Platform;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntSupplier;
import java.util.function.Supplier;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Finds the rows of one entity type in a table keyed by urn, by the urn prefix {@code
 * urn:li:<entityType>:}, without the entity registry.
 *
 * <p>The prefix is always matched by comparing the urn's first characters with it, not with {@code
 * LIKE}: MySQL serves {@code LIKE 'prefix%'} from an index range that, under its {@code PAD SPACE}
 * collations, starts above urns with a character below a space right after the prefix, so it misses
 * them. Where the urn column sorts by code point, a range condition is added so the index serves
 * the prefix. Elsewhere, such as PostgreSQL's usual {@code en_US.utf8}, which ignores punctuation
 * when it sorts, the urns of one type are not a contiguous range: {@code urn:li:t:x} sorts after
 * {@code urn:li:t;}. There the range would miss rows, so the prefix is only filtered, which reads
 * the whole table.
 */
@Slf4j
final class UrnPrefixScan {

  /** How a table's urn column sorts, as far as the prefix range is concerned. */
  enum UrnOrder {
    /** By code point: the range bounds hold, so an index can serve the prefix. */
    CODE_POINT,
    /** By a collation the range can't rely on: the prefix is only filtered. */
    OTHER,
    /** The table has no rows, so there is nothing to find. */
    NO_ROWS
  }

  /** How the urn column sorts, and the collation it reports, for the log. */
  record UrnCollation(@Nonnull UrnOrder order, @Nullable String collation) {}

  /** PostgreSQL collations that sort by code point, as {@code pg_collation_for} names them. */
  private static final Set<String> POSTGRES_CODE_POINT_COLLATIONS =
      Set.of("C", "POSIX", "ucs_basic", "pg_c_utf8");

  /** PostgreSQL libc locales that sort by code point. */
  private static final Set<String> POSTGRES_CODE_POINT_LIBC_LOCALES = Set.of("C", "POSIX");

  private UrnPrefixScan() {}

  @Nonnull
  static String prefix(@Nonnull final String entityType) {
    return "urn:li:" + entityType + ":";
  }

  /**
   * Adds the prefix condition on {@code urnColumn}. With {@code indexRange}, also the bounds {@code
   * urn:li:<entityType>} (inclusive) and {@code urn:li:<entityType>;} (exclusive): {@code ;}
   * follows {@code :} in code point order, so every urn of the type falls between them. The lower
   * bound leaves out the {@code :} so that MySQL's {@code PAD SPACE} collations, which compare a
   * shorter string as if padded with spaces, can't put a urn of the type below it.
   */
  @Nonnull
  static <T> ExpressionList<T> matching(
      @Nonnull final ExpressionList<T> where,
      @Nonnull final String urnColumn,
      @Nonnull final String entityType,
      final boolean indexRange) {
    final String prefix = prefix(entityType);
    // Not a LIKE, so no index range the database derives from it can miss a urn, and no wildcards.
    final ExpressionList<T> prefixed =
        where.raw("substring(" + urnColumn + ", 1, ?) = ?", prefix.length(), prefix);
    if (!indexRange) {
      return prefixed;
    }
    final String typeUrnStart = "urn:li:" + entityType;
    return prefixed.ge(urnColumn, typeUrnStart).lt(urnColumn, typeUrnStart + ";");
  }

  /**
   * As {@link #urnCollation}, and logs once per {@code warned} when the prefix can't use an index
   * range.
   *
   * @param table the table's name, for the log
   */
  @Nonnull
  static UrnOrder urnOrder(
      @Nonnull final Database server,
      @Nonnull final String table,
      @Nonnull final Supplier<String> qualifiedTable,
      @Nonnull final String urnColumn,
      @Nonnull final AtomicBoolean warned) {
    final UrnCollation collation = urnCollation(server, qualifiedTable, urnColumn);
    if (collation.order() == UrnOrder.OTHER && !warned.getAndSet(true)) {
      log.warn(
          "{}.{} sorts by collation {}, not by code point, so rows can't be found by urn prefix"
              + " through the index: each lookup filters the whole table",
          table,
          urnColumn,
          collation.collation());
    }
    return collation.order();
  }

  /**
   * What {@code count} counts when the urn column sorts in {@code order}: 0 when the table has no
   * rows, and empty when the prefix can't use an index range, so counting would read the whole
   * table.
   */
  @Nonnull
  static OptionalLong count(@Nonnull final UrnOrder order, @Nonnull final IntSupplier count) {
    if (order == UrnOrder.NO_ROWS) {
      return OptionalLong.of(0);
    }
    if (order != UrnOrder.CODE_POINT) {
      return OptionalLong.empty();
    }
    return OptionalLong.of(count.getAsInt());
  }

  /**
   * Looks up how {@code urnColumn} of the table sorts. Must run inside a routing scope of the
   * deployment's transaction factory, so it reads the same catalog as the queries that use it.
   *
   * @param qualifiedTable the table as {@link AspectTableResolver} names it, padded with spaces;
   *     called only where a query is needed, so not on H2
   */
  @Nonnull
  static UrnCollation urnCollation(
      @Nonnull final Database server,
      @Nonnull final Supplier<String> qualifiedTable,
      @Nonnull final String urnColumn) {
    final Platform platform = server.platform() == null ? null : server.platform().base();
    if (platform == Platform.H2) {
      // H2 compares strings as Java strings, which keeps the bounds; it backs tests only.
      return new UrnCollation(UrnOrder.CODE_POINT, null);
    }
    if (platform == Platform.MYSQL || platform == Platform.MARIADB) {
      final SqlRow row =
          server
              .sqlQuery(
                  "SELECT COLLATION("
                      + urnColumn
                      + ") AS collation_name FROM"
                      + qualifiedTable.get()
                      + "LIMIT 1")
              .findOne();
      if (row == null) {
        return new UrnCollation(UrnOrder.NO_ROWS, null);
      }
      final String collation = row.getString("collation_name");
      // A binary collation compares by code point; the others (_ci, _as_cs, ...) don't.
      final boolean codePoint =
          collation != null && (collation.endsWith("_bin") || "binary".equals(collation));
      return new UrnCollation(codePoint ? UrnOrder.CODE_POINT : UrnOrder.OTHER, collation);
    }
    if (platform == Platform.POSTGRES) {
      return postgresUrnCollation(server, qualifiedTable.get(), urnColumn);
    }
    return new UrnCollation(UrnOrder.OTHER, platform == null ? null : platform.name());
  }

  @Nonnull
  private static UrnCollation postgresUrnCollation(
      @Nonnull final Database server,
      @Nonnull final String qualifiedTable,
      @Nonnull final String urnColumn) {
    final SqlRow row =
        server
            .sqlQuery(
                "SELECT pg_collation_for("
                    + urnColumn
                    + ") AS collation_name FROM"
                    + qualifiedTable
                    + "LIMIT 1")
            .findOne();
    if (row == null) {
      return new UrnCollation(UrnOrder.NO_ROWS, null);
    }
    final String collation = unquote(row.getString("collation_name"));
    if (!"default".equals(collation)) {
      return new UrnCollation(
          POSTGRES_CODE_POINT_COLLATIONS.contains(collation) ? UrnOrder.CODE_POINT : UrnOrder.OTHER,
          collation);
    }
    // The column uses the database's collation. to_jsonb reads datlocprovider where it exists
    // (PostgreSQL 15 and later) without failing on older versions, which only have libc.
    final SqlRow database =
        server
            .sqlQuery(
                "SELECT d.datcollate AS libc_locale, to_jsonb(d) ->> 'datlocprovider' AS provider"
                    + " FROM pg_database d WHERE d.datname = current_database()")
            .findOne();
    if (database == null) {
      return new UrnCollation(UrnOrder.OTHER, collation);
    }
    final String provider = database.getString("provider");
    final String libcLocale = database.getString("libc_locale");
    final boolean codePoint;
    if (provider == null || "c".equals(provider)) {
      codePoint = libcLocale != null && POSTGRES_CODE_POINT_LIBC_LOCALES.contains(libcLocale);
    } else {
      // The builtin provider ('b') only sorts by code point; ICU ('i') sorts by its locale.
      codePoint = "b".equals(provider);
    }
    return new UrnCollation(
        codePoint ? UrnOrder.CODE_POINT : UrnOrder.OTHER,
        "default (provider " + (provider == null ? "c" : provider) + ", " + libcLocale + ")");
  }

  /**
   * {@code pg_collation_for} quotes a name when it must and qualifies it with its schema when that
   * is not on the search path: {@code "C"}, {@code pg_catalog."C"}. A name with a dot of its own
   * comes back as something that matches none of the code point collations, which is safe.
   */
  @Nonnull
  private static String unquote(@Nullable final String collation) {
    if (collation == null) {
      return "";
    }
    return collation.substring(collation.lastIndexOf('.') + 1).replace("\"", "").trim();
  }
}
