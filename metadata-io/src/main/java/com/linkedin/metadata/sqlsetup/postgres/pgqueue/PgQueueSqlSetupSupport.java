package com.linkedin.metadata.sqlsetup.postgres.pgqueue;

import com.linkedin.metadata.config.postgres.PgQueueResolvedTopicCatalogEntry;
import com.linkedin.metadata.config.postgres.PgQueueSetupOptions;
import com.linkedin.metadata.sqlsetup.postgres.migration.PostgresSqlUtils;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/** Shared pgQueue SqlSetup helpers used from datahub-upgrade orchestration. */
@Slf4j
public final class PgQueueSqlSetupSupport {

  /** The migration that empties the default partition. */
  private static final String RECOVERY_VERSION = "V003";

  private PgQueueSqlSetupSupport() {}

  public static void upsertTopicCatalog(
      @Nonnull Connection connection, @Nonnull PgQueueSetupOptions options) throws SQLException {
    if (options.getResolvedTopicCatalog().isEmpty()) {
      return;
    }
    String schema = options.getSchema();
    String tablePrefix = options.getTablePrefix();
    String qualified =
        PostgresSqlUtils.quotePgIdentifier(schema)
            + "."
            + PostgresSqlUtils.quotePgIdentifier(tablePrefix + "_topic");
    String qualifiedMessage =
        PostgresSqlUtils.quotePgIdentifier(schema)
            + "."
            + PostgresSqlUtils.quotePgIdentifier(tablePrefix + "_message");
    String qualifiedContentType =
        PostgresSqlUtils.quotePgIdentifier(schema)
            + "."
            + PostgresSqlUtils.quotePgIdentifier(tablePrefix + "_content_type");
    String sql =
        "INSERT INTO "
            + qualified
            + " AS ptopic (topic_name, partition_count, retention_max_age_seconds, "
            + "max_rows_per_topic, max_total_payload_bytes, default_content_type_id, aggressive_retention) "
            + "VALUES (?,?,?,?,?,(SELECT id FROM "
            + qualifiedContentType
            + " WHERE mime = ? LIMIT 1),?) ON CONFLICT (topic_name) DO UPDATE SET "
            + "partition_count = GREATEST(1, EXCLUDED.partition_count, ptopic.partition_count, "
            + "COALESCE((SELECT MAX(m.partition_id) FROM "
            + qualifiedMessage
            + " m WHERE m.topic_id = ptopic.id), -1) + 1), "
            + "retention_max_age_seconds = EXCLUDED.retention_max_age_seconds, "
            + "max_rows_per_topic = EXCLUDED.max_rows_per_topic, "
            + "max_total_payload_bytes = EXCLUDED.max_total_payload_bytes, "
            + "default_content_type_id = EXCLUDED.default_content_type_id, "
            + "aggressive_retention = EXCLUDED.aggressive_retention";
    for (PgQueueResolvedTopicCatalogEntry entry : options.getResolvedTopicCatalog()) {
      try (PreparedStatement ps = connection.prepareStatement(sql)) {
        ps.setString(1, entry.getTopicName());
        ps.setInt(2, entry.getPartitionCount());
        ps.setInt(3, entry.getRetentionMaxAgeSeconds());
        ps.setLong(4, entry.getMaxRowsPerTopic());
        ps.setLong(5, entry.getMaxTotalPayloadBytesPerTopic());
        ps.setString(6, options.getTopicDefaultContentTypeMime());
        ps.setBoolean(7, entry.isAggressiveRetention());
        ps.executeUpdate();
      }
      log.info(
          "pgQueue topic catalog upsert: {} -> retention_max_age_seconds={}",
          entry.getTopicName(),
          entry.getRetentionMaxAgeSeconds());
    }
  }

  @Nullable
  public static String resolvePgPartmanExtensionSchema(@Nonnull Connection connection)
      throws SQLException {
    try (Statement st = connection.createStatement();
        ResultSet rs =
            st.executeQuery(
                "SELECT n.nspname FROM pg_extension e "
                    + "JOIN pg_namespace n ON n.oid = e.extnamespace "
                    + "WHERE e.extname = 'pg_partman' LIMIT 1")) {
      if (!rs.next()) {
        return null;
      }
      return rs.getString(1);
    }
  }

  /**
   * Sets how long retention may go without a success before that is reported: two runs of the
   * built-in job plus some time for the run itself. The schedule of another scheduler is unknown,
   * but it must run before the partitions that are created ahead run out.
   */
  public static void updateOverdueAfter(
      @Nonnull Connection connection, @Nonnull PgQueueSetupOptions options) throws SQLException {
    String status =
        qualifiedTable(options.getSchema(), options.getTablePrefix() + "_maintenance_status");
    String partmanSchema = resolvePgPartmanExtensionSchema(connection);
    if (options.isMaintenanceCronEnabled()) {
      try (PreparedStatement ps =
          connection.prepareStatement(
              "UPDATE " + status + " SET overdue_after = make_interval(secs => ?)")) {
        ps.setInt(1, 2 * options.getMaintenanceIntervalSeconds() + 900);
        ps.executeUpdate();
      }
    } else if (partmanSchema != null) {
      try (PreparedStatement ps =
          connection.prepareStatement(
              "UPDATE "
                  + status
                  + " SET overdue_after = c.premake * c.partition_interval::interval FROM "
                  + qualifiedTable(partmanSchema, "part_config")
                  + " c WHERE c.parent_table = ?")) {
        ps.setString(1, options.getSchema() + "." + options.getTablePrefix() + "_message");
        ps.executeUpdate();
      }
    }
  }

  /**
   * Describes what an upgrade has to do with messages in the default partition, where they land
   * when partition maintenance fails. Moving them locks the queue, so operators should know
   * beforehand. Once the upgrade is done, only retention moves them.
   */
  @Nonnull
  public static List<String> describeDefaultPartition(
      @Nonnull Connection connection, @Nonnull String schema, @Nonnull String tablePrefix)
      throws SQLException {
    String qualified = qualifiedTable(schema, tablePrefix + "_message_default");
    try (Statement st = connection.createStatement()) {
      try (ResultSet rs =
          st.executeQuery(
              "SELECT 1 WHERE to_regclass('" + qualified.replace("'", "''") + "') IS NOT NULL")) {
        if (!rs.next()) {
          return List.of();
        }
      }
      long rows;
      String size;
      try (ResultSet rs =
          st.executeQuery(
              "SELECT count(*), pg_size_pretty(pg_total_relation_size('"
                  + qualified.replace("'", "''")
                  + "')) FROM "
                  + qualified)) {
        if (!rs.next()) {
          return List.of();
        }
        rows = rs.getLong(1);
        size = rs.getString(2);
      }
      if (rows == 0) {
        return List.of();
      }
      List<String> lines = new ArrayList<>();
      lines.add(
          "pgQueue: "
              + rows
              + " messages ("
              + size
              + ") are in the default partition"
              + (isApplied(connection, schema, tablePrefix, RECOVERY_VERSION)
                  ? ". The next runs of "
                      + tablePrefix
                      + "_apply_retention() move them to regular partitions; check that it is"
                      + " scheduled."
                  : " and will be moved to regular partitions. Producers and consumers wait until"
                      + " this is done."));
      try (ResultSet rs =
          st.executeQuery(
              "SELECT e.extversion FROM pg_extension e WHERE e.extname = 'pg_partman' AND NOT EXISTS ("
                  + "SELECT 1 FROM pg_proc p WHERE p.pronamespace = e.extnamespace"
                  + " AND p.proname = 'partition_data_time'"
                  + " AND 'p_override_system_value' = ANY (p.proargnames))")) {
        if (rs.next()) {
          lines.add(
              "pgQueue: pg_partman "
                  + rs.getString(1)
                  + " cannot move these messages, and partition maintenance fails until they are"
                  + " moved. Update pg_partman to 5.3 or later.");
        }
      }
      return lines;
    }
  }

  /**
   * Describes consumer groups whose offset is beyond the messages that exist (STUCK_AHEAD). The
   * setup keeps such offsets, and retention keeps consumed messages of these partitions, until an
   * operator has reset them.
   */
  @Nonnull
  public static List<String> describeOffsetsAheadOfLog(
      @Nonnull Connection connection, @Nonnull String schema, @Nonnull String tablePrefix)
      throws SQLException {
    String message = qualifiedTable(schema, tablePrefix + "_message");
    String sequence = qualifiedTable(schema, tablePrefix + "_message_sequence");
    List<String> lines = new ArrayList<>();
    try (Statement st = connection.createStatement()) {
      // Retention can delete all messages of a partition, so the stored sequence tells more
      boolean hasSequence;
      try (ResultSet rs =
          st.executeQuery(
              "SELECT to_regclass('" + sequence.replace("'", "''") + "') IS NOT NULL")) {
        hasSequence = rs.next() && rs.getBoolean(1);
      }
      try (ResultSet rs =
          st.executeQuery(
              "SELECT 1 WHERE to_regclass('" + message.replace("'", "''") + "') IS NOT NULL")) {
        if (!rs.next()) {
          return lines;
        }
      }
      try (ResultSet rs =
          st.executeQuery(
              "SELECT o.consumer_group, t.topic_name, o.partition_id, o.offset_value, m.newest FROM "
                  + qualifiedTable(schema, tablePrefix + "_consumer_offset")
                  + " o JOIN "
                  + qualifiedTable(schema, tablePrefix + "_topic")
                  + " t ON t.id = o.topic_id CROSS JOIN LATERAL (SELECT "
                  + (hasSequence
                      ? "last_seq AS newest FROM " + sequence
                      : "enqueue_seq AS newest FROM " + message)
                  + " WHERE topic_id = o.topic_id AND partition_id = o.partition_id"
                  + " ORDER BY 1 DESC LIMIT 1) m WHERE o.offset_value > m.newest"
                  + " ORDER BY 1, 2, 3")) {
        while (rs.next()) {
          lines.add(
              String.format(
                  "pgQueue: consumer group %s is STUCK_AHEAD on topic %s partition %d: its offset is"
                      + " %d, but the newest message is %d. It skips new messages until its offset is"
                      + " reset (see docs/pgqueue-design.md).",
                  rs.getString(1), rs.getString(2), rs.getInt(3), rs.getLong(4), rs.getLong(5)));
        }
      }
    }
    return lines;
  }

  private static boolean isApplied(
      Connection connection, String schema, String tablePrefix, String version)
      throws SQLException {
    String ledger = qualifiedTable(schema, tablePrefix + "_schema_migration");
    try (PreparedStatement exists = connection.prepareStatement("SELECT to_regclass(?)")) {
      exists.setString(1, ledger);
      try (ResultSet rs = exists.executeQuery()) {
        if (!rs.next() || rs.getString(1) == null) {
          return false;
        }
      }
    }
    try (PreparedStatement ps =
        connection.prepareStatement("SELECT 1 FROM " + ledger + " WHERE version = ?")) {
      ps.setString(1, version);
      try (ResultSet rs = ps.executeQuery()) {
        return rs.next();
      }
    }
  }

  private static String qualifiedTable(String schema, String table) {
    return PostgresSqlUtils.quotePgIdentifier(schema)
        + "."
        + PostgresSqlUtils.quotePgIdentifier(table);
  }

  @Nonnull
  public static String sanitizePartmanIntervalLiteral(@Nonnull String partmanPartitionInterval) {
    return partmanPartitionInterval.replace("'", "''");
  }

  @Nonnull
  public static String buildRetentionPartmanTail(
      @Nonnull String partmanExtensionSchema, @Nonnull String schema, @Nonnull String tablePrefix) {
    return "    PERFORM "
        + PostgresSqlUtils.quotePgIdentifier(partmanExtensionSchema)
        + ".run_maintenance('"
        + schema.replace("'", "''")
        + "."
        + tablePrefix
        + "_message');\n";
  }
}
