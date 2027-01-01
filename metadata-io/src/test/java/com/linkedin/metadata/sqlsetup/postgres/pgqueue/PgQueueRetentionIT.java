package com.linkedin.metadata.sqlsetup.postgres.pgqueue;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.PostgresTestUtils;
import com.linkedin.metadata.config.postgres.PgQueueSetupOptions;
import com.linkedin.metadata.config.postgres.PostgresSqlSetupProperties;
import com.linkedin.metadata.queue.MetadataQueueStore;
import com.linkedin.metadata.queue.PriorityBandConfig;
import com.linkedin.metadata.queue.QueueMessageHandle;
import com.linkedin.metadata.queue.QueueReceivedMessage;
import com.linkedin.metadata.queue.QueueTableNames;
import com.linkedin.metadata.queue.QueueTopicDefaults;
import com.linkedin.metadata.queue.postgres.EbeanPostgresMetadataQueueStore;
import com.linkedin.metadata.sqlsetup.postgres.migration.PostgresSqlMigrationRunner;
import com.linkedin.metadata.sqlsetup.postgres.migration.PostgresSqlUtils;
import io.ebean.Database;
import io.ebean.DatabaseFactory;
import io.ebean.config.DatabaseConfig;
import io.ebean.datasource.DataSourceConfig;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Retention and partition maintenance against real PostgreSQL + pg_partman, using the shipped
 * migrations and the real queue store.
 *
 * <p>Every test gets its own database: pg_partman's maintenance lock is per database, and a
 * concurrent run elsewhere would make {@code run_maintenance} return without doing anything.
 */
public class PgQueueRetentionIT {

  private static final String GROUP = "test-group";
  private static final String TOPIC = "TestTopic_v1";
  private static final String KEY = "urn:li:test:1";
  private static final String MESSAGE = "queue.metadata_queue_message";
  private static final String LEASE = MESSAGE + "_group_lease";
  private static final String FK = "metadata_queue_message_group_lease_msg_fk";

  /** One queue partition, so sequences are easy to follow; consumed messages are purged. */
  private static final QueueTopicDefaults DEFAULTS =
      new QueueTopicDefaults(1, 604800, 0L, 0L, true, null);

  private PostgreSQLContainer<?> postgres;
  private Database database;
  private MetadataQueueStore store;
  private long topicId;
  private ExecutorService executor;

  @BeforeMethod
  public void setUp() throws Exception {
    executor = Executors.newFixedThreadPool(8);
    postgres = PostgresTestUtils.startPostgres();
    String databaseName = "pgqueue_" + UUID.randomUUID().toString().replace("-", "");
    try (Connection connection = postgres.createConnection("");
        Statement statement = connection.createStatement()) {
      statement.execute("CREATE DATABASE " + databaseName);
    }

    DataSourceConfig dataSource = new DataSourceConfig();
    dataSource.setUrl(
        postgres.getJdbcUrl().replace("/" + postgres.getDatabaseName(), "/" + databaseName));
    dataSource.setUsername(postgres.getUsername());
    dataSource.setPassword(postgres.getPassword());
    dataSource.setDriver("org.postgresql.Driver");
    DatabaseConfig config = new DatabaseConfig();
    config.setName(databaseName);
    config.setDataSourceConfig(dataSource);
    config.setDefaultServer(false);
    config.addPackage("com.linkedin.metadata.queue.ebean");
    database = DatabaseFactory.create(config);

    execute("CREATE EXTENSION pg_partman");
    migrate();
    store =
        new EbeanPostgresMetadataQueueStore(
            database,
            new QueueTableNames("queue", "metadata_queue"),
            PriorityBandConfig.parse(new ObjectMapper(), "[{\"range\":[0,9],\"weight\":100}]"));
    topicId = store.ensureTopic(TOPIC, DEFAULTS);
    store.registerConsumer(GROUP, topicId);
  }

  @AfterMethod(alwaysRun = true)
  public void tearDown() throws Exception {
    executor.shutdownNow();
    executor.awaitTermination(10, TimeUnit.SECONDS);
    EbeanTestUtils.shutdownDatabase(database);
  }

  @Test
  public void expiredEmptyPartitionIsDroppedAndRowDeletesAreKept() throws Exception {
    enqueue(10);
    assertEquals(consume(), sequence(1, 10));
    setPartitionRetention("2 days");

    store.applyRetention();

    assertFalse(partitionDays().contains(-4L));
    assertEquals(count(MESSAGE), 1L, "only the newest message stays");
  }

  @Test
  public void expiredPartitionWithMessagesAndLeasesIsDropped() throws Exception {
    insertMessages(-4, 1, 10);
    assertEquals(consume(), sequence(1, 10));
    enqueue(10);
    assertEquals(consume(), sequence(11, 20));
    setPartitionRetention("2 days");

    store.applyRetention();

    assertFalse(partitionDays().contains(-4L));
    assertEquals(count(MESSAGE), 1L, "only the newest message stays");
  }

  @Test
  public void premadePartitionsAreCreatedWhenAPartitionExpires() throws Exception {
    replacePartitions(-4, 0);
    enqueue(1);
    setPartitionRetention("2 days");

    store.applyRetention();

    assertTrue(partitionDays().containsAll(List.of(1L, 2L, 3L, 4L)), "" + partitionDays());
  }

  @Test
  public void failingPartitionMaintenanceKeepsRowDeletes() throws Exception {
    enqueue(10);
    consume();
    setPartitionRetention("2 days");
    execute("CREATE VIEW public.blocks_drop AS SELECT id FROM " + partition(-4));

    store.applyRetention();

    assertTrue(partitionDays().contains(-4L));
    assertEquals(count(MESSAGE), 1L);
  }

  /** An install whose maintenance failed until premade partitions ran out. */
  @Test
  public void upgradeRecoversRowsFromDefaultPartition() throws Exception {
    makeLikeFirstRelease();
    replacePartitions(-20, -7);
    for (int day = -16; day <= 0; day++) {
      insertMessages(day, (day + 16) * 10 + 1, 10);
    }
    List<QueueMessageHandle> consumedBefore =
        receive(165).stream().map(QueueReceivedMessage::handle).toList();
    assertEquals(consumedBefore.size(), 165);
    commit(consumedBefore);
    assertEquals(count(MESSAGE + "_default"), 70L);
    List<String> before = messageAndLeaseKeys();

    migrate();

    assertEquals(count(MESSAGE + "_default"), 0L);
    assertEquals(messageAndLeaseKeys(), before, "messages and leases must be unchanged");

    store.applyRetention();

    assertTrue(partitionDays().containsAll(List.of(0L, 1L, 2L, 3L, 4L)), "" + partitionDays());
    assertFalse(partitionDays().contains(-20L));
    enqueue(5);
    assertEquals(consume(), sequence(166, 175), "no message skipped or delivered twice");
  }

  /** Maintenance did not run for longer than the premade partitions, e.g. a paused scheduler. */
  @Test
  public void retentionRecoversDefaultPartitionAfterAGap() throws Exception {
    replacePartitions(-8, -2);
    enqueue(3);
    assertEquals(count(MESSAGE + "_default"), 3L);

    store.applyRetention();

    assertEquals(count(MESSAGE + "_default"), 0L);
    assertTrue(partitionDays().containsAll(List.of(0L, 1L, 2L, 3L, 4L)), "" + partitionDays());
    assertEquals(consume(), sequence(1, 3));
  }

  @Test
  public void partitionsStayAheadOfTodayWithoutTraffic() throws Exception {
    replacePartitions(-8, -2);

    store.applyRetention();

    assertTrue(partitionDays().containsAll(List.of(0L, 1L, 2L, 3L, 4L)), "" + partitionDays());
  }

  @Test
  public void failingDefaultPartitionRecoveryDoesNotBlockTheUpgrade() throws Exception {
    makeLikeFirstRelease();
    replacePartitions(-8, -2);
    enqueue(3);
    execute("CREATE VIEW public.v AS SELECT 1");
    execute(
        "ALTER FUNCTION partition_data_time(text, int, interval, numeric, text, boolean, text,"
            + " text[], boolean, boolean) RENAME TO partition_data_time_missing");

    migrate();

    assertEquals(count("pg_constraint WHERE conname = '" + FK + "'"), 0L);
    assertEquals(count(MESSAGE), 3L);
    store.applyRetention();
    assertEquals(consume(), sequence(1, 3));
  }

  @Test
  public void quietTopicKeepsItsSequenceWhenItsPartitionIsDropped() throws Exception {
    insertMessages(-4, 1, 10);
    assertEquals(consume(), sequence(1, 10));
    setPartitionRetention("2 days");

    store.applyRetention();

    assertEquals(count(MESSAGE), 0L);
    assertTrue(store.detectOffsetAheadOfLog(GROUP, topicId, 1).isEmpty(), "idle, not stuck");

    enqueue(5);
    assertEquals(consume(), sequence(11, 15));
    assertEquals(consume(), List.of(), "nothing is delivered twice");
    assertEquals(store.getCommittedOffset(GROUP, topicId, 0), 15L);
  }

  @Test
  public void sequenceContinuesAfterTheFurthestGroup() throws Exception {
    insertMessages(-4, 1, 10);
    assertEquals(consume(), sequence(1, 10));
    String slowGroup = "slow-group";
    List<QueueMessageHandle> slow =
        store
            .receiveBatchForGroup(slowGroup, topicId, List.of(0), "slow", Duration.ofMinutes(1), 4)
            .stream()
            .map(QueueReceivedMessage::handle)
            .toList();
    store.commitForGroup(slowGroup, slow, true);
    setPartitionRetention("2 days");

    store.applyRetention();
    enqueue(2);

    assertEquals(consume(), sequence(11, 12));
    assertEquals(
        store
            .receiveBatchForGroup(slowGroup, topicId, List.of(0), "slow", Duration.ofMinutes(1), 10)
            .stream()
            .map(m -> m.handle().enqueueSeq())
            .toList(),
        sequence(11, 12));
  }

  @Test
  public void concurrentProducersGetContiguousSequencesAfterADrop() throws Exception {
    insertMessages(-4, 1, 10);
    consume();
    setPartitionRetention("2 days");
    store.applyRetention();

    List<Future<?>> producers = new ArrayList<>();
    for (int i = 0; i < 8; i++) {
      producers.add(executor.submit(() -> enqueue(25)));
    }
    for (Future<?> producer : producers) {
      producer.get(1, TimeUnit.MINUTES);
    }

    assertEquals(consume(), sequence(11, 210));
  }

  @Test
  public void leasesOfMissingMessagesAreDeletedAndOthersKept() throws Exception {
    insertMessages(-4, 1, 10);
    consume();
    enqueue(10);
    consume();
    enqueue(3);
    List<QueueReceivedMessage> inFlight = receive(3);
    setPartitionRetention("2 days");

    store.applyRetention();
    // Leases of the partition dropped by the first run
    store.applyRetention();

    assertEquals(count(MESSAGE), 3L);
    assertEquals(count(LEASE), 3L);
    assertEquals(
        store.extendVisibilityForGroup(
            GROUP,
            inFlight.stream().map(QueueReceivedMessage::handle).toList(),
            "owner",
            Duration.ofMinutes(5)),
        3,
        "leases of messages in flight are kept");
  }

  /** Adds and drops a partition on every run, which takes the strongest locks, under load. */
  @Test
  public void retentionRunsWhileProducersAndConsumersAreBusy() throws Exception {
    setPartitionRetention("2 days");
    int messages = 1500;
    List<Future<?>> producers = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      producers.add(
          executor.submit(
              () -> {
                for (int n = 0; n < messages / 3; n++) {
                  enqueue(1);
                }
              }));
    }
    List<Long> consumed = new ArrayList<>();
    Future<?> consumer =
        executor.submit(
            () -> {
              long deadline = System.nanoTime() + Duration.ofMinutes(1).toNanos();
              while (consumed.size() < messages && System.nanoTime() < deadline) {
                consumed.addAll(consumeBatch());
              }
            });

    int runs = 0;
    while (!consumer.isDone()) {
      execute(
          "SELECT queue.metadata_queue_lock_for_maintenance(120); DROP TABLE IF EXISTS "
              + partition(4)
              + "; SELECT create_partition_time('"
              + MESSAGE
              + "', ARRAY[(current_date - 6)::timestamptz])");
      store.applyRetention();
      assertFalse(partitionDays().contains(-6L));
      assertTrue(partitionDays().contains(4L));
      runs++;
    }
    for (Future<?> producer : producers) {
      producer.get(1, TimeUnit.MINUTES);
    }
    consumer.get(1, TimeUnit.MINUTES);

    assertTrue(runs > 1);
    assertEquals(consumed, sequence(1, messages), "in order, none skipped or delivered twice");
  }

  private void migrate() throws Exception {
    PostgresSqlSetupProperties properties = new PostgresSqlSetupProperties();
    properties.getPgQueue().setEnabled(true);
    properties.getPgQueue().setSchema("queue");
    properties.getPgQueue().setTablePrefix("metadata_queue");
    properties.getPgQueue().getRetention().setPartmanPartitionInterval("1 day");
    properties.getPgQueue().getRetention().setPartmanPremake(4);
    PgQueueSetupOptions options = properties.buildPgQueueOptions();
    try (Connection connection = database.dataSource().getConnection()) {
      connection.setAutoCommit(true);
      PostgresSqlMigrationRunner.migrate(
          connection,
          PgQueueSqlMigrationModules.from(
              options,
              PgQueueSqlMigrationTokens.builder()
                  .quotedSchema(PostgresSqlUtils.quotePgIdentifier("queue"))
                  .tablePrefix("metadata_queue")
                  // Small, so that deletes need several batches
                  .batchDeleteLimit("7")
                  .partmanParentQualified(MESSAGE)
                  .partmanInterval("1 day")
                  .partmanPremake("4")
                  .retentionPartmanTail(
                      PgQueueSqlSetupSupport.buildRetentionPartmanTail(
                          "public", "queue", "metadata_queue"))
                  .build()));
    }
    setPartitionRetention("9 days");
  }

  private void setPartitionRetention(String retention) throws Exception {
    execute(
        PgQueueSqlSetupSupport.partmanRetentionUpdateSql(
            "public", "queue", retention, "metadata_queue"));
  }

  /** Undoes what changed since the first release, so that the next migrate() is an upgrade. */
  private void makeLikeFirstRelease() throws Exception {
    execute("ALTER TABLE " + LEASE + " DROP CONSTRAINT IF EXISTS " + FK);
    execute(
        "ALTER TABLE "
            + LEASE
            + " ADD CONSTRAINT "
            + FK
            + " FOREIGN KEY (message_id, message_enqueued_at) REFERENCES "
            + MESSAGE
            + " (id, enqueued_at) ON DELETE CASCADE");
    String ledger = "queue.metadata_queue_schema_migration";
    execute("DELETE FROM " + ledger + " WHERE version = 'V002'");
    for (String script :
        List.of("2 WHERE version LIKE 'R%main%'", "3 WHERE version LIKE 'R%part%'")) {
      execute("UPDATE " + ledger + " SET checksum = 'old', version_rank = " + script);
    }
    execute("UPDATE part_config SET infinite_time_partitions = false");
  }

  /** Makes the partitions exactly one per day from {@code first} to {@code last}, from today. */
  private void replacePartitions(int first, int last) throws Exception {
    for (long day : partitionDays()) {
      // DETACH first: the foreign key of the first release also blocks a plain DROP
      execute("ALTER TABLE " + MESSAGE + " DETACH PARTITION " + partition(day));
      execute("DROP TABLE " + partition(day));
    }
    execute(
        "SELECT create_partition_time('"
            + MESSAGE
            + "', ARRAY(SELECT (current_date + d)::timestamptz FROM generate_series("
            + first
            + ","
            + last
            + ") d))");
  }

  private String partition(long day) throws Exception {
    return MESSAGE
        + "_p"
        + queryStrings("SELECT to_char(current_date + " + day + ", 'YYYYMMDD')").get(0);
  }

  private List<Long> partitionDays() throws Exception {
    return queryStrings(
            "SELECT to_date(right(c.relname, 8), 'YYYYMMDD') - current_date FROM pg_inherits i"
                + " JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent = '"
                + MESSAGE
                + "'::regclass AND c.relname NOT LIKE '%default' ORDER BY 1")
        .stream()
        .map(Long::valueOf)
        .toList();
  }

  private void insertMessages(int day, int firstSequence, int count) throws Exception {
    execute(
        "INSERT INTO "
            + MESSAGE
            + " (topic_id, partition_id, routing_key, enqueue_seq, payload, enqueued_at) SELECT "
            + topicId
            + ", 0, 'k', n, 'x', CASE WHEN "
            + day
            + " = 0 THEN now() ELSE current_date + "
            + day
            + " + interval '12 hours' END FROM generate_series("
            + firstSequence
            + ","
            + (firstSequence + count - 1)
            + ") n");
  }

  private void enqueue(int count) {
    for (int i = 0; i < count; i++) {
      store.enqueue(TOPIC, KEY, DEFAULTS, 5, new byte[] {1}, Optional.empty(), List.of());
    }
  }

  private List<QueueReceivedMessage> receive(int limit) {
    return store.receiveBatchForGroup(
        GROUP, topicId, List.of(0), "owner", Duration.ofMinutes(5), limit);
  }

  private List<Long> consumeBatch() {
    List<QueueMessageHandle> handles =
        receive(50).stream().map(QueueReceivedMessage::handle).toList();
    commit(handles);
    return handles.stream().map(QueueMessageHandle::enqueueSeq).toList();
  }

  private List<Long> consume() {
    List<Long> consumed = new ArrayList<>();
    List<Long> batch = consumeBatch();
    while (!batch.isEmpty()) {
      consumed.addAll(batch);
      batch = consumeBatch();
    }
    return consumed;
  }

  private void commit(List<QueueMessageHandle> handles) {
    store.commitForGroup(GROUP, handles, true);
  }

  private List<String> messageAndLeaseKeys() throws Exception {
    return queryStrings(
        "SELECT concat_ws('/', m.id, m.enqueue_seq, m.enqueued_at, l.id, l.lock_owner) FROM "
            + MESSAGE
            + " m LEFT JOIN "
            + LEASE
            + " l ON l.message_id = m.id AND l.message_enqueued_at = m.enqueued_at ORDER BY m.id");
  }

  private static List<Long> sequence(long first, long last) {
    return LongStream.rangeClosed(first, last).boxed().toList();
  }

  private long count(String from) throws Exception {
    return Long.parseLong(queryStrings("SELECT count(*) FROM " + from).get(0));
  }

  private List<String> queryStrings(String sql) throws Exception {
    try (Connection connection = database.dataSource().getConnection();
        Statement statement = connection.createStatement();
        ResultSet rs = statement.executeQuery(sql)) {
      List<String> values = new ArrayList<>();
      while (rs.next()) {
        values.add(rs.getString(1));
      }
      connection.commit();
      return values;
    }
  }

  private void execute(String sql) throws Exception {
    try (Connection connection = database.dataSource().getConnection();
        Statement statement = connection.createStatement()) {
      statement.execute(sql);
      connection.commit();
    }
  }
}
