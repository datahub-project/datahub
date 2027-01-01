package com.linkedin.metadata.sqlsetup.postgres.pgqueue;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNull;
import static org.testng.Assert.assertTrue;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.linkedin.metadata.EbeanTestUtils;
import com.linkedin.metadata.PostgresTestUtils;
import com.linkedin.metadata.config.postgres.PgQueueSetupOptions;
import com.linkedin.metadata.config.postgres.PostgresSqlSetupProperties;
import com.linkedin.metadata.queue.ConsumerOffsetResetSpec;
import com.linkedin.metadata.queue.MetadataQueueStore;
import com.linkedin.metadata.queue.PartitionMaintenanceFailure;
import com.linkedin.metadata.queue.PgQueueMaintenanceMonitor;
import com.linkedin.metadata.queue.PriorityBandConfig;
import com.linkedin.metadata.queue.QueueMessageHandle;
import com.linkedin.metadata.queue.QueueReceivedMessage;
import com.linkedin.metadata.queue.QueueTableNames;
import com.linkedin.metadata.queue.QueueTopicDefaults;
import com.linkedin.metadata.queue.postgres.EbeanPostgresMetadataQueueStore;
import com.linkedin.metadata.sqlsetup.postgres.migration.PostgresSqlMigrationRunner;
import com.linkedin.metadata.sqlsetup.postgres.migration.PostgresSqlUtils;
import com.linkedin.metadata.sqlsetup.postgres.migration.SqlMigrationModule;
import com.linkedin.metadata.sqlsetup.postgres.migration.SqlMigrationModule.MigrationHook;
import io.ebean.Database;
import io.ebean.DatabaseFactory;
import io.ebean.config.DatabaseConfig;
import io.ebean.datasource.DataSourceConfig;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import javax.annotation.Nullable;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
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
  private String databaseName;
  private int cronIntervalSeconds;
  private Database database;
  private MetadataQueueStore store;
  private long topicId;
  private ExecutorService executor;

  @BeforeMethod
  public void setUp() throws Exception {
    cronIntervalSeconds = 0;
    executor = Executors.newFixedThreadPool(8);
    postgres = PostgresTestUtils.startPostgres();
    databaseName = "pgqueue_" + UUID.randomUUID().toString().replace("-", "");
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
    try (Connection connection = postgres.createConnection("");
        Statement statement = connection.createStatement()) {
      statement.execute("DROP DATABASE " + databaseName + " WITH (FORCE)");
    }
  }

  @Test
  public void expiredEmptyPartitionIsDroppedAndRowDeletesAreKept() throws Exception {
    enqueue(10);
    assertEquals(consume(), sequence(1, 10));
    expirePartitionsAfterThreeDays();

    store.applyRetention();

    assertFalse(partitionDays().contains(-4L));
    assertEquals(count(MESSAGE), 1L, "only the newest message stays");
  }

  @Test
  public void expiredPartitionWithMessagesAndLeasesIsDropped() throws Exception {
    // More than the row deletes get through in one run
    insertMessages(-4, 1, 400);
    assertEquals(consume(), sequence(1, 400));
    enqueue(10);
    assertEquals(consume(), sequence(401, 410));
    expirePartitionsAfterThreeDays();

    store.applyRetention();

    assertFalse(partitionDays().contains(-4L));
    assertEquals(count(MESSAGE), 1L, "only the newest message stays");
  }

  @Test
  public void premadePartitionsAreCreatedWhenAPartitionExpires() throws Exception {
    replacePartitions(-4, 0);
    enqueue(1);
    expirePartitionsAfterThreeDays();

    store.applyRetention();

    assertTrue(partitionDays().containsAll(List.of(1L, 2L, 3L, 4L)), "" + partitionDays());
  }

  @Test
  public void failingPartitionMaintenanceKeepsRowDeletes() throws Exception {
    enqueue(10);
    consume();
    expirePartitionsAfterThreeDays();
    execute("CREATE VIEW public.blocks_drop AS SELECT id FROM " + partition(-4));

    store.applyRetention();

    assertTrue(partitionDays().contains(-4L));
    assertEquals(count(MESSAGE), 1L);
    PartitionMaintenanceFailure failure = store.partitionMaintenanceFailure().orElseThrow();
    assertEquals(failure.consecutiveFailures(), 1);
    assertEquals(failure.sqlState(), "P0001", "pg_partman raises its own error");
    assertTrue(failure.message().contains("other objects depend on it"), failure.message());
    assertEquals(PgQueueMaintenanceMonitor.getInstance().lastFailure(), Optional.of(failure));

    execute("DROP VIEW public.blocks_drop");
    store.applyRetention();

    assertFalse(partitionDays().contains(-4L));
    assertTrue(store.partitionMaintenanceFailure().isEmpty());
    assertTrue(PgQueueMaintenanceMonitor.getInstance().lastFailure().isEmpty());
  }

  /** An install whose maintenance failed until premade partitions ran out. */
  @Test
  public void upgradeRecoversRowsFromDefaultPartition() throws Exception {
    replacePartitions(-20, -7);
    for (int day = -16; day <= 0; day++) {
      insertMessages(day, (day + 16) * 10 + 1, 10);
    }
    List<QueueMessageHandle> consumedBefore =
        receive(165).stream().map(QueueReceivedMessage::handle).toList();
    assertEquals(consumedBefore.size(), 165);
    commit(consumedBefore);
    makeLikeFirstRelease();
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
    try (Connection connection = database.dataSource().getConnection()) {
      String line =
          PgQueueSqlSetupSupport.describeDefaultPartition(connection, "queue", "metadata_queue")
              .get(0);
      assertTrue(line.contains("apply_retention() move them"), line);
      connection.commit();
    }

    store.applyRetention();

    assertEquals(count(MESSAGE + "_default"), 0L);
    assertTrue(partitionDays().containsAll(List.of(0L, 1L, 2L, 3L, 4L)), "" + partitionDays());
    assertEquals(consume(), sequence(1, 3));
  }

  /** Each run locks the queue only for a few partition intervals. */
  @Test
  public void largeDefaultPartitionIsMovedInSeveralRuns() throws Exception {
    replacePartitions(-12, -9);
    for (int day = -7; day <= 0; day++) {
      insertMessages(day, day + 8, 1);
    }
    String status = "queue.metadata_queue_maintenance_status";

    execute("SELECT queue.metadata_queue_drain_default_partition(1)");
    assertEquals(count(MESSAGE + "_default"), 7L);

    for (long left : List.of(4L, 1L, 0L)) {
      // Enqueueing sets the default again
      setTopicRetention(Duration.ofDays(30));
      execute("UPDATE " + status + " SET last_success_at = NULL");
      store.applyRetention();
      assertEquals(count(MESSAGE + "_default"), left);
      assertMaintainedWithoutSkips();
      assertTrue(partitionDays().containsAll(List.of(0L, 1L, 2L, 3L, 4L)), "" + partitionDays());

      // So messages that arrive meanwhile do not add to what is left, now or in the next days
      enqueue(1);
      insertMessages(3, store.partitionMaxEnqueueSeqs(topicId, 1).get(0).intValue() + 1, 1);
      assertEquals(count(MESSAGE + "_default"), left);
    }
    assertEquals(consume(), sequence(1, 14));
  }

  /** Waiting for the lock would stop all producers and consumers. */
  @Test
  public void retentionDoesNotLockTheQueueWithoutPartitionWork() throws Exception {
    enqueue(1);
    try (Connection reader = database.dataSource().getConnection();
        Statement statement = reader.createStatement()) {
      statement.execute("SELECT 1 FROM " + MESSAGE);

      store.applyRetention();

      reader.commit();
    }
    assertMaintainedWithoutSkips();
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
    execute(
        "ALTER FUNCTION partition_data_time(text, int, interval, numeric, text, boolean, text,"
            + " text[], boolean, boolean) RENAME TO partition_data_time_missing");

    // Not the one of pg_partman
    execute(
        "CREATE FUNCTION queue.partition_data_time(p_override_system_value boolean)"
            + " RETURNS int LANGUAGE sql AS 'SELECT 1'");

    try (Connection connection = database.dataSource().getConnection()) {
      assertEquals(
          PgQueueSqlSetupSupport.describeDefaultPartition(connection, "queue", "metadata_queue")
              .size(),
          2,
          "announces the move and the missing pg_partman feature");
      connection.commit();
    }

    Logger logger = (Logger) LoggerFactory.getLogger(PostgresSqlUtils.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    try {
      migrate();
    } finally {
      logger.detachAppender(appender);
    }

    assertTrue(
        appender.list.stream()
            .anyMatch(
                event ->
                    event.getLevel() == Level.WARN
                        && event.getFormattedMessage().contains("default partition")),
        "the setup log shows warnings of the migrations");
    assertEquals(count("pg_constraint WHERE conname = '" + FK + "'"), 0L);
    assertEquals(count(MESSAGE), 3L);
    assertTrue(store.partitionMaintenanceFailure().isPresent());
    store.applyRetention();
    assertEquals(consume(), sequence(1, 3));
  }

  @Test
  public void quietTopicKeepsItsSequenceWhenItsPartitionIsDropped() throws Exception {
    insertMessages(-4, 1, 10);
    assertEquals(consume(), sequence(1, 10));
    expirePartitionsAfterThreeDays();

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
    consumeAs("slow", 4);
    expirePartitionsAfterThreeDays();

    store.applyRetention();
    enqueue(2);

    assertEquals(consume(), sequence(11, 12));
    assertEquals(consumeAs("slow", 10), sequence(11, 12));
  }

  @Test
  public void concurrentProducersGetContiguousSequencesAfterADrop() throws Exception {
    insertMessages(-4, 1, 10);
    consume();
    expirePartitionsAfterThreeDays();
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
    expirePartitionsAfterThreeDays();

    store.applyRetention();
    // Leases of the messages deleted by the first run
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

  /** A consumer may already have read a message that a running retention deletes. */
  @Test
  public void consumerCanLeaseAMessageWhileRetentionDeletesIt() throws Exception {
    insertMessages(-4, 1, 3);
    assertEquals(receive(3).size(), 3);
    expirePartitionsAfterThreeDays();

    try (Connection consumer = database.dataSource().getConnection();
        Statement statement = consumer.createStatement()) {
      statement.execute("SELECT 1 FROM " + MESSAGE);
      Future<?> retention = executor.submit(() -> store.applyRetention());
      awaitBlockedSession();

      assertEquals(
          statement.executeUpdate("UPDATE " + LEASE + " SET lock_owner = 'other'"),
          3,
          "the consumer waited for retention, which waits for the consumer");

      consumer.commit();
      retention.get(30, TimeUnit.SECONDS);
    }
    assertMaintainedWithoutSkips();
    assertEquals(
        queryStrings("SELECT to_regclass('" + partition(-4) + "') IS NULL"),
        List.of("t"),
        "the first run dropped the partition");
    store.applyRetention();
    assertEquals(count(LEASE), count(MESSAGE));
  }

  /**
   * A consumer acks messages that are already gone, one before and one after retention has looked
   * at the leases. The second ack may wait for retention, but they must not deadlock.
   */
  @Test
  public void lateAcksDoNotDeadlockWithRetention() throws Exception {
    insertMessages(-4, 1, 2);
    List<QueueReceivedMessage> late = receive(2);
    expirePartitionsAfterThreeDays();
    store.applyRetention();
    assertEquals(count(MESSAGE), 0L);
    assertEquals(count(LEASE), 2L);
    insertMessages(-5, 3, 1);

    try (Connection reader = database.dataSource().getConnection();
        Connection consumer = database.dataSource().getConnection();
        Statement read = reader.createStatement();
        Statement ack = consumer.createStatement()) {
      // Holds retention between the lease cleanup and partition maintenance
      read.execute("SELECT 1 FROM " + MESSAGE);
      ack.execute(ackSql(late.get(1)));
      Future<?> retention = executor.submit(() -> store.applyRetention());
      awaitBlockedSession();
      Future<Boolean> secondAck = executor.submit(() -> ack.execute(ackSql(late.get(0))));
      awaitBlockedSessions(2);
      reader.commit();

      retention.get(30, TimeUnit.SECONDS);
      secondAck.get(30, TimeUnit.SECONDS);
      consumer.commit();
    }

    assertEquals(
        count(MESSAGE), 0L, "the expired message is gone, also from the default partition");
    assertMaintainedWithoutSkips();
    assertEquals(
        queryStrings("SELECT to_regclass('" + partition(-5) + "') IS NULL"),
        List.of("t"),
        "partition maintenance did not give way");
    store.applyRetention();
    assertEquals(count(LEASE), 0L, "the next run deletes the leases that were in use");
  }

  private static String ackSql(QueueReceivedMessage message) {
    return "INSERT INTO "
        + LEASE
        + " (message_id, message_enqueued_at, consumer_group, lock_owner, locked_until) VALUES ("
        + message.handle().id()
        + ", '"
        + message.handle().enqueuedAt()
        + "', '"
        + GROUP
        + "', '__acked__', 'infinity') ON CONFLICT (message_id, message_enqueued_at,"
        + " consumer_group) DO UPDATE SET lock_owner = EXCLUDED.lock_owner";
  }

  private void assertMaintainedWithoutSkips() throws Exception {
    assertEquals(
        count(
            "queue.metadata_queue_maintenance_status WHERE last_success_at IS NOT NULL"
                + " AND last_skip_at IS NULL AND last_failure_at IS NULL"),
        1L,
        "partition maintenance ran, without skips or failures");
  }

  /** Adds and drops a partition on every run, which takes the strongest locks, under load. */
  @Test
  public void retentionRunsWhileProducersAndConsumersAreBusy() throws Exception {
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
      // pg_partman only adds partitions after the last one, and day 5 exists in the afternoon
      execute(
          "SELECT queue.metadata_queue_lock_for_maintenance(120); DROP TABLE IF EXISTS "
              + partition(4)
              + ", "
              + partition(5)
              + "; SELECT create_partition_time('"
              + MESSAGE
              + "', ARRAY[(current_date - 12)::timestamptz])");
      store.applyRetention();
      assertFalse(partitionDays().contains(-12L));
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

  /** A scheduled retention run that waits for the upgrade continues right after it commits. */
  @Test
  public void upgradeDoesNotExposeMovedMessagesToAShorterPartitionRetention() throws Exception {
    setTopicRetention(Duration.ofDays(90));
    makeLikeFirstRelease();
    replacePartitions(-8, 0);
    insertMessages(-20, 1, 10);
    assertEquals(count(MESSAGE + "_default"), 10L);

    List<Future<?>> scheduled = new ArrayList<>();
    migrate(
        connection -> {
          scheduled.add(
              executor.submit(
                  () -> {
                    execute("SELECT queue.metadata_queue_apply_retention()");
                    return null;
                  }));
          awaitBlockedSessionUnchecked();
        });
    scheduled.get(0).get(1, TimeUnit.MINUTES);

    assertEquals(count(MESSAGE + "_default"), 0L);
    assertEquals(count(MESSAGE), 10L);
  }

  @Test
  public void partitionsDoNotExpireWhileATopicIsUnlimited() throws Exception {
    replacePartitions(-20, 0);
    insertMessages(-20, 1, 10);
    store.applyRetention();
    assertFalse(partitionDays().contains(-20L), "7 days for messages, so 9 for partitions");

    replacePartitions(-20, 0);
    insertMessages(-20, 11, 10);
    setTopicRetention(Duration.ZERO);
    store.applyRetention();

    assertEquals(count(MESSAGE), 10L);
    assertTrue(partitionDays().contains(-20L));

    migrate();
    assertEquals(count("part_config WHERE retention IS NULL"), 1L);

    expirePartitionsAfterThreeDays();
    store.applyRetention();
    assertFalse(partitionDays().contains(-20L));
  }

  /** External readers keep their position themselves, so no committed offset tells about it. */
  @Test
  public void cursorOutsideTheDatabaseSeesMessagesAfterADrop() throws Exception {
    insertMessages(-4, 1, 10);
    Map<Integer, Long> cursor = store.partitionNextExclusiveSeqs(topicId, 1);
    assertEquals(cursor, Map.of(0, 11L));
    expirePartitionsAfterThreeDays();

    store.applyRetention();

    assertEquals(count(MESSAGE), 0L);
    assertEquals(store.partitionNextExclusiveSeqs(topicId, 1), cursor);
    enqueue(2);
    assertEquals(
        store.peekTopicLog(topicId, cursor, 10).stream().map(m -> m.handle().enqueueSeq()).toList(),
        sequence(11, 12));
  }

  @Test
  public void upgradeContinuesAfterMessagesAndCommittedOffsets() throws Exception {
    makeLikeFirstRelease();
    insertMessages(-1, 1, 10);
    migrate();
    assertEquals(store.partitionNextExclusiveSeqs(topicId, 1), Map.of(0, 11L));

    // No messages are left, e.g. after an operator dropped a partition
    makeLikeFirstRelease();
    execute("DELETE FROM " + MESSAGE);
    insertOffset("other", 25);
    migrate();
    enqueue(1);
    assertEquals(store.partitionNextExclusiveSeqs(topicId, 1), Map.of(0, 27L));
  }

  @Test
  public void upgradeKeepsProtectingMessagesOfAGroupThatIsStuckAhead() throws Exception {
    setTopicRetention(Duration.ofDays(90));
    makeLikeFirstRelease();
    replacePartitions(-20, 0);
    insertMessages(-20, 1, 100);
    insertOffset(GROUP, 150);
    try (Connection connection = database.dataSource().getConnection()) {
      assertEquals(
          PgQueueSqlSetupSupport.describeOffsetsAheadOfLog(connection, "queue", "metadata_queue")
              .size(),
          1);
      connection.commit();
    }

    migrate();
    store.applyRetention();

    assertEquals(sequences(), sequence(1, 100));
    assertEquals(store.detectOffsetAheadOfLog(GROUP, topicId, 1).get(0).getAheadBy(), 50L);
    execute("DELETE FROM " + MESSAGE);
    try (Connection connection = database.dataSource().getConnection()) {
      assertEquals(
          PgQueueSqlSetupSupport.describeOffsetsAheadOfLog(connection, "queue", "metadata_queue")
              .size(),
          1,
          "also without messages");
      connection.commit();
    }
    assertEquals(
        store
            .resetConsumerOffsets(ConsumerOffsetResetSpec.builder().onlyStuckAhead(true).build())
            .getPartitionsUpdated(),
        1);
    enqueue(1);
    assertEquals(consume(), sequence(101, 101));
  }

  @Test
  public void commitDoesNotUndoAResetThatRunsAtTheSameTime() throws Exception {
    enqueue(10);
    assertEquals(consume(), sequence(1, 10));
    enqueue(1);
    List<QueueMessageHandle> handles =
        receive(1).stream().map(QueueReceivedMessage::handle).toList();
    try (Connection reset = database.dataSource().getConnection();
        Statement statement = reset.createStatement()) {
      statement.execute("UPDATE queue.metadata_queue_consumer_offset SET offset_value = 4");
      Future<?> commit = executor.submit(() -> commit(handles));
      awaitBlockedSession();
      reset.commit();
      commit.get(30, TimeUnit.SECONDS);
    }

    assertEquals(store.getCommittedOffset(GROUP, topicId, 0), 4L);
  }

  @Test
  public void readerThatStartsDuringTheUpgradeUsesTheStoredSequence() throws Exception {
    makeLikeFirstRelease();
    insertOffset("other", 25);
    List<Future<Map<Integer, Long>>> reads = new ArrayList<>();

    migrate(
        connection -> {
          reads.add(executor.submit(() -> store.partitionMaxEnqueueSeqs(topicId, 1)));
          awaitBlockedSessionUnchecked();
        });

    assertEquals(reads.get(0).get(30, TimeUnit.SECONDS), Map.of(0, 25L));
  }

  /** The owner of the queue runs services and retention; another role runs the setup. */
  @Test
  public void queueOwnerKeepsWorkingWhenAnotherRoleRunsTheSetup() throws Exception {
    makeLikeFirstRelease();
    replacePartitions(-20, 0);
    insertMessages(-20, 1, 3);
    // Lands in the default partition, so the setup creates partitions as well
    insertMessages(-30, 4, 1);
    String owner = databaseName + "_owner";
    String admin = databaseName + "_admin";
    try {
      giveQueueTo(owner, admin);
      execute("GRANT CREATE ON SCHEMA queue TO " + owner);

      migrateAs(admin);

      assertEquals(
          queryStrings(
              "SELECT relname FROM pg_class WHERE relnamespace = 'queue'::regnamespace"
                  + " AND relkind IN ('r', 'p') AND relowner <> '"
                  + owner
                  + "'::regrole"),
          List.of());
      setTopicRetention(Duration.ofDays(1));
      execute("SET LOCAL ROLE " + owner + "; SELECT queue.metadata_queue_apply_retention()");
      assertEquals(
          queryStrings(
              "SELECT concat_ws('/', consecutive_failures, consecutive_skips,"
                  + " last_failure_message) FROM queue.metadata_queue_maintenance_status"
                  + " WHERE last_success_at IS NOT NULL"),
          List.of("0/0"));
      assertFalse(partitionDays().contains(-20L));
      assertTrue(partitionDays().contains(4L));
      execute("SET LOCAL ROLE " + owner + "; SELECT * FROM queue.metadata_queue_message_sequence");
    } finally {
      execute("DROP OWNED BY " + owner + ", " + admin + " CASCADE");
      execute("DROP ROLE " + owner + ", " + admin);
    }
  }

  @Test
  public void setupLeavesFunctionsOfOthersAlone() throws Exception {
    String role = databaseName + "_other";
    execute("CREATE ROLE " + role);
    try {
      makeLikeFirstRelease();
      for (String function :
          List.of("apply_retention(integer)", "lock_for_maintenance(text)", "other()")) {
        String name = "queue.metadata_queue_" + function;
        execute("CREATE FUNCTION " + name + " RETURNS int LANGUAGE sql AS 'SELECT 1'");
        execute("ALTER FUNCTION " + name + " OWNER TO " + role);
      }

      migrate();

      assertEquals(count("pg_proc WHERE proowner = '" + role + "'::regrole"), 3L);
    } finally {
      execute("DROP OWNED BY " + role + "; DROP ROLE " + role);
    }
  }

  /** PostgreSQL only lets a role own tables in a schema where it may create them. */
  @Test
  public void queueOwnerGetsPrivilegesIfItCannotOwnNewTables() throws Exception {
    makeLikeFirstRelease();
    replacePartitions(0, 0);
    String owner = databaseName + "_owner";
    String admin = databaseName + "_admin";
    try {
      giveQueueTo(owner, admin);

      migrateAs(admin);

      execute("SET LOCAL ROLE " + owner + "; SELECT queue.metadata_queue_apply_retention()");
      assertEquals(
          count(
              "queue.metadata_queue_maintenance_status WHERE last_failure_message"
                  + " LIKE '%permission denied for schema queue%'"),
          1L,
          "the owner cannot create partitions, and this is recorded");
    } finally {
      execute("DROP OWNED BY " + owner + ", " + admin + " CASCADE");
      execute("DROP ROLE " + owner + ", " + admin);
    }
  }

  @Test
  public void maintenanceOfAllTablesDoesNotTouchTheQueue() throws Exception {
    replacePartitions(-20, 0);
    insertMessages(-20, 1, 1);
    makeLikeFirstRelease();
    migrate();
    setTopicRetention(Duration.ZERO);

    execute("SELECT run_maintenance()");

    assertEquals(count(MESSAGE), 1L);
    store.applyRetention();
    assertEquals(count(MESSAGE), 1L);
    assertTrue(store.partitionMaintenanceFailure().isEmpty());
    assertTrue(partitionDays().contains(4L));
  }

  @Test
  public void skippedMaintenanceIsNotRecordedAsSuccess() throws Exception {
    replacePartitions(-1, 1);
    String status = "queue.metadata_queue_maintenance_status";
    execute(
        "UPDATE "
            + status
            + " SET consecutive_failures = 3, last_failure_at = now(),"
            + " last_failure_sqlstate = 'XX000', last_failure_message = 'm'");
    try (Connection other = database.dataSource().getConnection();
        Statement statement = other.createStatement()) {
      statement.execute("SELECT pg_advisory_xact_lock(hashtext('pg_partman run_maintenance'))");
      store.applyRetention();
      other.rollback();
    }
    assertEquals(
        count(
            status
                + " WHERE last_success_at IS NULL AND consecutive_skips = 1"
                + " AND consecutive_failures = 3"),
        1L);

    // pg_partman also skips a table silently for reasons other than its lock
    execute("UPDATE part_config SET undo_in_progress = true");
    store.applyRetention();
    assertEquals(store.partitionMaintenanceFailure().orElseThrow().consecutiveFailures(), 4);

    execute("UPDATE part_config SET undo_in_progress = false");
    store.applyRetention();
    assertTrue(store.partitionMaintenanceFailure().isEmpty());
  }

  @Test
  public void repeatedlySkippedMaintenanceIsReported() throws Exception {
    execute(
        "UPDATE queue.metadata_queue_maintenance_status SET consecutive_skips = 3,"
            + " last_skip_at = now(), last_skip_message = 'locked'");

    PartitionMaintenanceFailure failure = store.partitionMaintenanceFailure().orElseThrow();

    assertEquals(failure.consecutiveSkips(), 3);
    assertEquals(failure.sqlState(), "55P03");
  }

  /** Retention is not scheduled, or every run is cancelled. */
  @Test
  public void overdueMaintenanceIsReported() throws Exception {
    assertTrue(store.partitionMaintenanceFailure().isEmpty(), "just installed");
    String update = "UPDATE queue.metadata_queue_maintenance_status SET ";
    execute(update + "created_at = now() - interval '3 days'");
    assertTrue(store.partitionMaintenanceFailure().isEmpty(), "partitions suffice for 4 days");
    execute(update + "created_at = now() - interval '5 days'");

    PartitionMaintenanceFailure failure = store.partitionMaintenanceFailure().orElseThrow();
    assertNull(failure.sqlState());
    assertNull(failure.lastSuccessAt());
    assertTrue(failure.message().contains("no successful retention run"), failure.message());

    store.applyRetention();
    assertTrue(store.partitionMaintenanceFailure().isEmpty());

    execute(update + "last_success_at = now() - interval '5 days'");
    assertEquals(
        store.partitionMaintenanceFailure().orElseThrow().occurredAt(),
        store.partitionMaintenanceFailure().orElseThrow().lastSuccessAt());

    // The schedule of the built-in job is known
    cronIntervalSeconds = 6 * 3600;
    migrate();
    execute(update + "last_success_at = now() - interval '11 hours'");
    assertTrue(store.partitionMaintenanceFailure().isEmpty(), "one run was missed");
    execute(update + "last_success_at = now() - interval '13 hours'");
    assertTrue(store.partitionMaintenanceFailure().isPresent());
  }

  @Test
  public void maintenanceFailureIsNotDescribedWithALaterSkip() throws Exception {
    execute(
        "UPDATE queue.metadata_queue_maintenance_status SET consecutive_failures = 1,"
            + " last_failure_at = '2020-01-01Z', last_failure_sqlstate = 'XX000',"
            + " last_failure_message = 'broken', consecutive_skips = 1, last_skip_at = now(),"
            + " last_skip_message = 'locked'");

    PartitionMaintenanceFailure failure = store.partitionMaintenanceFailure().orElseThrow();

    assertEquals(failure.occurredAt(), Instant.parse("2020-01-01T00:00:00Z"));
    assertEquals(failure.message(), "broken");
  }

  /** Services can be deployed before the setup step has run. */
  @Test
  public void storeWorksBeforeAndAfterTheUpgrade() throws Exception {
    makeLikeFirstRelease();

    enqueue(3);
    assertEquals(consume(), sequence(1, 3));
    enqueue(1);
    assertEquals(store.partitionNextExclusiveSeqs(topicId, 1), Map.of(0, 5L));
    assertEquals(store.partitionMaxEnqueueSeqs(topicId, 1), Map.of(0, 4L));
    assertTrue(store.detectOffsetAheadOfLog(GROUP, topicId, 1).isEmpty());
    assertTrue(store.partitionMaintenanceFailure().isEmpty());
    insertOffset("ahead", 9);
    assertEquals(
        store
            .resetConsumerOffsets(ConsumerOffsetResetSpec.builder().onlyStuckAhead(true).build())
            .getPartitionsUpdated(),
        1);

    migrate();

    enqueue(1);
    assertEquals(consume(), sequence(4, 5));
    execute("DELETE FROM " + MESSAGE);
    assertEquals(store.partitionNextExclusiveSeqs(topicId, 1), Map.of(0, 6L));
  }

  @Test
  public void rolesWithPrivilegesOnMessagesOnlyCanStillProduceAndRead() throws Exception {
    makeLikeFirstRelease();
    String role = databaseName + "_producer";
    execute("CREATE ROLE " + role);
    try {
      execute("GRANT USAGE ON SCHEMA queue TO " + role);
      execute("GRANT SELECT, INSERT ON " + MESSAGE + " TO " + role);

      migrate();

      execute(
          "SET LOCAL ROLE "
              + role
              + "; INSERT INTO "
              + MESSAGE
              + " (topic_id, partition_id, routing_key, enqueue_seq, payload) VALUES ("
              + topicId
              + ", 0, 'k', 1, 'x'); SELECT * FROM queue.metadata_queue_message_sequence,"
              + " queue.metadata_queue_maintenance_status");
      assertEquals(sequences(), List.of(1L));
      assertEquals(
          count(
              "pg_proc WHERE proname = 'metadata_queue_assign_enqueue_seq'"
                  + " AND has_function_privilege('"
                  + role
                  + "', oid, 'EXECUTE')"),
          0L);
    } finally {
      execute("DROP OWNED BY " + role + "; DROP ROLE " + role);
    }
  }

  @Test
  public void restoredMessagesRaiseTheSequence() throws Exception {
    insertMessages(-1, 1, 10);
    execute("DELETE FROM " + MESSAGE);

    enqueue(1);

    assertEquals(sequences(), List.of(11L));
  }

  /** These producers use the same statement as the ones of the first release. */
  @Test
  public void upgradeWhileProducersAreBusyKeepsSequencesContiguous() throws Exception {
    makeLikeFirstRelease();
    List<Future<?>> producers = new ArrayList<>();
    for (int i = 0; i < 4; i++) {
      producers.add(
          executor.submit(
              () -> {
                do {
                  enqueue(50);
                } while (count("pg_trigger WHERE tgname = 'metadata_queue_assign_enqueue_seq'")
                    == 0);
                enqueue(50);
                return null;
              }));
    }
    for (int i = 0; i < 3000 && count(MESSAGE) < 50; i++) {
      Thread.sleep(10);
    }
    assertTrue(count(MESSAGE) >= 50, "the producers are running");

    migrate();

    for (Future<?> producer : producers) {
      producer.get(1, TimeUnit.MINUTES);
    }
    assertEquals(consume(), sequence(1, count(MESSAGE)));
  }

  @Test
  public void slowAndNewGroupsMovePastDeletedMessages() throws Exception {
    insertMessages(-4, 1, 10);
    assertEquals(consume(), sequence(1, 10));
    consumeAs("slow", 4);
    store.registerConsumer("slow", topicId);
    store.registerConsumer("new", topicId);
    enqueue(3);
    expirePartitionsAfterThreeDays();

    store.applyRetention();

    assertEquals(store.getCommittedOffset("slow", topicId, 0), 10L);
    assertEquals(store.getCommittedOffset("new", topicId, 0), 10L);
    assertEquals(
        queryStrings(
            "SELECT consumer_group || '/' || skipped_count FROM"
                + " queue.metadata_queue_skipped_messages"),
        List.of("slow/6"),
        "only this group has missed messages");
    assertEquals(store.getCommittedOffset(GROUP, topicId, 0), 10L);

    for (String group : List.of(GROUP, "slow", "new")) {
      assertEquals(consumeAs(group, 10), sequence(11, 13));
      assertEquals(store.getCommittedOffset(group, topicId, 0), 13L);
    }
    store.applyRetention();
    assertEquals(sequences(), List.of(13L), "consumed by all groups");
  }

  @Test
  public void commitMovesPastDeletedMessagesButNotPastUnackedOnes() throws Exception {
    insertMessages(-4, 1, 10);
    consumeAs("slow", 4);
    enqueue(3);
    execute("DROP TABLE " + partition(-4));
    List<QueueMessageHandle> left =
        store
            .receiveBatchForGroup("slow", topicId, List.of(0), "owner", Duration.ofMinutes(5), 10)
            .stream()
            .map(QueueReceivedMessage::handle)
            .toList();

    store.commitForGroup("slow", left.subList(2, 3), true);
    assertEquals(store.getCommittedOffset("slow", topicId, 0), 10L);

    store.commitForGroup("slow", left.subList(0, 2), true);
    assertEquals(store.getCommittedOffset("slow", topicId, 0), 13L);
  }

  @Test
  public void consumedMessagesAreDeletedUpToTheSlowestGroup() throws Exception {
    store.registerConsumer("slow", topicId);
    enqueue(20);
    consume();
    consumeAs("slow", 4);

    store.applyRetention();

    assertEquals(sequences(), sequence(5, 20));
  }

  /** With batches of 7, deleting from 20 messages down to 6 or 13 takes exactly two or one. */
  @DataProvider
  public Object[][] sizeCaps() {
    return new Object[][] {
      {"max_rows_per_topic", 10}, {"max_rows_per_topic", 14}, {"max_rows_per_topic", 6},
      {"max_rows_per_topic", 13}, {"max_rows_per_topic", 19}, {"max_total_payload_bytes", 10},
      {"max_total_payload_bytes", 14}, {"max_total_payload_bytes", 6}
    };
  }

  @Test(dataProvider = "sizeCaps")
  public void sizeCapsDeleteTheOldestMessagesAndNoMore(String column, int cap) throws Exception {
    insertMessages(-1, 1, 20);
    store.ensureTopic("Other_v1", DEFAULTS);
    String otherTopic = "(SELECT id FROM queue.metadata_queue_topic WHERE topic_name = 'Other_v1')";
    execute(
        "INSERT INTO "
            + MESSAGE
            + " (topic_id, partition_id, routing_key, enqueue_seq, payload, enqueued_at)"
            + " SELECT "
            + otherTopic
            + ", 0, 'k', enqueue_seq, payload, enqueued_at FROM "
            + MESSAGE);
    execute("UPDATE queue.metadata_queue_topic SET " + column + " = " + cap);

    store.applyRetention();

    for (String topic : List.of(Long.toString(topicId), otherTopic)) {
      assertEquals(
          queryStrings(
              "SELECT enqueue_seq FROM " + MESSAGE + " WHERE topic_id = " + topic + " ORDER BY 1"),
          sequence(20 - cap + 1, 20).stream().map(String::valueOf).toList());
    }
  }

  /**
   * Sequences repeat across queue partitions, and messages of one transaction share a timestamp.
   */
  @Test(dataProvider = "capColumns")
  public void concurrentRunsDoNotTrimBelowTheCap(String column) throws Exception {
    // In descending order, so that a scan of the table and one by partition see the ties reversed
    execute(
        "INSERT INTO "
            + MESSAGE
            + " (topic_id, partition_id, routing_key, enqueue_seq, payload, enqueued_at) SELECT "
            + topicId
            + ", p, 'k', n, 'x', current_date - 1 FROM generate_series(63, 0, -1) p,"
            + " generate_series(1, 2) n");
    execute("UPDATE queue.metadata_queue_topic SET " + column + " = 127");

    List<Future<?>> runs = new ArrayList<>();
    try (Connection other = database.dataSource().getConnection();
        Statement statement = other.createStatement()) {
      statement.execute("SELECT 1 FROM " + MESSAGE + " FOR UPDATE");
      for (String plan :
          List.of(
              "enable_nestloop = off; SET LOCAL enable_mergejoin",
              "enable_hashjoin = off; SET LOCAL enable_mergejoin = off; SET LOCAL enable_seqscan")) {
        runs.add(
            executor.submit(
                () -> {
                  execute(
                      "SET LOCAL "
                          + plan
                          + " = off; SELECT queue.metadata_queue_apply_retention()");
                  return null;
                }));
      }
      awaitBlockedSessions(2);
      other.rollback();
    }
    for (Future<?> run : runs) {
      run.get(30, TimeUnit.SECONDS);
    }

    assertEquals(count(MESSAGE), 127L);
  }

  @DataProvider
  public Object[][] capColumns() {
    return new Object[][] {{"max_rows_per_topic"}, {"max_total_payload_bytes"}};
  }

  @Test
  public void payloadCapCountsBytes() throws Exception {
    insertMessages(-1, 1, 20);
    // 1 byte, 2 bytes, ... 20 bytes
    execute(
        "UPDATE " + MESSAGE + " SET payload = convert_to(repeat('x', enqueue_seq::int), 'UTF8')");

    execute("UPDATE queue.metadata_queue_topic SET max_total_payload_bytes = 77");
    store.applyRetention();
    assertEquals(sequences(), sequence(17, 20), "74 bytes; with message 16 it would be 90");

    execute("UPDATE queue.metadata_queue_topic SET max_total_payload_bytes = 1");
    store.applyRetention();
    assertEquals(sequences(), List.of(20L), "the newest message always stays");
  }

  private void migrate() throws Exception {
    migrate(connection -> {});
  }

  private void migrate(MigrationHook beforeCommit) throws Exception {
    migrate(beforeCommit, null);
  }

  private void migrateAs(String role) throws Exception {
    migrate(connection -> {}, role);
  }

  private void migrate(MigrationHook beforeCommit, @Nullable String role) throws Exception {
    PostgresSqlSetupProperties properties = new PostgresSqlSetupProperties();
    properties.getPgQueue().setEnabled(true);
    properties.getPgQueue().setSchema("queue");
    properties.getPgQueue().setTablePrefix("metadata_queue");
    properties.getPgQueue().getRetention().setPartmanPartitionInterval("1 day");
    properties.getPgQueue().getRetention().setPartmanPremake(4);
    properties.getPgQueue().getMaintenance().setCronEnabled(cronIntervalSeconds > 0);
    properties.getPgQueue().getMaintenance().setIntervalSeconds(cronIntervalSeconds);
    PgQueueSetupOptions options = properties.buildPgQueueOptions();
    try (Connection connection = database.dataSource().getConnection()) {
      connection.setAutoCommit(true);
      if (role != null) {
        try (Statement statement = connection.createStatement()) {
          statement.execute("SET ROLE " + role);
        }
      }
      SqlMigrationModule module =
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
                  .build());
      MigrationHook postMigrate = module.getPostMigrate();
      try {
        PostgresSqlMigrationRunner.migrate(
            connection,
            SqlMigrationModule.builder()
                .migrationNamespace(module.getMigrationNamespace())
                .targetSchema(module.getTargetSchema())
                .classpathLocation(module.getClasspathLocation())
                .ledgerTableName(module.getLedgerTableName())
                .tokenReplacements(module.getTokenReplacements())
                .postMigrate(
                    c -> {
                      postMigrate.run(c);
                      beforeCommit.run(c);
                    })
                .build());
      } finally {
        try (Statement statement = connection.createStatement()) {
          statement.execute("RESET ROLE");
        }
      }
    }
  }

  /** Makes {@code owner} own the queue, and {@code admin} a member of it that runs the setup. */
  private void giveQueueTo(String owner, String admin) throws Exception {
    execute("CREATE ROLE " + owner + "; CREATE ROLE " + admin + " IN ROLE " + owner);
    execute("GRANT CREATE ON DATABASE " + databaseName + " TO " + admin);
    execute("GRANT ALL ON SCHEMA public, queue TO " + admin);
    execute("GRANT USAGE ON SCHEMA queue TO " + owner);
    execute("GRANT ALL ON SCHEMA public TO " + owner);
    execute("GRANT ALL ON ALL TABLES IN SCHEMA public TO " + owner);
    for (String object :
        queryStrings(
            "SELECT format('TABLE %s', oid::regclass) FROM pg_class"
                + " WHERE relnamespace = 'queue'::regnamespace AND relkind IN ('r', 'p')"
                + " UNION ALL SELECT format('FUNCTION %s', oid::regprocedure) FROM pg_proc"
                + " WHERE pronamespace = 'queue'::regnamespace")) {
      execute("ALTER " + object + " OWNER TO " + owner);
    }
  }

  /** For migration hooks, which can only throw SQLException. */
  private void awaitBlockedSessionUnchecked() {
    try {
      awaitBlockedSession();
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private void awaitBlockedSession() throws Exception {
    awaitBlockedSessions(1);
  }

  private void awaitBlockedSessions(int sessions) throws Exception {
    for (int i = 0; i < 100; i++) {
      if (count("pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'")
          >= sessions) {
        return;
      }
      Thread.sleep(100);
    }
    throw new AssertionError("not enough sessions are waiting for a lock");
  }

  /** Partitions are kept for the longest topic retention and two more intervals. */
  private void expirePartitionsAfterThreeDays() throws Exception {
    setTopicRetention(Duration.ofDays(1));
  }

  private void setTopicRetention(Duration retention) throws Exception {
    execute(
        "UPDATE queue.metadata_queue_topic SET retention_max_age_seconds = "
            + retention.toSeconds()
            + " WHERE id = "
            + topicId);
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
    execute("DELETE FROM " + ledger + " WHERE type = 'VERSIONED' AND version <> 'V001'");
    execute("DROP TRIGGER metadata_queue_assign_enqueue_seq ON " + MESSAGE);
    execute(
        "DROP TABLE queue.metadata_queue_message_sequence, queue.metadata_queue_maintenance_status,"
            + " queue.metadata_queue_skipped_messages");
    for (String function :
        queryStrings(
            "SELECT oid::regprocedure FROM pg_proc WHERE pronamespace = 'queue'::regnamespace"
                + " AND proname <> 'metadata_queue_apply_retention'")) {
      execute("DROP FUNCTION " + function);
    }
    assertEquals(
        queryStrings(
            "SELECT replace(relname, 'metadata_queue_', '') FROM pg_class WHERE relnamespace ="
                + " 'queue'::regnamespace AND relkind IN ('r', 'p') AND NOT relispartition"
                + " ORDER BY 1"),
        List.of(
            "consumer_offset",
            "consumer_registration",
            "content_type",
            "message",
            "message_group_lease",
            "schema_migration",
            "topic"),
        "the tables of V001; also undo here what a later migration adds");
    for (String script :
        List.of("2 WHERE version LIKE 'R%main%'", "3 WHERE version LIKE 'R%part%'")) {
      execute("UPDATE " + ledger + " SET checksum = 'old', version_rank = " + script);
    }
    execute(
        "UPDATE part_config SET infinite_time_partitions = false,"
            + " automatic_maintenance = 'on', retention = '9 days'");
    execute(
        "CREATE OR REPLACE FUNCTION queue.metadata_queue_apply_retention() RETURNS void"
            + " LANGUAGE plpgsql SET search_path = queue, public AS $$ BEGIN"
            + " DELETE FROM metadata_queue_message WHERE false;"
            + " PERFORM public.run_maintenance('queue.metadata_queue_message'); END $$");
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

  private void insertOffset(String group, long offset) throws Exception {
    execute(
        "INSERT INTO queue.metadata_queue_consumer_offset"
            + " (consumer_group, topic_id, partition_id, offset_value) VALUES ('"
            + group
            + "', "
            + topicId
            + ", 0, "
            + offset
            + ")");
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

  private List<Long> consumeAs(String group, int limit) {
    List<QueueMessageHandle> handles =
        store
            .receiveBatchForGroup(group, topicId, List.of(0), group, Duration.ofMinutes(5), limit)
            .stream()
            .map(QueueReceivedMessage::handle)
            .toList();
    store.commitForGroup(group, handles, true);
    return handles.stream().map(QueueMessageHandle::enqueueSeq).toList();
  }

  private List<Long> sequences() throws Exception {
    return queryStrings("SELECT enqueue_seq FROM " + MESSAGE + " ORDER BY 1").stream()
        .map(Long::valueOf)
        .toList();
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
