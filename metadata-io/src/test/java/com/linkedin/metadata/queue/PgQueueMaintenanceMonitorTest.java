package com.linkedin.metadata.queue;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.LoggerFactory;
import org.testng.annotations.Test;

public class PgQueueMaintenanceMonitorTest {

  @Test
  public void failureIsLoggedOncePerMinuteButAlwaysRefreshed() {
    AtomicLong now = new AtomicLong(1_000_000L);
    PgQueueMaintenanceMonitor monitor = new PgQueueMaintenanceMonitor(now::get);
    MetadataQueueStore store = mock(MetadataQueueStore.class);
    Logger logger = (Logger) LoggerFactory.getLogger(PgQueueMaintenanceMonitor.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    try {
      for (int failures = 1; failures <= 3; failures++) {
        Optional<PartitionMaintenanceFailure> failure =
            Optional.of(
                new PartitionMaintenanceFailure(failures, 0, Instant.EPOCH, null, "XX000", "m"));
        when(store.partitionMaintenanceFailure()).thenReturn(failure);
        monitor.check(store);
        assertEquals(monitor.lastFailure(), failure);
      }
      assertEquals(appender.list.size(), 1);

      now.addAndGet(60_000L);
      monitor.check(store);
      assertEquals(appender.list.size(), 2);
    } finally {
      logger.detachAppender(appender);
    }
  }
}
