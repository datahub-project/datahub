package com.linkedin.datahub.upgrade.restorebackup;

import static com.linkedin.metadata.utils.UnknownDataHandlings.handling;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableBiMap;
import com.linkedin.common.AuditStamp;
import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.datahub.upgrade.UpgradeContext;
import com.linkedin.datahub.upgrade.UpgradeStep;
import com.linkedin.datahub.upgrade.UpgradeStepResult;
import com.linkedin.datahub.upgrade.impl.DefaultUpgradeStepResult;
import com.linkedin.datahub.upgrade.restorebackup.backupreader.BackupReader;
import com.linkedin.datahub.upgrade.restorebackup.backupreader.BackupReaderArgs;
import com.linkedin.datahub.upgrade.restorebackup.backupreader.EbeanAspectBackupIterator;
import com.linkedin.datahub.upgrade.restorebackup.backupreader.LocalParquetReader;
import com.linkedin.datahub.upgrade.restorebackup.backupreader.ReaderWrapper;
import com.linkedin.datahub.upgrade.restoreindices.RestoreIndices;
import com.linkedin.datahub.upgrade.system.SystemUpdateMetadata;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.entity.EntityService;
import com.linkedin.metadata.entity.EntityUtils;
import com.linkedin.metadata.entity.ebean.EbeanAspectV2;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.models.AspectSpec;
import com.linkedin.metadata.models.EntitySpec;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.utils.UnknownSchemaValues;
import com.linkedin.mxe.SystemMetadata;
import com.linkedin.upgrade.DataHubUpgradeState;
import java.lang.reflect.InvocationTargetException;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.stream.Collectors;

public class RestoreStorageStep implements UpgradeStep {

  private static final int REPORT_BATCH_SIZE = 1000;
  private static final int NEWER_VERSION_EXAMPLES = 5;
  private static final int DEFAULT_THREAD_POOL = 4;

  private final EntityService<?> _entityService;
  private final EntityRegistry _entityRegistry;
  private final Map<String, Class<? extends BackupReader<? extends ReaderWrapper<?>>>>
      _backupReaders;
  private final ExecutorService _fileReaderThreadPool;
  private final ExecutorService _gmsThreadPool;

  public RestoreStorageStep(
      final EntityService<?> entityService, final EntityRegistry entityRegistry) {
    _entityService = entityService;
    _entityRegistry = entityRegistry;
    _backupReaders = ImmutableBiMap.of(LocalParquetReader.READER_NAME, LocalParquetReader.class);
    final String readerPoolSize = System.getenv(RestoreIndices.READER_POOL_SIZE);
    final String writerPoolSize = System.getenv(RestoreIndices.WRITER_POOL_SIZE);
    int filePoolSize;
    int gmsPoolSize;
    try {
      filePoolSize = Integer.parseInt(readerPoolSize);
    } catch (NumberFormatException e) {
      filePoolSize = DEFAULT_THREAD_POOL;
    }
    try {
      gmsPoolSize = Integer.parseInt(writerPoolSize);
    } catch (NumberFormatException e) {
      gmsPoolSize = DEFAULT_THREAD_POOL;
    }
    _fileReaderThreadPool = Executors.newFixedThreadPool(filePoolSize);
    _gmsThreadPool = Executors.newFixedThreadPool(gmsPoolSize);
  }

  @Override
  public String id() {
    return "RestoreStorageStep";
  }

  @VisibleForTesting
  void shutdown() {
    _fileReaderThreadPool.shutdownNow();
    _gmsThreadPool.shutdownNow();
  }

  @Override
  public int retryCount() {
    return 0;
  }

  @Override
  public Function<UpgradeContext, UpgradeStepResult> executable() {
    return (context) -> {
      context.report().addLine("Starting backup restore...");
      int numRows = 0;
      Optional<String> backupReaderName = context.parsedArgs().get("BACKUP_READER");
      context.report().addLine("Inputs!: " + context.parsedArgs());
      context.report().addLine("BACKUP_READER: " + backupReaderName.toString());
      if (!backupReaderName.isPresent() || !_backupReaders.containsKey(backupReaderName.get())) {
        context.report().addLine("BACKUP_READER is not set or is not valid");
        return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.FAILED);
      }

      Class<? extends BackupReader<? extends ReaderWrapper>> clazz =
          _backupReaders.get(backupReaderName.get());
      List<String> argNames = BackupReaderArgs.getArgNames(clazz);
      List<Optional<String>> args =
          argNames.stream()
              .map(argName -> context.parsedArgs().get(argName))
              .collect(Collectors.toList());
      BackupReader<? extends ReaderWrapper> backupReader;
      try {
        backupReader = clazz.getConstructor(List.class).newInstance(args);
      } catch (InstantiationException
          | InvocationTargetException
          | IllegalAccessException
          | NoSuchMethodException e) {
        e.printStackTrace();
        context
            .report()
            .addLine(
                "Invalid BackupReader, not able to construct instance of " + clazz.getSimpleName());
        throw new IllegalArgumentException(
            "Invalid BackupReader: "
                + clazz.getSimpleName()
                + ", need to implement proper constructor.");
      }
      EbeanAspectBackupIterator<? extends ReaderWrapper> iterator = null;
      List<Future<?>> futureList = new ArrayList<>();
      try {
        iterator = backupReader.getBackupIterator(context);
        ReaderWrapper reader;
        while ((reader = iterator.getNextReader()) != null) {
          final ReaderWrapper readerRef = reader;
          futureList.add(_fileReaderThreadPool.submit(() -> readerExecutable(readerRef, context)));
        }
        for (Future<?> future : futureList) {
          try {
            future.get();
          } catch (InterruptedException | ExecutionException e) {
            context.report().addLine("Reading interrupted, not able to finish processing.");
            throw new RuntimeException(e);
          }
        }

        context.report().addLine(String.format("Added %d rows to the aspect v2 table", numRows));
        return new DefaultUpgradeStepResult(id(), DataHubUpgradeState.SUCCEEDED);
      } finally {
        drainUninterruptibly(futureList);
        if (iterator != null) {
          try {
            iterator.close();
          } catch (Exception e) {
            context.report().addLine("Failed to close backup iterator: " + e.getMessage());
          }
        }
        if (backupReader instanceof AutoCloseable closeable) {
          try {
            closeable.close();
          } catch (Exception e) {
            context.report().addLine("Failed to close BackupReader: " + e.getMessage());
          }
        }
      }
    };
  }

  /**
   * Wait for every submitted reader so {@code iterator.close()} cannot race remaining {@code
   * next()} calls. Preserve interrupt status after waiting.
   */
  private static void drainUninterruptibly(List<Future<?>> futures) {
    boolean interrupted = false;
    for (Future<?> future : futures) {
      while (true) {
        try {
          future.get();
          break;
        } catch (InterruptedException e) {
          interrupted = true;
        } catch (Exception ignored) {
          break;
        }
      }
    }
    if (interrupted) {
      Thread.currentThread().interrupt();
    }
  }

  @VisibleForTesting
  void readerExecutable(ReaderWrapper reader, UpgradeContext context) {
    final NewerVersionRows restoredFromNewerVersion = new NewerVersionRows();
    final NewerVersionRows notRestoredFromNewerVersion = new NewerVersionRows();
    try {
      restoreRows(reader, context, restoredFromNewerVersion, notRestoredFromNewerVersion);
    } finally {
      // Also when a write fails, so the rows already written are reported.
      reportNewerVersionRows(
          reader, context, restoredFromNewerVersion, notRestoredFromNewerVersion);
    }
  }

  private void restoreRows(
      final ReaderWrapper reader,
      final UpgradeContext context,
      final NewerVersionRows restoredFromNewerVersion,
      final NewerVersionRows notRestoredFromNewerVersion) {
    EbeanAspectV2 aspect;
    int written = 0;
    final List<PendingWrite> pendingWrites = new ArrayList<>();
    while ((aspect = reader.next()) != null) {
      // 1. Extract an Entity type from the entity Urn
      final Urn urn;
      try {
        urn = Urn.createFromString(aspect.getKey().getUrn());
      } catch (Exception e) {
        context
            .report()
            .addLine(
                String.format(
                    "Failed to bind Urn with value %s into Urn object", aspect.getKey().getUrn()),
                e);
        continue;
      }

      // 2. Verify that the entity associated with the aspect is found in the registry.
      final String entityName = urn.getEntityType();
      final EntitySpec entitySpec;
      try {
        entitySpec = _entityRegistry.getEntitySpec(entityName);
      } catch (Exception e) {
        context
            .report()
            .addLine(
                String.format("Failed to find Entity with name %s in Entity Registry", entityName),
                e);
        continue;
      }
      final String aspectName = aspect.getKey().getAspect();

      // 3. Create record from json aspect
      final RecordTemplate aspectRecord;
      final SystemMetadata rowSystemMetadata;
      final boolean isFromNewerVersion;
      try {
        final SystemAspect systemAspect =
            EntityUtils.toSystemAspect(
                    context.opContext(),
                    context.opContext().getRetrieverContext(),
                    aspect.toEntityAspect())
                .get();
        aspectRecord = systemAspect.getRecordTemplate();
        rowSystemMetadata = systemAspect.getSystemMetadata();
        isFromNewerVersion = systemAspect.isFromNewerVersion();
      } catch (Exception e) {
        context
            .report()
            .addLine(
                String.format(
                    "Failed to create aspect record with name %s associated with entity named %s",
                    aspectName, entityName),
                e);
        continue;
      }

      // 4. Verify that the aspect is a valid aspect associated with the entity
      final AspectSpec aspectSpec;
      try {
        aspectSpec = entitySpec.getAspectSpec(aspectName);
      } catch (Exception e) {
        context
            .report()
            .addLine(
                String.format(
                    "Failed to find aspect spec with name %s associated with entity named %s",
                    aspectName, entityName),
                e);
        continue;
      }

      if (isFromNewerVersion
          && handling().toleratesUnknownEnum()
          && UnknownSchemaValues.failsOnlyOnUnknownValues(aspectRecord)) {
        // Enum symbols or union members only the newer version defines: this version's write
        // validation rejects them, so the row can't be restored. Without enum tolerance the write
        // is attempted and fails the restore, as before.
        notRestoredFromNewerVersion.add(aspectName, aspectName + " of " + urn);
        continue;
      }

      // 5. Write the row back using the EntityService
      final long version = aspect.getKey().getVersion();
      final AuditStamp auditStamp = toAuditStamp(aspect);
      final SystemMetadata storedSystemMetadata =
          SystemUpdateMetadata.forRestoredRow(urn, aspectName, rowSystemMetadata);
      pendingWrites.add(
          new PendingWrite(
              urn,
              aspectName,
              isFromNewerVersion,
              // No result when the value is already stored (a write that changes nothing), which
              // is still restored. A write that validation or the size limit rejects throws
              // instead, as for an API request, since the batch fails on rejection.
              _gmsThreadPool.submit(
                  () ->
                      _entityService.ingestAspects(
                          context.opContext(),
                          AspectsBatchImpl.builder()
                              .one(
                                  ChangeItemImpl.builder()
                                      .urn(urn)
                                      .aspectName(aspectName)
                                      .recordTemplate(aspectRecord)
                                      .auditStamp(auditStamp)
                                      .systemMetadata(storedSystemMetadata)
                                      .build(context.opContext().getAspectRetriever()),
                                  context.opContext().getRetrieverContext())
                              .failsOnRejection(true)
                              .build(context.opContext()),
                          true,
                          true))));
      // Counted in writes, not rows read: a skipped row must not move the wait.
      if (pendingWrites.size() >= REPORT_BATCH_SIZE) {
        written += awaitWrites(pendingWrites, restoredFromNewerVersion, context);
        context.report().addLine(String.format("Successfully inserted %d rows", written));
      }
    }
    // The rows after the last full batch: without this wait the step can finish, and the process
    // exit, before they are written.
    awaitWrites(pendingWrites, restoredFromNewerVersion, context);
  }

  private static void reportNewerVersionRows(
      final ReaderWrapper reader,
      final UpgradeContext context,
      final NewerVersionRows restoredFromNewerVersion,
      final NewerVersionRows notRestoredFromNewerVersion) {
    if (!restoredFromNewerVersion.isEmpty()) {
      context
          .report()
          .addLine(
              String.format(
                  "%s: rows written by a newer version, restored as this version reads them, so"
                      + " values only that version knows (references to entity types, fields), if"
                      + " any, may not be restored. Rows per aspect: %s; for example %s",
                  reader.getFileName(),
                  restoredFromNewerVersion.countsByAspect,
                  restoredFromNewerVersion.examples));
    }
    if (!notRestoredFromNewerVersion.isEmpty()) {
      context
          .report()
          .addLine(
              String.format(
                  "%s: rows written by a newer version that this version can't write (values only"
                      + " that version defines, such as enum symbols), not restored. Rows per"
                      + " aspect: %s; for example %s",
                  reader.getFileName(),
                  notRestoredFromNewerVersion.countsByAspect,
                  notRestoredFromNewerVersion.examples));
    }
  }

  /**
   * Waits for every pending write, so a failed one doesn't leave the others unwritten, and an
   * interrupt doesn't leave them landing after the step has failed. A failed write fails the
   * reader, as before, once the batch is done.
   *
   * @return the number of writes that succeeded
   */
  private static int awaitWrites(
      final List<PendingWrite> pendingWrites,
      final NewerVersionRows restoredFromNewerVersion,
      final UpgradeContext context) {
    ExecutionException firstFailure = null;
    int failed = 0;
    int written = 0;
    boolean interrupted = false;
    for (PendingWrite write : pendingWrites) {
      while (true) {
        try {
          write.future().get();
          written++;
          if (write.isFromNewerVersion()) {
            // Read for this version (after a rollback), the row drops what only the newer version
            // knows, and the table was cleared before the restore, so nothing keeps it.
            restoredFromNewerVersion.add(
                write.aspectName(), write.aspectName() + " of " + write.urn());
          }
          break;
        } catch (InterruptedException e) {
          // Keep waiting: the write is already running, and cancelling it would interrupt its
          // transaction.
          interrupted = true;
        } catch (ExecutionException e) {
          failed++;
          if (firstFailure == null) {
            firstFailure = e;
          }
          context
              .report()
              .addLine(
                  String.format(
                      "Failed to restore aspect %s of %s: %s",
                      write.aspectName(), write.urn(), e.getCause()));
          break;
        }
      }
    }
    pendingWrites.clear();
    if (interrupted) {
      Thread.currentThread().interrupt();
      context.report().addLine("Reading interrupted, not able to finish processing.");
      throw new RuntimeException(new InterruptedException("Interrupted while restoring rows"));
    }
    if (firstFailure != null) {
      context
          .report()
          .addLine(
              String.format("%d rows failed to restore, not able to finish processing.", failed));
      throw new RuntimeException(firstFailure);
    }
    return written;
  }

  private record PendingWrite(
      Urn urn, String aspectName, boolean isFromNewerVersion, Future<?> future) {}

  /** Rows of one backup file that a newer version wrote: counts per aspect, and examples. */
  private static final class NewerVersionRows {
    private final Map<String, Integer> countsByAspect = new TreeMap<>();
    private final List<String> examples = new ArrayList<>();

    private void add(final String aspectName, final String example) {
      countsByAspect.merge(aspectName, 1, Integer::sum);
      if (examples.size() < NEWER_VERSION_EXAMPLES) {
        examples.add(example);
      }
    }

    private boolean isEmpty() {
      return countsByAspect.isEmpty();
    }
  }

  private AuditStamp toAuditStamp(final EbeanAspectV2 aspect) {
    final AuditStamp auditStamp = new AuditStamp();
    auditStamp.setTime(aspect.getCreatedOn().getTime());

    try {
      auditStamp.setActor(new Urn(aspect.getCreatedBy()));
      if (aspect.getCreatedFor() != null) {
        auditStamp.setImpersonator(new Urn(aspect.getCreatedFor()));
      }
    } catch (URISyntaxException e) {
      throw new RuntimeException(e);
    }
    return auditStamp;
  }
}
