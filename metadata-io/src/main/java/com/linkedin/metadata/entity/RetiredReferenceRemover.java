package com.linkedin.metadata.entity;

import static com.linkedin.metadata.aspect.validation.ConditionalWriteValidator.HTTP_HEADER_IF_VERSION_MATCH;

import com.linkedin.common.urn.Urn;
import com.linkedin.data.template.RecordTemplate;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.SystemAspect;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.plugins.validation.ValidationSubType;
import com.linkedin.metadata.aspect.validation.ConditionalWriteValidator;
import com.linkedin.metadata.entity.ebean.batch.AspectsBatchImpl;
import com.linkedin.metadata.entity.ebean.batch.ChangeItemImpl;
import com.linkedin.metadata.entity.validation.ValidationException;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.ReadPreference;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.extern.slf4j.Slf4j;

/**
 * Removes references to retired entity types from one stored aspect, for the cleanup that deletes
 * the data of those types.
 *
 * <p>Reads drop such references, and a normal write puts back the stored ones its request left out
 * (see {@link com.linkedin.metadata.utils.UnknownReferenceMerger}), so a read-modify-write can't
 * remove them. This one reads the aspect as stored, with its version, applies the caller's edit,
 * and writes the whole record back as a synchronous UPSERT through the normal write path, which
 * validates it and emits the change log, so search documents and edges follow. The write is made
 * with {@link OperationContext#withRetiredReferenceRemoval()}, so the retired references the edit
 * removed stay removed, and with {@code If-Version-Match} set to the version read, so a concurrent
 * write is not overwritten: on a version conflict the aspect is read and edited again, up to the
 * configured number of attempts. A last read confirms that the edit has nothing left to remove.
 *
 * <p>It reports nothing itself: the caller records each {@link Result}.
 */
@Slf4j
public class RetiredReferenceRemover {

  public static final int DEFAULT_MAX_ATTEMPTS = 5;

  /** An edit of an aspect as stored. */
  @FunctionalInterface
  public interface Edit {
    /**
     * Removes the references from {@code stored}, in place. It is applied to a fresh copy on every
     * attempt and once more to the aspect read back, so it must not depend on earlier calls.
     *
     * @param stored the aspect as stored, including the references reads drop
     * @return whether it removed anything
     */
    boolean apply(@Nonnull RecordTemplate stored);
  }

  public enum Outcome {
    /** The edited aspect was written, and the edit finds nothing left to remove. */
    REMOVED,
    /** There is nothing to remove: the aspect isn't stored, or the edit changes nothing in it. */
    NOTHING_TO_REMOVE,
    /** Every attempt met a concurrent write; the aspect is as the last writer left it. */
    GAVE_UP,
    /** Validation rejected the write for a reason other than a version conflict. */
    REJECTED,
    /** The edited aspect was written, but the aspect read back still has something to remove. */
    STILL_PRESENT
  }

  /**
   * @param conflicts the version conflicts met, each followed by a new attempt
   * @param rejection why the write was rejected, for {@link Outcome#REJECTED}
   */
  public record Result(@Nonnull Outcome outcome, int conflicts, @Nullable String rejection) {}

  private record StoredAspect(@Nonnull RecordTemplate record, long version) {}

  @Nonnull private final EntityService<?> entityService;
  private final int maxAttempts;

  /**
   * @param maxAttempts writes tried for one aspect before giving up on concurrent writes; at least
   *     1
   */
  public RetiredReferenceRemover(
      @Nonnull final EntityService<?> entityService, final int maxAttempts) {
    if (maxAttempts < 1) {
      throw new IllegalArgumentException("maxAttempts must be at least 1, got " + maxAttempts);
    }
    this.entityService = entityService;
    this.maxAttempts = maxAttempts;
  }

  /**
   * Applies {@code edit} to the stored {@code aspectName} of {@code urn} and writes the result.
   *
   * @param opContext a system-authenticated context
   * @throws IllegalStateException when {@code opContext} is not system-authenticated
   */
  @Nonnull
  public Result remove(
      OperationContext opContext,
      @Nonnull final Urn urn,
      @Nonnull final String aspectName,
      @Nonnull final Edit edit) {
    final OperationContext writeContext = opContext.withRetiredReferenceRemoval();
    // The version a write is conditioned on must be the primary's, not a replica's.
    final OperationContext readContext = opContext.withReadPreference(ReadPreference.PRIMARY);
    int conflicts = 0;
    for (int attempt = 1; attempt <= maxAttempts; attempt++) {
      final Optional<StoredAspect> stored = readStored(readContext, urn, aspectName);
      if (stored.isEmpty() || !edit.apply(stored.get().record())) {
        return new Result(Outcome.NOTHING_TO_REMOVE, conflicts, null);
      }
      try {
        write(writeContext, urn, aspectName, stored.get());
      } catch (ValidationException e) {
        if (!isVersionConflict(e)) {
          return new Result(Outcome.REJECTED, conflicts, e.getMessage());
        }
        conflicts++;
        log.debug(
            "Version conflict removing retired references from {} of {} (attempt {}/{})",
            aspectName,
            urn,
            attempt,
            maxAttempts);
        continue;
      }
      final boolean stillPresent =
          readStored(readContext, urn, aspectName)
              .map(readBack -> edit.apply(readBack.record()))
              .orElse(false);
      return new Result(stillPresent ? Outcome.STILL_PRESENT : Outcome.REMOVED, conflicts, null);
    }
    return new Result(Outcome.GAVE_UP, conflicts, null);
  }

  /**
   * The latest stored aspect as written, before the read drops references to entity types the
   * registry doesn't know, and the version a conditional write of it must match.
   */
  @Nonnull
  private Optional<StoredAspect> readStored(
      OperationContext readContext, @Nonnull final Urn urn, @Nonnull final String aspectName) {
    return entityService
        .getLatestSystemAspect(readContext, urn, aspectName)
        .flatMap(SystemAspect::getDatabaseAspect)
        .filter(stored -> stored.getRecordTemplate() != null)
        .map(
            stored ->
                new StoredAspect(
                    stored.getRecordTemplate(),
                    ConditionalWriteValidator.resolveAspectVersion(stored)));
  }

  private void write(
      OperationContext writeContext,
      @Nonnull final Urn urn,
      @Nonnull final String aspectName,
      @Nonnull final StoredAspect edited) {
    final ChangeItemImpl item =
        ChangeItemImpl.builder()
            .urn(urn)
            .aspectName(aspectName)
            .changeType(ChangeType.UPSERT)
            .recordTemplate(edited.record())
            .auditStamp(writeContext.getAuditStamp())
            .headers(Map.of(HTTP_HEADER_IF_VERSION_MATCH, String.valueOf(edited.version())))
            .build(writeContext.getAspectRetriever());
    // Fails on rejection: without a request context a rejected write would otherwise return no
    // result, and a version conflict couldn't be told from any other rejection.
    entityService.ingestAspects(
        writeContext,
        AspectsBatchImpl.builder()
            .one(item, writeContext.getRetrieverContext())
            .failsOnRejection(true)
            .build(writeContext),
        true,
        true);
  }

  /** Whether the write was rejected because the aspect changed since it was read. */
  private static boolean isVersionConflict(@Nonnull final ValidationException rejection) {
    final ValidationExceptionCollection exceptions = rejection.getValidationExceptionCollection();
    return exceptions != null && exceptions.getSubTypes().contains(ValidationSubType.PRECONDITION);
  }
}
