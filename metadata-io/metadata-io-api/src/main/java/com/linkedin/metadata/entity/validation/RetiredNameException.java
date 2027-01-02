package com.linkedin.metadata.entity.validation;

import java.util.Optional;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import lombok.Getter;

/**
 * A write rejected because it names an entity type or aspect the entity registry retired (its
 * tombstone). A retired name's data is deleted by the cleanup step, so writing it again could bring
 * that data back.
 *
 * <p>It is a {@link ValidationException}, not an {@link IllegalArgumentException}: batch building
 * skips the latter silently, while this rejects the write. Queue consumers look for it in a
 * failure's causes ({@link #findIn}) to drop the message instead of sending it to the failure
 * topic.
 */
@Getter
public class RetiredNameException extends ValidationException {
  @Nonnull private final String entityType;

  /** The retired aspect, or null when the whole entity type is retired. */
  @Nullable private final String aspectName;

  public RetiredNameException(@Nonnull final String entityType, @Nullable final String aspectName) {
    this(entityType, aspectName, retiredMessage(entityType, aspectName));
  }

  private RetiredNameException(
      @Nonnull final String entityType,
      @Nullable final String aspectName,
      @Nonnull final String message) {
    super(message);
    this.entityType = entityType;
    this.aspectName = aspectName;
  }

  /**
   * The rejection of an API delete of the retired name: the same retired name, with {@link
   * #getDeleteMessage} as its message.
   */
  @Nonnull
  public RetiredNameException forDelete() {
    return new RetiredNameException(entityType, aspectName, getDeleteMessage());
  }

  /** The retired name: the entity type, or {@code entityType/aspectName} for an aspect. */
  @Nonnull
  public String getRetiredName() {
    return aspectName == null ? entityType : entityType + "/" + aspectName;
  }

  /**
   * The answer to an API delete of the retired name. The system-update cleanup deletes its data, so
   * a delete through the API is refused rather than reported as done; the message names the cleanup
   * setting that deletes it in the current release.
   */
  @Nonnull
  public String getDeleteMessage() {
    final String tombstone = aspectName == null ? entityType : entityType + "." + aspectName;
    return String.format(
        "%s; its data can't be deleted through the API. The system-update cleanup deletes it one"
            + " release after the retirement, or in the current release when %s is in"
            + " SYSTEM_UPDATE_DELETE_RETIRED_ENTITIES_IMMEDIATE_DELETE_TOMBSTONES",
        retiredMessage(entityType, aspectName), tombstone);
  }

  @Nonnull
  private static String retiredMessage(
      @Nonnull final String entityType, @Nullable final String aspectName) {
    return aspectName == null
        ? String.format("Entity type %s was retired from the entity registry", entityType)
        : String.format(
            "Aspect %s was retired from entity type %s in the entity registry",
            aspectName, entityType);
  }

  /** The first {@link RetiredNameException} among {@code failure} and its causes. */
  @Nonnull
  public static Optional<RetiredNameException> findIn(@Nullable final Throwable failure) {
    for (Throwable current = failure; current != null; current = current.getCause()) {
      if (current instanceof RetiredNameException retired) {
        return Optional.of(retired);
      }
    }
    return Optional.empty();
  }
}
