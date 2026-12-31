package io.datahubproject.openapi.config;

import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

/** The HTTP response for a refused version snapshot call. */
public final class VersionSnapshotErrorResponses {

  private VersionSnapshotErrorResponses() {}

  @Nonnull
  public static HttpStatus statusOf(@Nonnull final VersionSnapshotException e) {
    return HttpStatus.valueOf(e.getCode().getHttpStatus());
  }

  /** The body of every refused version snapshot call. */
  public record ErrorBody(String error, String message, boolean retryable) {}

  /**
   * A busy server also sends Retry-After.
   *
   * @param message the message to return, already sanitized by the caller
   */
  @Nonnull
  public static ResponseEntity<ErrorBody> of(
      @Nonnull final VersionSnapshotException e, @Nullable final String message) {
    ResponseEntity.BodyBuilder builder = ResponseEntity.status(statusOf(e));
    if (e.getCode() == VersionSnapshotException.Code.CREATE_LIMIT_REACHED) {
      builder = builder.header("Retry-After", "1");
    }
    return builder.body(
        new ErrorBody(e.getCode().name(), String.valueOf(message), e.isRetryable()));
  }
}
