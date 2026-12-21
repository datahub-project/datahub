package com.linkedin.datahub.graphql.exception;

import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import javax.annotation.Nonnull;

/** The GraphQL error code and message for a refused version snapshot call. */
public final class VersionSnapshotErrorCodes {

  /** GraphQL error extension holding the {@link VersionSnapshotException.Code} name. */
  public static final String CODE_EXTENSION = "versionSnapshotCode";

  /** GraphQL error extension saying whether the same call may succeed when retried. */
  public static final String RETRYABLE_EXTENSION = "retryable";

  private VersionSnapshotErrorCodes() {}

  /**
   * The existing GraphQL code closest to the failure's HTTP status. GraphQL has no 413 or 501, so
   * SNAPSHOT_TOO_LARGE and FEATURE_DISABLED are BAD_REQUEST.
   */
  @Nonnull
  public static DataHubGraphQLErrorCode of(@Nonnull final VersionSnapshotException failure) {
    return switch (failure.getCode().getHttpStatus()) {
      case 404 -> DataHubGraphQLErrorCode.NOT_FOUND;
      case 409 -> DataHubGraphQLErrorCode.CONFLICT;
      case 503 -> DataHubGraphQLErrorCode.SERVICE_UNAVAILABLE;
      case 500 -> DataHubGraphQLErrorCode.SERVER_ERROR;
      default -> DataHubGraphQLErrorCode.BAD_REQUEST;
    };
  }

  /** The message already starts with the exception code; a retryable failure says so. */
  @Nonnull
  public static String messageOf(@Nonnull final VersionSnapshotException failure) {
    return failure.isRetryable() ? failure.getMessage() + " (retryable)" : failure.getMessage();
  }
}
