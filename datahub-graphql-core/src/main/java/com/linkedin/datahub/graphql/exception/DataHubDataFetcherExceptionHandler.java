package com.linkedin.datahub.graphql.exception;

import com.datahub.util.exception.DatabaseTransactionConflictException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.plugins.validation.ValidationSubType;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.graph.LineageTimeoutException;
import com.linkedin.metadata.search.QueryEmbeddingException;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateNoAnchorException;
import com.linkedin.metadata.service.async.delete.PartialHardDeleteException;
import graphql.PublicApi;
import graphql.execution.DataFetcherExceptionHandler;
import graphql.execution.DataFetcherExceptionHandlerParameters;
import graphql.execution.DataFetcherExceptionHandlerResult;
import graphql.execution.ResultPath;
import graphql.language.SourceLocation;
import io.datahubproject.metadata.exception.ActorAccessException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import lombok.extern.slf4j.Slf4j;

@PublicApi
@Slf4j
public class DataHubDataFetcherExceptionHandler implements DataFetcherExceptionHandler {

  private static final String DEFAULT_ERROR_MESSAGE = "An unknown error occurred.";
  private static final String ERROR_SOURCE_VALIDATION = "VALIDATION";

  /**
   * Priority (first match wins via cause walk): {@link QueryEmbeddingException} → {@link
   * SearchTemplateNoAnchorException} → {@link DataHubGraphQLException} → {@link
   * VersionSnapshotException} → metadata-io's {@code ValidationException} → {@link
   * ValidationException} → {@link IllegalArgumentException} → {@link
   * DatabaseTransactionConflictException} → {@link LineageTimeoutException} → {@link
   * PartialHardDeleteException} → {@link IllegalStateException} → {@link ActorAccessException} →
   * {@link RuntimeException} → fallback. Conflict must stay above {@code RuntimeException} because
   * {@code DatabaseTransactionConflictException} extends {@code RetryLimitReached} (a
   * RuntimeException). {@code LineageTimeoutException} stays above {@code RuntimeException} so a
   * graph-query deadline maps to DEADLINE_EXCEEDED, not SERVER_ERROR. {@code ActorAccessException}
   * stays above {@code RuntimeException} so a privilege denial maps to UNAUTHORIZED, not
   * SERVER_ERROR.
   */
  @Override
  public CompletableFuture<DataFetcherExceptionHandlerResult> handleException(
      DataFetcherExceptionHandlerParameters handlerParameters) {
    Throwable exception = handlerParameters.getException();
    SourceLocation sourceLocation = handlerParameters.getSourceLocation();
    ResultPath path = handlerParameters.getPath();

    // A search template's vector rung could not embed the query, from any resolver that passes
    // SearchFlags.searchTemplate. First, so the typed error a resolver throws for it, which maps
    // to the same code, is logged the same way, and before the IllegalArgumentException branch: a
    // provider fault under it is not the caller's. A timeout or a throttle is expected under load,
    // so it is a warning without the stack trace.
    QueryEmbeddingException queryEmbeddingException =
        findFirstThrowableCauseOfClass(exception, QueryEmbeddingException.class);
    if (queryEmbeddingException != null) {
      final DataHubGraphQLErrorCode code = QueryEmbeddingErrorCodes.of(queryEmbeddingException);
      if (code == DataHubGraphQLErrorCode.SERVER_ERROR) {
        log.error("Failed to execute", queryEmbeddingException);
      } else {
        log.warn("Failed to execute: {}", queryEmbeddingException.getMessage());
      }
      return completedResult(
          extractErrorMessage(queryEmbeddingException), code, path, sourceLocation);
    }

    // A similarity search whose query names no entity it can use as its anchor, from any resolver
    // that passes SearchFlags.searchTemplate or reaches similarity through a route. The request,
    // not the service, is at fault. Before the DataHubGraphQLException branch, so the bad request
    // a resolver throws for it is logged the same way.
    SearchTemplateNoAnchorException noAnchorException =
        findFirstThrowableCauseOfClass(exception, SearchTemplateNoAnchorException.class);
    if (noAnchorException != null) {
      log.warn("Failed to execute: {}", noAnchorException.getMessage());
      return completedResult(
          extractErrorMessage(noAnchorException),
          DataHubGraphQLErrorCode.BAD_REQUEST,
          path,
          sourceLocation);
    }

    DataHubGraphQLException graphQLException =
        findFirstThrowableCauseOfClass(exception, DataHubGraphQLException.class);
    if (graphQLException != null) {
      log.error("Failed to execute", graphQLException);
      return completedResult(
          extractErrorMessage(graphQLException),
          graphQLException.errorCode(),
          path,
          sourceLocation);
    }

    // A refused version snapshot call carries its own code; above IllegalArgumentException so a
    // client error is not logged as a server fault.
    VersionSnapshotException snapshotException =
        findFirstThrowableCauseOfClass(exception, VersionSnapshotException.class);
    if (snapshotException != null) {
      final DataHubGraphQLErrorCode code = VersionSnapshotErrorCodes.of(snapshotException);
      if (code == DataHubGraphQLErrorCode.SERVER_ERROR) {
        log.error("Failed to execute", snapshotException);
      } else {
        log.warn("Failed to execute: {}", snapshotException.getMessage());
      }
      // The snapshot code and retryable flag tell 409s apart, as OpenAPI's error body does.
      final DataHubGraphQLError error =
          new DataHubGraphQLError(
                  VersionSnapshotErrorCodes.messageOf(snapshotException),
                  path,
                  sourceLocation,
                  code)
              .withExtension(
                  VersionSnapshotErrorCodes.CODE_EXTENSION, snapshotException.getCode().name())
              .withExtension(
                  VersionSnapshotErrorCodes.RETRYABLE_EXTENSION, snapshotException.isRetryable());
      return CompletableFuture.completedFuture(
          DataFetcherExceptionHandlerResult.newResult().error(error).build());
    }

    // Before the graphql-layer ValidationException branch: that branch would surface this
    // exception's logs/REST message when it is a cause.
    com.linkedin.metadata.entity.validation.ValidationException metadataValidationException =
        findFirstThrowableCauseOfClass(
            exception, com.linkedin.metadata.entity.validation.ValidationException.class);
    if (metadataValidationException != null) {
      log.error(
          "Failed to execute: {}",
          metadataValidationException.getValidationExceptionCollection(),
          metadataValidationException);
      // getMessage() may be the collection dump (payload and actor); only validator text goes out.
      ValidationExceptionCollection collection =
          metadataValidationException.getValidationExceptionCollection();
      String userFacingMessage =
          collection != null
              ? collection.getCollectiveMessage()
              : metadataValidationException.getMessage();
      boolean hasValidatorMessage = userFacingMessage != null && !userFacingMessage.isEmpty();
      String message = hasValidatorMessage ? userFacingMessage : DEFAULT_ERROR_MESSAGE;
      // Authorization failures are 403 without the marker, as in the OpenAPI handler.
      if (collection != null
          && collection.getSubTypes().contains(ValidationSubType.AUTHORIZATION)) {
        return completedResult(message, DataHubGraphQLErrorCode.UNAUTHORIZED, path, sourceLocation);
      }
      return completedResult(
          message,
          DataHubGraphQLErrorCode.BAD_REQUEST,
          path,
          sourceLocation,
          hasValidatorMessage ? ERROR_SOURCE_VALIDATION : null);
    }

    ValidationException validationException =
        findFirstThrowableCauseOfClass(exception, ValidationException.class);
    if (validationException != null) {
      log.error("Failed to execute", validationException);
      // VALIDATION messages are shown verbatim: only the text the caller wrote, never causes.
      String message = validationException.getMessage();
      boolean hasMessage = message != null && !message.isEmpty();
      return completedResult(
          hasMessage ? message : DEFAULT_ERROR_MESSAGE,
          DataHubGraphQLErrorCode.BAD_REQUEST,
          path,
          sourceLocation,
          hasMessage ? ERROR_SOURCE_VALIDATION : null);
    }

    IllegalArgumentException illException =
        findFirstThrowableCauseOfClass(exception, IllegalArgumentException.class);
    if (illException != null) {
      log.error("Failed to execute", illException);
      return completedResult(
          extractErrorMessage(illException),
          DataHubGraphQLErrorCode.BAD_REQUEST,
          path,
          sourceLocation);
    }

    DatabaseTransactionConflictException conflictException =
        findFirstThrowableCauseOfClass(exception, DatabaseTransactionConflictException.class);
    if (conflictException != null) {
      log.warn("Failed to execute", conflictException);
      String top = conflictException.getMessage();
      String message = (top != null && !top.isEmpty()) ? top : DEFAULT_ERROR_MESSAGE;
      return completedResult(
          message, DataHubGraphQLErrorCode.SERVICE_UNAVAILABLE, path, sourceLocation);
    }

    LineageTimeoutException lineageTimeoutException =
        findFirstThrowableCauseOfClass(exception, LineageTimeoutException.class);
    if (lineageTimeoutException != null) {
      log.warn("Lineage query timed out", lineageTimeoutException);
      return completedResult(
          extractErrorMessage(lineageTimeoutException),
          DataHubGraphQLErrorCode.DEADLINE_EXCEEDED,
          path,
          sourceLocation);
    }

    // Above IllegalStateException, which it extends: the message tells the caller to delete again.
    PartialHardDeleteException partialHardDelete =
        findFirstThrowableCauseOfClass(exception, PartialHardDeleteException.class);
    if (partialHardDelete != null) {
      log.warn("Failed to execute", partialHardDelete);
      return completedResult(
          extractErrorMessage(partialHardDelete),
          DataHubGraphQLErrorCode.CONFLICT,
          path,
          sourceLocation);
    }

    IllegalStateException illegalStateException =
        findFirstThrowableCauseOfClass(exception, IllegalStateException.class);
    if (illegalStateException != null) {
      log.error("Failed to execute", illegalStateException);
      return completedResult(
          extractErrorMessage(illegalStateException),
          DataHubGraphQLErrorCode.SERVER_ERROR,
          path,
          sourceLocation);
    }

    ActorAccessException actorAccessException =
        findFirstThrowableCauseOfClass(exception, ActorAccessException.class);
    if (actorAccessException != null) {
      log.error("Failed to execute", actorAccessException);
      return completedResult(
          extractErrorMessage(actorAccessException),
          DataHubGraphQLErrorCode.UNAUTHORIZED,
          path,
          sourceLocation);
    }

    RuntimeException runtimeException =
        findFirstThrowableCauseOfClass(exception, RuntimeException.class);
    if (runtimeException != null) {
      log.error("Failed to execute", runtimeException);
      return completedResult(
          extractErrorMessage(runtimeException),
          DataHubGraphQLErrorCode.SERVER_ERROR,
          path,
          sourceLocation);
    }

    log.error("Failed to execute", exception);
    return completedResult(
        DEFAULT_ERROR_MESSAGE, DataHubGraphQLErrorCode.SERVER_ERROR, path, sourceLocation);
  }

  private static <T extends Throwable> T findFirstThrowableCauseOfClass(
      Throwable throwable, Class<T> clazz) {
    while (throwable != null) {
      if (clazz.isInstance(throwable)) {
        return clazz.cast(throwable);
      }
      Throwable cause = throwable.getCause();
      if (cause == null || cause == throwable) {
        break;
      }
      throwable = cause;
    }
    return null;
  }

  private CompletableFuture<DataFetcherExceptionHandlerResult> completedResult(
      String message,
      DataHubGraphQLErrorCode errorCode,
      ResultPath path,
      SourceLocation sourceLocation) {
    return completedResult(message, errorCode, path, sourceLocation, null);
  }

  private CompletableFuture<DataFetcherExceptionHandlerResult> completedResult(
      String message,
      DataHubGraphQLErrorCode errorCode,
      ResultPath path,
      SourceLocation sourceLocation,
      String errorSource) {
    DataHubGraphQLError error =
        new DataHubGraphQLError(message, path, sourceLocation, errorCode, errorSource);
    return CompletableFuture.completedFuture(
        DataFetcherExceptionHandlerResult.newResult().error(error).build());
  }

  /**
   * Extracts a comprehensive error message including root cause information. Walks the exception
   * chain to find the deepest cause with a meaningful message.
   *
   * @param exception The exception to extract messages from
   * @return A message containing both the exception message and root cause messages
   */
  private String extractErrorMessage(Throwable exception) {
    StringBuilder message = new StringBuilder();

    String topLevelMessage = exception.getMessage();
    if (topLevelMessage != null && !topLevelMessage.isEmpty()) {
      message.append(topLevelMessage);
    }

    Throwable cause = exception.getCause();
    List<String> causeMessages = new ArrayList<>();

    while (cause != null && cause != cause.getCause()) {
      String causeMessage = cause.getMessage();
      if (causeMessage != null
          && !causeMessage.isEmpty()
          && !causeMessage.equals(topLevelMessage)
          && !causeMessages.contains(causeMessage)) {
        causeMessages.add(causeMessage);
      }
      cause = cause.getCause();
    }

    if (!causeMessages.isEmpty()) {
      if (message.length() > 0) {
        message.append(". ");
      }
      message.append("Root cause: ");
      message.append(String.join(". ", causeMessages));
    }

    return message.length() > 0 ? message.toString() : DEFAULT_ERROR_MESSAGE;
  }
}
