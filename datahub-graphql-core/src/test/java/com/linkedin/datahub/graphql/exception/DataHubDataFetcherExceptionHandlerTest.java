package com.linkedin.datahub.graphql.exception;

import static org.testng.Assert.*;

import com.datahub.context.OperationFingerprint;
import com.datahub.util.exception.DatabaseTransactionConflictException;
import com.linkedin.common.Owner;
import com.linkedin.common.OwnerArray;
import com.linkedin.common.Ownership;
import com.linkedin.common.OwnershipType;
import com.linkedin.common.urn.UrnUtils;
import com.linkedin.events.metadata.ChangeType;
import com.linkedin.metadata.aspect.AspectRetriever;
import com.linkedin.metadata.aspect.RetrieverContext;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.batch.ChangeMCP;
import com.linkedin.metadata.aspect.plugins.config.AspectPluginConfig;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.validation.RetiredEntityReferenceValidator;
import com.linkedin.metadata.entity.GraphReferenceLimitExceededException;
import com.linkedin.metadata.entity.validation.RetiredNameException;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.graph.LineageTimeoutException;
import com.linkedin.metadata.models.registry.EntityRegistry;
import com.linkedin.metadata.search.QueryEmbeddingException;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateFailClosedException;
import com.linkedin.metadata.search.elasticsearch.query.template.SearchTemplateNoAnchorException;
import com.linkedin.metadata.service.async.delete.PartialHardDeleteException;
import com.linkedin.metadata.utils.RetiredNamesForTests;
import graphql.execution.DataFetcherExceptionHandlerParameters;
import graphql.execution.DataFetcherExceptionHandlerResult;
import graphql.execution.ResultPath;
import graphql.language.SourceLocation;
import io.datahubproject.metadata.exception.ActorAccessException;
import io.datahubproject.test.metadata.context.TestOperationContexts;
import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import org.mockito.Mockito;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class DataHubDataFetcherExceptionHandlerTest {

  private DataHubDataFetcherExceptionHandler handler;
  private DataFetcherExceptionHandlerParameters mockParameters;
  private SourceLocation mockSourceLocation;
  private ResultPath mockPath;

  @BeforeMethod
  public void setup() {
    handler = new DataHubDataFetcherExceptionHandler();
    mockParameters = Mockito.mock(DataFetcherExceptionHandlerParameters.class);
    mockSourceLocation = Mockito.mock(SourceLocation.class);
    mockPath = Mockito.mock(ResultPath.class);

    Mockito.when(mockParameters.getSourceLocation()).thenReturn(mockSourceLocation);
    Mockito.when(mockParameters.getPath()).thenReturn(mockPath);
  }

  @Test
  public void testHandleIllegalArgumentException() throws ExecutionException, InterruptedException {
    IllegalArgumentException exception = new IllegalArgumentException("Invalid argument");
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Invalid argument");
    assertEquals(error.getErrorCode(), 400);
  }

  @Test
  public void testHandleIllegalStateException() throws ExecutionException, InterruptedException {
    IllegalStateException exception = new IllegalStateException("Invalid state");
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Invalid state");
    assertEquals(error.getErrorCode(), 500);
  }

  @Test
  public void testHandleDataHubGraphQLException() throws ExecutionException, InterruptedException {
    DataHubGraphQLException exception =
        new DataHubGraphQLException("GraphQL error", DataHubGraphQLErrorCode.NOT_FOUND);
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "GraphQL error");
    assertEquals(error.getErrorCode(), 404);
  }

  @Test
  public void testHandleDataHubGraphQLExceptionUnauthorized()
      throws ExecutionException, InterruptedException {
    DataHubGraphQLException exception =
        new DataHubGraphQLException("Unauthorized access", DataHubGraphQLErrorCode.UNAUTHORIZED);
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Unauthorized access");
    assertEquals(error.getErrorCode(), 403);
  }

  @Test
  public void testHandleActorAccessExceptionUnauthorized()
      throws ExecutionException, InterruptedException {
    ActorAccessException exception = new ActorAccessException("Actor is not authorized");
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Actor is not authorized");
    assertEquals(error.getErrorCode(), 403);
  }

  @Test
  public void testHandleDataHubGraphQLExceptionConflict()
      throws ExecutionException, InterruptedException {
    DataHubGraphQLException exception =
        new DataHubGraphQLException("Resource conflict", DataHubGraphQLErrorCode.CONFLICT);
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Resource conflict");
    assertEquals(error.getErrorCode(), 409);
  }

  @Test
  public void testHandleValidationException() throws ExecutionException, InterruptedException {
    ValidationException exception = new ValidationException("Validation failed");
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Validation failed");
    assertEquals(error.getErrorCode(), 400);
  }

  @Test
  public void testHandleRuntimeException() throws ExecutionException, InterruptedException {
    RuntimeException exception = new RuntimeException("Runtime error");
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Runtime error");
    assertEquals(error.getErrorCode(), 500);
  }

  @Test
  public void testHandleNestedIllegalArgumentException()
      throws ExecutionException, InterruptedException {
    IllegalArgumentException cause = new IllegalArgumentException("Nested invalid argument");
    RuntimeException wrapper = new RuntimeException("Wrapper exception", cause);
    Mockito.when(mockParameters.getException()).thenReturn(wrapper);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Nested invalid argument");
    assertEquals(error.getErrorCode(), 400);
  }

  @Test
  public void testHandleNestedIllegalStateException()
      throws ExecutionException, InterruptedException {
    IllegalStateException cause = new IllegalStateException("Nested state error");
    RuntimeException wrapper = new RuntimeException("Wrapper exception", cause);
    Mockito.when(mockParameters.getException()).thenReturn(wrapper);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Nested state error");
    assertEquals(error.getErrorCode(), 500);
  }

  @Test
  public void testHandleWrappedGraphReferenceLimitRefusalIsBadRequest()
      throws ExecutionException, InterruptedException {
    GraphReferenceLimitExceededException refusal =
        new GraphReferenceLimitExceededException(UrnUtils.getUrn("urn:li:tag:t"), 101, 100);
    RuntimeException wrapper =
        new RuntimeException("Failed to perform delete against tag with urn urn:li:tag:t", refusal);
    Mockito.when(mockParameters.getException()).thenReturn(wrapper);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), refusal.getMessage());
    assertEquals(error.getErrorCode(), 400);
  }

  @Test
  public void testHandleWrappedPartialHardDeleteIsConflict()
      throws ExecutionException, InterruptedException {
    PartialHardDeleteException partial =
        new PartialHardDeleteException(UrnUtils.getUrn("urn:li:tag:t"));
    RuntimeException wrapper =
        new RuntimeException("Failed to perform delete against tag with urn urn:li:tag:t", partial);
    Mockito.when(mockParameters.getException()).thenReturn(wrapper);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), partial.getMessage());
    assertEquals(error.getErrorCode(), 409);
  }

  @Test
  public void testHandleNestedDataHubGraphQLException()
      throws ExecutionException, InterruptedException {
    DataHubGraphQLException cause =
        new DataHubGraphQLException("Nested GraphQL error", DataHubGraphQLErrorCode.UNAUTHORIZED);
    RuntimeException wrapper = new RuntimeException("Wrapper exception", cause);
    Mockito.when(mockParameters.getException()).thenReturn(wrapper);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Nested GraphQL error");
    assertEquals(error.getErrorCode(), 403);
  }

  @Test
  public void testHandleNestedValidationException()
      throws ExecutionException, InterruptedException {
    ValidationException cause = new ValidationException("Nested validation failed");
    RuntimeException wrapper = new RuntimeException("Wrapper exception", cause);
    Mockito.when(mockParameters.getException()).thenReturn(wrapper);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Nested validation failed");
    assertEquals(error.getErrorCode(), 400);
  }

  @Test
  public void testHandleUnknownException() throws ExecutionException, InterruptedException {
    Exception exception = new Exception("Unknown error");
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "An unknown error occurred.");
    assertEquals(error.getErrorCode(), 500);
  }

  @Test
  public void testHandleRuntimeExceptionWithNullMessage()
      throws ExecutionException, InterruptedException {
    RuntimeException exception = new RuntimeException((String) null);
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "An unknown error occurred.");
    assertEquals(error.getErrorCode(), 500);
  }

  @Test
  public void testPriorityOrderOfExceptionHandling()
      throws ExecutionException, InterruptedException {
    // DataHubGraphQLException should take priority over IllegalArgumentException
    DataHubGraphQLException dataHubException =
        new DataHubGraphQLException("DataHub error", DataHubGraphQLErrorCode.CONFLICT);
    IllegalArgumentException illegalArgException =
        new IllegalArgumentException("Illegal arg", dataHubException);
    Mockito.when(mockParameters.getException()).thenReturn(illegalArgException);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "DataHub error");
    assertEquals(error.getErrorCode(), 409);
  }

  @Test
  public void testComplexNestedExceptionHierarchy()
      throws ExecutionException, InterruptedException {
    // Create a complex nested exception hierarchy
    ValidationException validationCause = new ValidationException("Validation error");
    IllegalStateException illegalStateCause =
        new IllegalStateException("State error", validationCause);
    DataHubGraphQLException graphQLCause =
        new DataHubGraphQLException("GraphQL error", DataHubGraphQLErrorCode.UNAUTHORIZED);
    IllegalArgumentException illegalArgCause =
        new IllegalArgumentException("Argument error", graphQLCause);
    RuntimeException topLevelException = new RuntimeException("Top level", illegalArgCause);

    Mockito.when(mockParameters.getException()).thenReturn(topLevelException);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    // DataHubGraphQLException should be found and used
    assertEquals(error.getMessage(), "GraphQL error");
    assertEquals(error.getErrorCode(), 403);
  }

  @Test
  public void testMultipleValidationExceptionsInChain()
      throws ExecutionException, InterruptedException {
    ValidationException deepValidation = new ValidationException("Deep validation error");
    IllegalStateException middleException =
        new IllegalStateException("Middle error", deepValidation);
    ValidationException topValidation =
        new ValidationException("Top validation error", middleException);

    Mockito.when(mockParameters.getException()).thenReturn(topValidation);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    // The outermost ValidationException's own text only: the IllegalStateException in the middle
    // is internal and VALIDATION messages are shown verbatim.
    assertEquals(error.getMessage(), "Top validation error");
    assertEquals(error.getErrorCode(), 400);
  }

  @Test
  public void testExceptionWithNoCause() throws ExecutionException, InterruptedException {
    RuntimeException exception = new RuntimeException("No cause exception");
    // No cause set, so getCause() will return null
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "No cause exception");
    assertEquals(error.getErrorCode(), 500);
  }

  @Test
  public void testHandleExceptionWithEmptyMessage()
      throws ExecutionException, InterruptedException {
    RuntimeException exception = new RuntimeException("");
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "An unknown error occurred.");
    assertEquals(error.getErrorCode(), 500);
  }

  @Test
  public void testHandleExecutionExceptionWithNestedCause()
      throws ExecutionException, InterruptedException {
    IllegalArgumentException rootCause = new IllegalArgumentException("Root illegal argument");
    ExecutionException executionException = new ExecutionException("Execution failed", rootCause);
    Mockito.when(mockParameters.getException()).thenReturn(executionException);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    // IllegalArgumentException has no cause, so message should be exactly as is
    assertEquals(error.getMessage(), "Root illegal argument");
    assertEquals(error.getErrorCode(), 400);
  }

  @Test
  public void testExtractErrorMessageWithRootCause()
      throws ExecutionException, InterruptedException {
    // Simulating the real-world scenario from the issue: TimeoutException wrapped in
    // RuntimeException
    java.util.concurrent.TimeoutException rootCause =
        new java.util.concurrent.TimeoutException("Connection lease request time out");
    RuntimeException wrappedException =
        new RuntimeException(
            "Failed to execute search: entity types null, query *, filters: [{ and: [{ field: \"removed\", values: [true], negated: true, condition: EQUAL }] }], start: null, count: 3000",
            rootCause);
    Mockito.when(mockParameters.getException()).thenReturn(wrappedException);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    // Verify the message includes both the wrapper message and root cause
    assertTrue(error.getMessage().contains("Failed to execute search"));
    assertTrue(error.getMessage().contains("Connection lease request time out"));
    assertTrue(error.getMessage().contains("Root cause"));
    assertEquals(error.getErrorCode(), 500);
  }

  @Test
  public void testExtractErrorMessageWithDeepNesting()
      throws ExecutionException, InterruptedException {
    // Create a deeply nested exception chain with different messages at each level
    Exception level3 = new Exception("Database connection failed");
    RuntimeException level2 = new RuntimeException("Query execution failed", level3);
    RuntimeException level1 =
        new RuntimeException("Failed to execute search: query *, count: 100", level2);
    Mockito.when(mockParameters.getException()).thenReturn(level1);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    String message = error.getMessage();
    // Verify all messages in the chain are included
    assertTrue(message.contains("Failed to execute search"));
    assertTrue(message.contains("Query execution failed"));
    assertTrue(message.contains("Database connection failed"));
    assertTrue(message.contains("Root cause"));
    assertEquals(error.getErrorCode(), 500);
  }

  @Test
  public void testExtractErrorMessageWithDuplicateMessages()
      throws ExecutionException, InterruptedException {
    // Test that duplicate messages in the exception chain are deduplicated
    RuntimeException level2 = new RuntimeException("Connection timeout");
    RuntimeException level1 = new RuntimeException("Connection timeout", level2);
    Mockito.when(mockParameters.getException()).thenReturn(level1);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    // The message should appear only once, not duplicated
    String message = error.getMessage();
    int firstIndex = message.indexOf("Connection timeout");
    int lastIndex = message.lastIndexOf("Connection timeout");
    assertEquals(
        firstIndex, lastIndex, "Duplicate message should be deduplicated, but found: " + message);
  }

  @Test
  public void testExtractErrorMessageWithNullAndEmptyMessages()
      throws ExecutionException, InterruptedException {
    // Test handling of null and empty messages in the exception chain
    Exception level3 = new Exception((String) null);
    RuntimeException level2 = new RuntimeException("", level3);
    RuntimeException level1 = new RuntimeException("Valid error message", level2);
    Mockito.when(mockParameters.getException()).thenReturn(level1);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    // Should only include the valid error message, skipping null and empty
    assertEquals(error.getMessage(), "Valid error message");
    assertEquals(error.getErrorCode(), 500);
  }

  @Test
  public void testExtractErrorMessageWithCircularReference()
      throws ExecutionException, InterruptedException {
    // Create an exception with a circular reference (cause points to itself)
    RuntimeException exception = new RuntimeException("Circular exception");
    // Note: We can't actually create a true circular reference in Java, but the code should
    // handle the case where cause == cause.getCause() by checking that condition
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Circular exception");
    assertEquals(error.getErrorCode(), 500);
  }

  @Test
  public void testExtractErrorMessagePreservesOriginalBehaviorForSimpleExceptions()
      throws ExecutionException, InterruptedException {
    // Verify that exceptions without a cause still work as before
    IllegalArgumentException exception = new IllegalArgumentException("Simple validation error");
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Simple validation error");
    assertEquals(error.getErrorCode(), 400);
  }

  @Test
  public void testExtractErrorMessageWithDataHubGraphQLExceptionAndCause()
      throws ExecutionException, InterruptedException {
    // Test that DataHubGraphQLException also includes root cause
    IllegalStateException rootCause = new IllegalStateException("State is invalid");
    DataHubGraphQLException exception =
        new DataHubGraphQLException(
            "Operation not permitted", DataHubGraphQLErrorCode.UNAUTHORIZED, rootCause);
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertTrue(error.getMessage().contains("Operation not permitted"));
    assertTrue(error.getMessage().contains("State is invalid"));
    assertTrue(error.getMessage().contains("Root cause"));
    assertEquals(error.getErrorCode(), 403);
  }

  @Test
  public void testValidationExceptionMessageExcludesCause()
      throws ExecutionException, InterruptedException {
    // VALIDATION-marked messages are shown verbatim, so the cause's text is left out.
    IllegalArgumentException rootCause = new IllegalArgumentException("Field 'email' is required");
    ValidationException exception = new ValidationException("Validation failed", rootCause);
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Validation failed");
    assertEquals(error.getErrorCode(), 400);
  }

  @Test
  public void testHandleDatabaseTransactionConflictException()
      throws ExecutionException, InterruptedException {
    SQLException sql = new SQLException("Deadlock found when trying to get lock", "40001", 1213);
    DatabaseTransactionConflictException exception =
        new DatabaseTransactionConflictException(
            "Failed to add after 3 retries due to transaction conflict", "40001", sql);
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Failed to add after 3 retries due to transaction conflict");
    assertFalse(error.getMessage().contains("Deadlock"));
    assertEquals(error.getErrorCode(), 503);
  }

  @Test
  public void testHandleNestedDatabaseTransactionConflictException()
      throws ExecutionException, InterruptedException {
    SQLException sql = new SQLException("Deadlock found when trying to get lock", "40P01", 1213);
    DatabaseTransactionConflictException cause =
        new DatabaseTransactionConflictException(
            "Failed to add after 3 retries due to transaction conflict", "40P01", sql);
    RuntimeException wrapper = new RuntimeException("Wrapper", cause);
    Mockito.when(mockParameters.getException()).thenReturn(wrapper);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Failed to add after 3 retries due to transaction conflict");
    assertFalse(error.getMessage().contains("Deadlock"));
    assertEquals(error.getErrorCode(), 503);
  }

  @Test
  public void testValidationExceptionTakesPriorityOverDatabaseTransactionConflict()
      throws ExecutionException, InterruptedException {
    DatabaseTransactionConflictException conflict =
        new DatabaseTransactionConflictException(
            "Failed to add after 3 retries due to transaction conflict", "40001");
    ValidationException validation = new ValidationException("Validation failed", conflict);
    Mockito.when(mockParameters.getException()).thenReturn(validation);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertNotNull(result);
    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertTrue(error.getMessage().contains("Validation failed"));
    assertEquals(error.getErrorCode(), 400);
  }

  @Test
  public void testHandleLineageTimeoutException() throws ExecutionException, InterruptedException {
    LineageTimeoutException exception = new LineageTimeoutException("Lineage operation timed out");
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "Lineage operation timed out");
    assertEquals(error.getErrorCode(), 504);
  }

  @Test
  public void testHandleNestedLineageTimeoutException()
      throws ExecutionException, InterruptedException {
    // A wrapped timeout must still map to DEADLINE_EXCEEDED, not the generic RuntimeException path.
    LineageTimeoutException cause =
        new LineageTimeoutException("Slice 0 timed out after 50 seconds");
    RuntimeException wrapper = new RuntimeException("Wrapper", cause);
    Mockito.when(mockParameters.getException()).thenReturn(wrapper);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertTrue(error.getMessage().contains("Slice 0 timed out"));
    assertEquals(error.getErrorCode(), 504);
  }

  @Test
  public void testHandleQueryEmbeddingExceptionByReason()
      throws ExecutionException, InterruptedException {
    // As a resolver that wraps every failure reports a search template's vector rung that could
    // not embed the query, e.g. aggregateAcrossEntities naming the semantic template
    assertEquals(
        errorFor(embeddingFailure(QueryEmbeddingException.TIMEOUT, null)).getErrorCode(), 504);
    DataHubGraphQLError throttled =
        errorFor(embeddingFailure(QueryEmbeddingException.REJECTED, null));
    assertEquals(throttled.getErrorCode(), 503);
    assertTrue(throttled.getMessage().contains(QueryEmbeddingException.REJECTED));
    // A provider's own invalid argument is not the caller's
    assertEquals(
        errorFor(
                embeddingFailure(
                    QueryEmbeddingException.FAILED,
                    new IllegalArgumentException("Illegal character in path")))
            .getErrorCode(),
        500);
  }

  @Test
  public void testHandleSearchTemplateNoAnchorExceptionAsBadRequest()
      throws ExecutionException, InterruptedException {
    // A similarity search whose anchor the request cannot use, as a resolver that wraps every
    // failure reports it
    SearchTemplateNoAnchorException noAnchor =
        new SearchTemplateNoAnchorException(
            "Search template urn:li:searchTemplate:similarity finds similar entities, and the query"
                + " is not an entity URN");
    DataHubGraphQLError error =
        errorFor(new RuntimeException("Failed to search documents", noAnchor));

    assertEquals(error.getErrorCode(), 400);
    assertTrue(error.getMessage().contains("the query is not an entity URN"));
    // Ahead of the DataHubGraphQLException branch: a typed server error that carries the unusable
    // anchor, as a failed keyword fallback does, is the caller's error too
    assertEquals(
        errorFor(
                new DataHubGraphQLException(
                    "Search failed", DataHubGraphQLErrorCode.SERVER_ERROR, noAnchor))
            .getErrorCode(),
        400);
  }

  private DataHubGraphQLError errorFor(Throwable exception)
      throws ExecutionException, InterruptedException {
    Mockito.when(mockParameters.getException()).thenReturn(exception);
    return (DataHubGraphQLError) handler.handleException(mockParameters).get().getErrors().get(0);
  }

  private static RuntimeException embeddingFailure(String reason, Throwable cause) {
    return new RuntimeException(
        "Failed to execute aggregate across entities",
        new SearchTemplateFailClosedException(
            "Search template urn:li:searchTemplate:semantic failed to retrieve by vector",
            new QueryEmbeddingException(reason, cause)));
  }

  private static BatchItem mockBatchItem() {
    BatchItem item = Mockito.mock(BatchItem.class);
    Mockito.when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    Mockito.when(item.getUrn())
        .thenReturn(UrnUtils.getUrn("urn:li:dataset:(urn:li:dataPlatform:hive,handler_test,PROD)"));
    Mockito.when(item.getAspectName()).thenReturn("datasetProperties");
    return item;
  }

  @Test
  public void testHandleMetadataValidationExceptionMarksValidationSource()
      throws ExecutionException, InterruptedException {
    ValidationExceptionCollection collection = ValidationExceptionCollection.newCollection();
    collection.addException(mockBatchItem(), "At least one rule is required.");
    com.linkedin.metadata.entity.validation.ValidationException exception =
        new com.linkedin.metadata.entity.validation.ValidationException(collection);
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertTrue(error.getMessage().contains("At least one rule is required."));
    assertEquals(error.getErrorCode(), 400);
    assertEquals(error.getExtensions().get("errorSource"), "VALIDATION");
  }

  @Test
  public void testHandleMetadataValidationExceptionAuthorizationSubtypeIs403()
      throws ExecutionException, InterruptedException {
    ValidationExceptionCollection collection = ValidationExceptionCollection.newCollection();
    collection.addException(
        AspectValidationException.forAuth(mockBatchItem(), "Not authorized to modify this aspect"));
    com.linkedin.metadata.entity.validation.ValidationException exception =
        new com.linkedin.metadata.entity.validation.ValidationException(collection);
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    // Authorization-subtype validator failures are permission errors: 403, no VALIDATION marker.
    assertEquals(error.getErrorCode(), 403);
    assertTrue(error.getMessage().contains("Not authorized to modify this aspect"));
    assertEquals(error.getExtensions().get("errorSource"), null);
  }

  @Test
  public void testHandleMetadataValidationExceptionWithoutMessageFallsBack()
      throws ExecutionException, InterruptedException {
    // Not every construction path supplies a message (e.g. ValidationApiUtils wraps an
    // IllegalArgumentException whose getMessage() can be null). GraphQL's `message` is non-null,
    // and a placeholder must not be marked as real validator text.
    com.linkedin.metadata.entity.validation.ValidationException exception =
        new com.linkedin.metadata.entity.validation.ValidationException((String) null);
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "An unknown error occurred.");
    assertEquals(error.getErrorCode(), 400);
    assertEquals(error.getExtensions().get("errorSource"), null);
  }

  @Test
  public void testHandleMetadataValidationExceptionWithBlankValidatorMessages()
      throws ExecutionException, InterruptedException {
    ValidationExceptionCollection collection = ValidationExceptionCollection.newCollection();
    collection.addException(mockBatchItem(), "");
    com.linkedin.metadata.entity.validation.ValidationException exception =
        new com.linkedin.metadata.entity.validation.ValidationException(collection);
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    assertEquals(result.getErrors().size(), 1);
    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    // ValidationException.getMessage() falls back to the collection dump for logs/REST, but the
    // client must never see it: the handler reads the collection's user-facing text, finds none,
    // and degrades to the generic message without the VALIDATION marker.
    assertTrue(exception.getMessage().contains("Failed to validate MCP due to:"));
    assertEquals(error.getMessage(), "An unknown error occurred.");
    assertFalse(error.getMessage().contains("ValidationExceptionCollection"));
    assertEquals(error.getErrorCode(), 400);
    assertEquals(error.getExtensions().get("errorSource"), null);
  }

  @Test
  public void testHandleMetadataValidationExceptionFilterSubTypeNotSurfaced()
      throws ExecutionException, InterruptedException {
    ValidationExceptionCollection collection = ValidationExceptionCollection.newCollection();
    collection.addException(
        AspectValidationException.forFilter(
            mockBatchItem(), "Dropping write per precondition header If-None-Match: *"));
    com.linkedin.metadata.entity.validation.ValidationException exception =
        new com.linkedin.metadata.entity.validation.ValidationException(collection);
    Mockito.when(mockParameters.getException()).thenReturn(exception);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    // FILTER text describes an internal drop, not something the user did wrong - it stays in the
    // logs/REST message and the client degrades to its own default.
    assertTrue(exception.getMessage().contains("If-None-Match"));
    assertEquals(error.getMessage(), "An unknown error occurred.");
    assertEquals(error.getExtensions().get("errorSource"), null);
  }

  @Test
  public void testWrappedMetadataValidationExceptionDoesNotLeakLogsMessage()
      throws ExecutionException, InterruptedException {
    // A metadata-io ValidationException wrapped in the graphql-layer one must still be answered
    // with the collection's user-facing text, never its logs/REST message.
    ValidationExceptionCollection collection = ValidationExceptionCollection.newCollection();
    collection.addException(mockBatchItem(), "At least one rule is required.");
    collection.addException(
        AspectValidationException.forFilter(
            mockBatchItem(), "Dropping write per precondition header If-None-Match: *"));
    com.linkedin.metadata.entity.validation.ValidationException cause =
        new com.linkedin.metadata.entity.validation.ValidationException(collection);
    ValidationException wrapper = new ValidationException("Failed to ingest proposal", cause);
    Mockito.when(mockParameters.getException()).thenReturn(wrapper);

    DataFetcherExceptionHandlerResult result = handler.handleException(mockParameters).get();

    DataHubGraphQLError error = (DataHubGraphQLError) result.getErrors().get(0);
    assertEquals(error.getMessage(), "At least one rule is required.");
    assertFalse(error.getMessage().contains("If-None-Match"));
    assertFalse(error.getMessage().contains("ValidationExceptionCollection"));
    assertEquals(error.getErrorCode(), 400);
    assertEquals(error.getExtensions().get("errorSource"), "VALIDATION");
  }

  private DataHubGraphQLError handle(Throwable exception)
      throws ExecutionException, InterruptedException {
    Mockito.when(mockParameters.getException()).thenReturn(exception);
    return (DataHubGraphQLError) handler.handleException(mockParameters).get().getErrors().get(0);
  }

  private static com.linkedin.metadata.entity.validation.ValidationException metadataValidation(
      AspectValidationException... exceptions) {
    ValidationExceptionCollection collection = ValidationExceptionCollection.newCollection();
    for (AspectValidationException e : exceptions) {
      collection.addException(e);
    }
    return new com.linkedin.metadata.entity.validation.ValidationException(collection);
  }

  @Test
  public void testResolverWrapperDoesNotChangeClassification()
      throws ExecutionException, InterruptedException {
    // Resolvers wrap failures in "Failed to perform update against input ..." RuntimeExceptions
    // (graphql-java adds a CompletionException); the cause walk must classify them as unwrapped,
    // so resolvers need no rethrows or exception mapping of their own.
    List<Exception> causes =
        List.of(
            new AuthorizationException("Unauthorized to perform this action."),
            new IllegalArgumentException("Invalid urn"),
            metadataValidation(
                AspectValidationException.forItem(mockBatchItem(), "First rule failed."),
                AspectValidationException.forItem(mockBatchItem(), "Second rule failed.")),
            metadataValidation(
                AspectValidationException.forAuth(
                    mockBatchItem(), "Not authorized to modify this aspect")));
    for (Exception cause : causes) {
      DataHubGraphQLError direct = handle(cause);
      DataHubGraphQLError wrapped =
          handle(
              new CompletionException(
                  new RuntimeException("Failed to perform update against input {}", cause)));
      assertEquals(wrapped.getErrorCode(), direct.getErrorCode(), cause.toString());
      assertEquals(wrapped.getMessage(), direct.getMessage(), cause.toString());
      assertEquals(wrapped.getExtensions(), direct.getExtensions(), cause.toString());
    }
  }

  @Test
  public void testGraphQLValidationExceptionDoesNotSurfaceCauseText()
      throws ExecutionException, InterruptedException {
    // VALIDATION-marked messages are shown verbatim, so only the caller's own text may appear.
    DataHubGraphQLError error =
        handle(
            new ValidationException(
                "Invalid input", new RuntimeException("connection refused: db-internal:5432")));

    assertEquals(error.getMessage(), "Invalid input");
    assertEquals(error.getErrorCode(), 400);
    assertEquals(error.getExtensions().get("errorSource"), "VALIDATION");
  }

  @Test
  public void testHandleVersionSnapshotExceptionMapsCodeToErrorCode() throws Exception {
    final Object[][] cases = {
      {VersionSnapshotException.Code.NOT_FOUND, 404},
      {VersionSnapshotException.Code.LABEL_EXISTS, 409},
      {VersionSnapshotException.Code.NOT_LIVE, 400},
      {VersionSnapshotException.Code.SNAPSHOT_TOO_LARGE, 400},
      {VersionSnapshotException.Code.FEATURE_DISABLED, 400},
      {VersionSnapshotException.Code.CREATE_LIMIT_REACHED, 503},
      {VersionSnapshotException.Code.INVALID_SNAPSHOT_POLICY, 500},
    };
    for (Object[] c : cases) {
      final VersionSnapshotException exception =
          new VersionSnapshotException((VersionSnapshotException.Code) c[0], "refused");
      // A resolver's async wrapper puts the failure under a CompletionException.
      Mockito.when(mockParameters.getException()).thenReturn(new CompletionException(exception));

      final DataHubGraphQLError error =
          (DataHubGraphQLError) handler.handleException(mockParameters).get().getErrors().get(0);

      assertEquals(error.getErrorCode(), c[1], String.valueOf(c[0]));
      assertTrue(error.getMessage().startsWith(c[0].toString()), error.getMessage());
    }
  }

  @Test
  public void testHandleVersionSnapshotExceptionFlagsRetryable() throws Exception {
    final Object[][] cases = {
      {VersionSnapshotException.Code.STALE_LATEST, true},
      {VersionSnapshotException.Code.HEAD_MODIFIED, true},
      {VersionSnapshotException.Code.CREATE_LIMIT_REACHED, true},
      {VersionSnapshotException.Code.NOT_FOUND, false},
    };
    for (Object[] c : cases) {
      Mockito.when(mockParameters.getException())
          .thenReturn(new VersionSnapshotException((VersionSnapshotException.Code) c[0], "moved"));

      final DataHubGraphQLError error =
          (DataHubGraphQLError) handler.handleException(mockParameters).get().getErrors().get(0);

      assertEquals(error.getMessage().endsWith("(retryable)"), c[1], error.getMessage());
    }
  }

  @Test
  public void testHandleVersionSnapshotExceptionPutsCodeAndRetryableInExtensions()
      throws Exception {
    Mockito.when(mockParameters.getException())
        .thenReturn(
            new VersionSnapshotException(VersionSnapshotException.Code.STALE_LATEST, "moved"));

    final DataHubGraphQLError error =
        (DataHubGraphQLError) handler.handleException(mockParameters).get().getErrors().get(0);

    assertEquals(error.getExtensions().get("code"), 409);
    assertEquals(error.getExtensions().get("versionSnapshotCode"), "STALE_LATEST");
    assertEquals(error.getExtensions().get("retryable"), true);

    Mockito.when(mockParameters.getException())
        .thenReturn(
            new VersionSnapshotException(VersionSnapshotException.Code.LABEL_EXISTS, "taken"));

    final DataHubGraphQLError labelError =
        (DataHubGraphQLError) handler.handleException(mockParameters).get().getErrors().get(0);

    assertEquals(labelError.getExtensions().get("versionSnapshotCode"), "LABEL_EXISTS");
    assertEquals(labelError.getExtensions().get("retryable"), false);
  }

  @Test
  public void testWriteAddingReferenceToRetiredTypeIsABadRequestNamingIt()
      throws ExecutionException, InterruptedException {
    EntityRegistry registry = Mockito.spy(TestOperationContexts.defaultEntityRegistry());
    Mockito.doReturn(RetiredNamesForTests.TOMBSTONE).when(registry).getRetiredNames();
    AspectRetriever aspectRetriever = Mockito.mock(AspectRetriever.class);
    Mockito.when(aspectRetriever.getEntityRegistry()).thenReturn(registry);
    RetrieverContext retrieverContext = Mockito.mock(RetrieverContext.class);
    Mockito.when(retrieverContext.getAspectRetriever()).thenReturn(aspectRetriever);
    ChangeMCP item = Mockito.mock(ChangeMCP.class);
    Mockito.when(item.getUrn()).thenReturn(UrnUtils.getUrn(RetiredNamesForTests.DATASET_URN));
    Mockito.when(item.getAspectName()).thenReturn("ownership");
    Mockito.when(item.getChangeType()).thenReturn(ChangeType.UPSERT);
    Mockito.when(item.getRecordTemplate())
        .thenReturn(
            new Ownership()
                .setOwners(
                    new OwnerArray(
                        List.of(
                            new Owner()
                                .setOwner(UrnUtils.getUrn(RetiredNamesForTests.RETIRED_ENTITY_URN))
                                .setType(OwnershipType.DATAOWNER)))));
    ValidationExceptionCollection rejected = ValidationExceptionCollection.newCollection();
    new RetiredEntityReferenceValidator()
        .setConfig(
            AspectPluginConfig.builder()
                .className(RetiredEntityReferenceValidator.class.getName())
                .enabled(true)
                .supportedOperations(List.of("UPSERT"))
                .supportedEntityAspectNames(List.of(AspectPluginConfig.EntityAspectName.ALL))
                .build())
        .validatePreCommit(OperationFingerprint.EMPTY, List.of(item), retrieverContext)
        .forEach(rejected::addException);
    // Resolvers wrap the ingest failure, as they do any other validation failure.
    Mockito.when(mockParameters.getException())
        .thenReturn(
            new RuntimeException(
                "Failed to update the entity",
                new com.linkedin.metadata.entity.validation.ValidationException(rejected)));

    DataHubGraphQLError error =
        (DataHubGraphQLError) handler.handleException(mockParameters).get().getErrors().get(0);

    assertEquals(error.getErrorCode(), 400);
    assertTrue(
        error.getMessage().contains(RetiredNamesForTests.RETIRED_ENTITY_URN), error.getMessage());
  }

  @Test
  public void testRetiredNameWriteIsABadRequestSayingItWasRetired()
      throws ExecutionException, InterruptedException {
    // Resolvers wrap the ingest failure, as they do any other validation failure.
    for (RetiredNameException retired :
        List.of(
            new RetiredNameException("oldThing", null),
            new RetiredNameException("dataset", "chartInfo"))) {
      Mockito.when(mockParameters.getException())
          .thenReturn(new RuntimeException("Failed to update the entity", retired));

      DataHubGraphQLError error =
          (DataHubGraphQLError) handler.handleException(mockParameters).get().getErrors().get(0);
      assertEquals(error.getErrorCode(), 400);
      assertEquals(error.getMessage(), retired.getMessage());
      assertTrue(error.getMessage().contains("retired"), error.getMessage());
    }
  }
}
