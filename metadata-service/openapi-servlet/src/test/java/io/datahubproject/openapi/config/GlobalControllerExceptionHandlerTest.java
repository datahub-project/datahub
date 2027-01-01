package io.datahubproject.openapi.config;

import static org.mockito.Mockito.*;
import static org.testng.Assert.*;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.datahub.util.exception.DatabaseTransactionConflictException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.linkedin.metadata.aspect.batch.BatchItem;
import com.linkedin.metadata.aspect.plugins.validation.AspectValidationException;
import com.linkedin.metadata.aspect.plugins.validation.ValidationExceptionCollection;
import com.linkedin.metadata.aspect.plugins.validation.ValidationSubType;
import com.linkedin.metadata.dao.throttle.APIThrottleException;
import com.linkedin.metadata.entity.validation.RetiredNameException;
import com.linkedin.metadata.entity.validation.ValidationException;
import com.linkedin.metadata.entity.versioning.VersionSnapshotException;
import com.linkedin.metadata.throttle.ThrottleMechanismType;
import com.linkedin.metadata.throttle.ThrottleResponseHeaders;
import com.linkedin.metadata.throttle.ThrottleResponseSource;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import graphql.parser.InvalidSyntaxException;
import io.datahubproject.metadata.exception.ActorAccessException;
import io.datahubproject.openapi.exception.InvalidUrnException;
import io.datahubproject.openapi.exception.UnauthorizedException;
import io.datahubproject.openapi.exception.UnprocessableEntityException;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.lang.reflect.Field;
import java.util.Map;
import java.util.Set;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.slf4j.LoggerFactory;
import org.springframework.core.MethodParameter;
import org.springframework.core.convert.ConversionFailedException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpInputMessage;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MissingPathVariableException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.context.request.async.AsyncRequestTimeoutException;
import org.springframework.web.servlet.HandlerMapping;
import org.springframework.web.servlet.NoHandlerFoundException;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

public class GlobalControllerExceptionHandlerTest {

  @InjectMocks private GlobalControllerExceptionHandler exceptionHandler;

  @Mock private HttpServletRequest mockRequest;

  @Mock private HttpServletResponse mockResponse;

  @BeforeMethod
  public void setUp() {
    MockitoAnnotations.openMocks(this);
    exceptionHandler = new GlobalControllerExceptionHandler();
  }

  @Test
  public void testInit() {
    // Test that init method runs without exception
    exceptionHandler.init();
    // No assertions needed, just verify it doesn't throw
  }

  @Test
  public void testHandleConversionFailedException() {
    ConversionFailedException ex = mock(ConversionFailedException.class);
    when(ex.getMessage()).thenReturn("Conversion failed");

    ResponseEntity<String> response = exceptionHandler.handleConflict(ex);

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    assertEquals(response.getBody(), "Conversion failed");
  }

  @Test
  public void testHandleIllegalArgumentException() {
    IllegalArgumentException ex = new IllegalArgumentException("Invalid argument");

    ResponseEntity<Map<String, String>> response =
        GlobalControllerExceptionHandler.handleUrnException(ex);

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Invalid argument");
  }

  @Test
  public void testHandleMissingRequestParameterIsBadRequest() {
    MissingServletRequestParameterException ex =
        new MissingServletRequestParameterException("entityType", "String");

    ResponseEntity<Map<String, String>> response =
        GlobalControllerExceptionHandler.handleRequestBindingException(ex);

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    assertNotNull(response.getBody());
    assertTrue(response.getBody().get("error").contains("entityType"));
  }

  @Test
  public void testHandleMissingPathVariableIsServerError() throws NoSuchMethodException {
    MethodParameter parameter =
        new MethodParameter(String.class.getMethod("valueOf", Object.class), 0);
    MissingPathVariableException ex = new MissingPathVariableException("urn", parameter);

    ResponseEntity<Map<String, String>> response =
        GlobalControllerExceptionHandler.handleRequestBindingException(ex);

    assertEquals(response.getStatusCode(), HttpStatus.INTERNAL_SERVER_ERROR);
  }

  @Test
  public void testHandleInvalidUrnException() {
    InvalidUrnException ex =
        new InvalidUrnException(
            "urn:li:dataset:(urn:li:dataPlatform:dbt,calm-pagoda-323403.jaffle_shop.orders,PROD",
            "Invalid URN");

    ResponseEntity<Map<String, String>> response =
        GlobalControllerExceptionHandler.handleUrnException(ex);

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    assertNotNull(response.getBody());
    assertEquals(
        response.getBody().get("error"),
        "Invalid URN: urn:li:dataset:(urn:li:dataPlatform:dbt,calm-pagoda-323403.jaffle_shop.orders,PROD");
  }

  @Test
  public void testHandleUnprocessableEntityExceptionReturns422WithSanitizedBody() {
    UnprocessableEntityException ex =
        new UnprocessableEntityException(
            "OpenLineage event could not be converted: java.net.URISyntaxException: bad urn");

    ResponseEntity<Map<String, String>> response =
        GlobalControllerExceptionHandler.handleUnprocessableEntityException(ex);

    assertEquals(response.getStatusCode(), HttpStatus.UNPROCESSABLE_ENTITY);
    assertFalse(response.getBody().get("error").contains("java.net"));
  }

  @Test
  public void testSanitizeExceptionMessageStripsJavaClassNames() {
    String message = "com.fasterxml.jackson.core.JsonParseException: Unexpected character (']')";
    String sanitized = GlobalControllerExceptionHandler.sanitizeExceptionMessage(message);
    assertFalse(sanitized.contains("com.fasterxml.jackson.core.JsonParseException"));
    assertTrue(sanitized.contains("Unexpected character"));
  }

  @Test
  public void testSanitizeExceptionMessageStripsSourceLocation() {
    String message =
        "Unexpected character [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled); line: 1, column: 18]";
    String sanitized = GlobalControllerExceptionHandler.sanitizeExceptionMessage(message);
    assertFalse(sanitized.contains("[Source:"));
    assertFalse(sanitized.contains("StreamReadFeature"));
  }

  @Test
  public void testSanitizeExceptionMessagePreservesSimpleMessages() {
    assertEquals(
        GlobalControllerExceptionHandler.sanitizeExceptionMessage("Invalid argument"),
        "Invalid argument");
  }

  @Test
  public void testSanitizeExceptionMessageHandlesNull() {
    assertNull(GlobalControllerExceptionHandler.sanitizeExceptionMessage(null));
  }

  @Test
  public void testSanitizeExceptionMessageHandlesEmpty() {
    assertEquals(GlobalControllerExceptionHandler.sanitizeExceptionMessage(""), "");
  }

  @Test
  public void testSanitizeExceptionMessageFullJacksonError() {
    String message =
        "com.fasterxml.jackson.core.JsonParseException: Unexpected character (&#x27;]&#x27;) "
            + "(code 93): expected a valid value (JSON String, Number, Array, Object or token "
            + "&#x27;null&#x27;, &#x27;true&#x27; or &#x27;false&#x27;)\n"
            + " at [Source: REDACTED (`StreamReadFeature.INCLUDE_SOURCE_IN_LOCATION` disabled); "
            + "line: 1, column: 18]";
    String sanitized = GlobalControllerExceptionHandler.sanitizeExceptionMessage(message);
    assertFalse(sanitized.contains("com.fasterxml.jackson"));
    assertFalse(sanitized.contains("StreamReadFeature"));
    assertFalse(sanitized.contains("[Source:"));
  }

  @Test
  public void testHandleHttpMessageNotReadable() {
    when(mockRequest.getRequestURI()).thenReturn("/api/graphql");
    HttpMessageNotReadableException ex =
        new HttpMessageNotReadableException(
            "JSON parse error: com.fasterxml.jackson.core.JsonParseException: Unexpected",
            (HttpInputMessage) null);

    ResponseEntity<Map<String, String>> response =
        exceptionHandler.handleHttpMessageNotReadable(ex, mockRequest);

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Malformed request body");
    assertFalse(response.getBody().containsKey("message"));
  }

  @Test
  public void testHandleThrottleExceptionWithDuration() {
    APIThrottleException ex =
        new APIThrottleException(
            5000L,
            "Too many requests",
            "MCL_VERSIONED_LAG",
            ThrottleMechanismType.INGEST,
            ThrottleResponseSource.METADATA_WRITE);

    ResponseEntity<Map<String, String>> response =
        GlobalControllerExceptionHandler.handleThrottleException(ex);

    assertEquals(response.getStatusCode(), HttpStatus.TOO_MANY_REQUESTS);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Too many requests");

    HttpHeaders headers = response.getHeaders();
    assertNotNull(headers);
    assertEquals(headers.getFirst(ThrottleResponseHeaders.RETRY_AFTER), "5");
    assertEquals(headers.getFirst(ThrottleResponseHeaders.TYPE), "ingest");
    assertEquals(headers.getFirst(ThrottleResponseHeaders.SOURCE), "metadata-write");
    assertEquals(headers.getFirst(ThrottleResponseHeaders.RULE), "MCL_VERSIONED_LAG");
  }

  @Test
  public void testHandleThrottleExceptionWithoutDuration() {
    APIThrottleException ex = new APIThrottleException(-1L, "Too many requests");

    ResponseEntity<Map<String, String>> response =
        GlobalControllerExceptionHandler.handleThrottleException(ex);

    assertEquals(response.getStatusCode(), HttpStatus.TOO_MANY_REQUESTS);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Too many requests");

    HttpHeaders headers = response.getHeaders();
    assertNull(headers.getFirst(ThrottleResponseHeaders.RETRY_AFTER));
    assertEquals(headers.getFirst(ThrottleResponseHeaders.TYPE), "ingest");
    assertEquals(headers.getFirst(ThrottleResponseHeaders.SOURCE), "metadata-write");
  }

  @Test
  public void testHandleUnauthorizedException() {
    UnauthorizedException ex = new UnauthorizedException("Unauthorized access");

    ResponseEntity<Map<String, String>> response =
        GlobalControllerExceptionHandler.handleUnauthorizedException(ex);

    assertEquals(response.getStatusCode(), HttpStatus.FORBIDDEN);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Unauthorized access");
  }

  @Test
  public void testHandleActorAccessException() {
    ActorAccessException ex = new ActorAccessException("Actor denied");

    ResponseEntity<Map<String, String>> response =
        GlobalControllerExceptionHandler.actorAccessException(ex);

    assertEquals(response.getStatusCode(), HttpStatus.FORBIDDEN);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Actor denied");
  }

  @Test
  public void testLogException() {
    when(mockRequest.getRequestURI()).thenReturn("/test/endpoint");
    Exception ex = new Exception("Test exception");

    // This method is protected, so we call it through the instance
    exceptionHandler.logException(ex, mockRequest);

    verify(mockRequest).getRequestURI();
  }

  @Test
  public void testSendServerError() throws IOException {
    when(mockRequest.getRequestURI()).thenReturn("/test/endpoint");
    Exception ex = new Exception("Server error");

    exceptionHandler.sendServerError(ex, mockRequest, mockResponse);

    verify(mockRequest).setAttribute("jakarta.servlet.error.exception", ex);
    verify(mockResponse).sendError(HttpStatus.INTERNAL_SERVER_ERROR.value());
  }

  @Test
  public void testHandleValidationExceptionBasic() {
    when(mockRequest.getRequestURI()).thenReturn("/test/endpoint");
    ValidationException ex = new ValidationException("Validation failed");

    ResponseEntity<Map<String, String>> response =
        exceptionHandler.handleValidationException(ex, mockRequest);

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Validation Error");
    assertEquals(response.getBody().get("message"), "Validation failed");
  }

  @Test
  public void testHandleValidationExceptionWithAuthorization() {
    when(mockRequest.getRequestURI()).thenReturn("/test/endpoint");

    ValidationExceptionCollection collection = mock(ValidationExceptionCollection.class);
    when(collection.getSubTypes()).thenReturn(Set.of(ValidationSubType.AUTHORIZATION));

    ValidationException ex = mock(ValidationException.class);
    when(ex.getMessage()).thenReturn("Authorization validation failed");
    when(ex.getValidationExceptionCollection()).thenReturn(collection);

    ResponseEntity<Map<String, String>> response =
        exceptionHandler.handleValidationException(ex, mockRequest);

    assertEquals(response.getStatusCode(), HttpStatus.FORBIDDEN);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Authorization Error");
    assertEquals(response.getBody().get("message"), "Authorization validation failed");
  }

  @Test
  public void testHandleValidationExceptionPreservesAuthorizationFromCollectionCtor() {
    // Regression: AspectsBatchImpl used to throw ValidationException(String) which dropped the
    // collection, so AUTHORIZATION subtype mapped to HTTP 400 instead of 403.
    when(mockRequest.getRequestURI()).thenReturn("/openapi/v3/entity/dataset");

    ValidationExceptionCollection collection = ValidationExceptionCollection.newCollection();
    BatchItem item = mock(BatchItem.class);
    when(item.getUrn()).thenReturn(mock(com.linkedin.common.urn.Urn.class));
    when(item.getAspectName()).thenReturn("domains");
    when(item.getChangeType()).thenReturn(com.linkedin.events.metadata.ChangeType.UPSERT);
    collection.addException(
        AspectValidationException.forAuth(item, "Unauthorized to create domains on entity"));

    ValidationException ex = new ValidationException(collection);

    ResponseEntity<Map<String, String>> response =
        exceptionHandler.handleValidationException(ex, mockRequest);

    assertEquals(response.getStatusCode(), HttpStatus.FORBIDDEN);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Authorization Error");
    assertTrue(response.getBody().get("message").contains("Unauthorized"));
  }

  @Test
  public void testHandleValidationExceptionWithPrecondition() {
    when(mockRequest.getRequestURI()).thenReturn("/test/endpoint");

    ValidationExceptionCollection collection = mock(ValidationExceptionCollection.class);
    when(collection.getSubTypes()).thenReturn(Set.of(ValidationSubType.PRECONDITION));

    ValidationException ex = mock(ValidationException.class);
    when(ex.getMessage()).thenReturn("Precondition validation failed");
    when(ex.getValidationExceptionCollection()).thenReturn(collection);

    ResponseEntity<Map<String, String>> response =
        exceptionHandler.handleValidationException(ex, mockRequest);

    assertEquals(response.getStatusCode(), HttpStatus.PRECONDITION_FAILED);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Precondition Error");
    assertEquals(response.getBody().get("message"), "Precondition validation failed");
  }

  @Test
  public void testHandleValidationExceptionLogsRetiredNameAtWarn() {
    when(mockRequest.getRequestURI()).thenReturn("/openapi/v3/entity/dataset");
    Logger handlerLogger = (Logger) LoggerFactory.getLogger(GlobalControllerExceptionHandler.class);
    ListAppender<ILoggingEvent> logged = new ListAppender<>();
    logged.start();
    handlerLogger.addAppender(logged);

    try {
      ResponseEntity<Map<String, String>> response =
          exceptionHandler.handleValidationException(
              new RetiredNameException("dataset", "status"), mockRequest);

      assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
      assertEquals(logged.list.size(), 1);
      assertEquals(logged.list.get(0).getLevel(), Level.WARN);
      assertNull(logged.list.get(0).getThrowableProxy());
    } finally {
      handlerLogger.detachAppender(logged);
    }
  }

  @Test
  public void testHandleGenericException() {
    when(mockRequest.getRequestURI()).thenReturn("/test/endpoint");
    Exception ex = new Exception("Generic error");

    ResponseEntity<Map<String, String>> response =
        exceptionHandler.handleGenericException(ex, mockRequest);

    assertEquals(response.getStatusCode(), HttpStatus.INTERNAL_SERVER_ERROR);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Internal server error occurred");
  }

  @Test
  public void testHandleGenericExceptionWithJsonProcessingCause() {
    when(mockRequest.getRequestURI()).thenReturn("/test/endpoint");
    JsonProcessingException jsonEx = new JsonProcessingException("JSON error") {};
    Exception ex = new Exception("Wrapper exception", jsonEx);

    ResponseEntity<Map<String, String>> response =
        exceptionHandler.handleGenericException(ex, mockRequest);

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Invalid JSON format");
    assertEquals(response.getBody().get("message"), "JSON error");
  }

  @Test
  public void testHandleGenericExceptionWithJakartaJsonCause() {
    when(mockRequest.getRequestURI()).thenReturn("/test/endpoint");
    jakarta.json.JsonException jsonEx = new jakarta.json.JsonException("Jakarta JSON error");
    Exception ex = new Exception("Wrapper exception", jsonEx);

    ResponseEntity<Map<String, String>> response =
        exceptionHandler.handleGenericException(ex, mockRequest);

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Invalid JSON format");
    assertEquals(response.getBody().get("message"), "Jakarta JSON error");
  }

  @Test
  public void testHandleGenericExceptionWithNestedJsonCause() {
    when(mockRequest.getRequestURI()).thenReturn("/test/endpoint");
    JsonProcessingException jsonEx = new JsonProcessingException("Nested JSON error") {};
    Exception middleEx = new Exception("Middle exception", jsonEx);
    Exception ex = new Exception("Outer exception", middleEx);

    ResponseEntity<Map<String, String>> response =
        exceptionHandler.handleGenericException(ex, mockRequest);

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Invalid JSON format");
    assertEquals(response.getBody().get("message"), "Nested JSON error");
  }

  @Test
  public void testHandleNoHandlerFoundException() {
    when(mockRequest.getRequestURI()).thenReturn("/test/endpoint");
    NoHandlerFoundException ex = new NoHandlerFoundException("GET", "/test/endpoint", null);

    ResponseEntity<Map<String, String>> response =
        GlobalControllerExceptionHandler.handleNoHandlerFoundException(ex, mockRequest);

    assertEquals(response.getStatusCode(), HttpStatus.NOT_FOUND);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "No endpoint GET /test/endpoint.");
  }

  @Test
  public void testHandleJsonProcessingException() {
    when(mockRequest.getRequestURI()).thenReturn("/test/endpoint");
    JsonProcessingException ex = new JsonProcessingException("JSON parsing failed") {};

    ResponseEntity<Map<String, String>> response =
        exceptionHandler.handleJsonException(ex, mockRequest);

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Invalid JSON format");
    assertEquals(response.getBody().get("message"), "JSON parsing failed");
  }

  @Test
  public void testHandleJsonExceptionSanitizesInternalDetails() {
    when(mockRequest.getRequestURI()).thenReturn("/test/endpoint");
    JsonProcessingException ex =
        new JsonProcessingException(
            "com.fasterxml.jackson.core.JsonParseException: Unexpected char") {};

    ResponseEntity<Map<String, String>> response =
        exceptionHandler.handleJsonException(ex, mockRequest);

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    assertNotNull(response.getBody());
    assertFalse(
        response.getBody().get("message").contains("com.fasterxml.jackson"),
        "Response must not contain internal Java class names");
  }

  @Test
  public void testHandleJakartaJsonException() {
    when(mockRequest.getRequestURI()).thenReturn("/test/endpoint");
    jakarta.json.JsonException ex = new jakarta.json.JsonException("Jakarta JSON parsing failed");

    ResponseEntity<Map<String, String>> response =
        exceptionHandler.handleJsonException(ex, mockRequest);

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Invalid JSON format");
    assertEquals(response.getBody().get("message"), "Jakarta JSON parsing failed");
  }

  @Test
  public void testHandleInvalidSyntaxException() {
    InvalidSyntaxException ex = mock(InvalidSyntaxException.class);
    when(ex.getMessage()).thenReturn("Invalid GraphQL query syntax");

    ResponseEntity<Map<String, String>> response =
        exceptionHandler.handleInvalidSyntaxException(ex);

    assertEquals(response.getStatusCode(), HttpStatus.BAD_REQUEST);
    assertNotNull(response.getBody());
    assertEquals(response.getBody().get("error"), "Invalid GraphQL syntax");
    assertEquals(response.getBody().get("message"), "Invalid GraphQL query syntax");
  }

  @Test
  public void testHandleAsyncTimeoutReturns503WithRetryAfter() {
    when(mockRequest.getRequestURI()).thenReturn("/openapi/v3/entity/structuredProperty");
    when(mockRequest.getMethod()).thenReturn("DELETE");
    when(mockRequest.getAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE))
        .thenReturn("/openapi/v3/entity/{entityName}");

    AsyncRequestTimeoutException ex = new AsyncRequestTimeoutException();

    ResponseEntity<Map<String, String>> response =
        exceptionHandler.handleAsyncTimeout(ex, mockRequest);

    assertEquals(response.getStatusCode(), HttpStatus.SERVICE_UNAVAILABLE);
    assertNotNull(response.getBody());
    assertEquals(
        response.getBody().get("error"),
        "Request timed out. The operation may still be completing in the background.");
    assertEquals(response.getHeaders().getFirst(HttpHeaders.RETRY_AFTER), "30");
  }

  @Test
  public void testHandleAsyncTimeoutWithMetricsEmitsCounter() throws Exception {
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    MetricUtils metricUtils = MetricUtils.builder().registry(meterRegistry).build();
    injectMetricUtils(exceptionHandler, metricUtils);

    when(mockRequest.getRequestURI()).thenReturn("/openapi/v3/entity/structuredProperty");
    when(mockRequest.getMethod()).thenReturn("DELETE");
    when(mockRequest.getAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE))
        .thenReturn("/openapi/v3/entity/{entityName}");

    exceptionHandler.handleAsyncTimeout(new AsyncRequestTimeoutException(), mockRequest);

    double count =
        meterRegistry
            .counter(
                "datahub.http.async_timeout", "request_path", "/openapi/v3/entity/{entityName}")
            .count();
    assertEquals(count, 1.0);
  }

  @Test
  public void testHandleAsyncTimeoutWithNullMetricsDoesNotThrow() {
    // metricUtils is null by default (no injection) — verify no NPE
    when(mockRequest.getRequestURI()).thenReturn("/test");
    when(mockRequest.getMethod()).thenReturn("GET");
    when(mockRequest.getAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE)).thenReturn(null);

    ResponseEntity<Map<String, String>> response =
        exceptionHandler.handleAsyncTimeout(new AsyncRequestTimeoutException(), mockRequest);

    assertEquals(response.getStatusCode(), HttpStatus.SERVICE_UNAVAILABLE);
    assertEquals(response.getHeaders().getFirst(HttpHeaders.RETRY_AFTER), "30");
  }

  @Test
  public void testHandleAsyncTimeoutWithNullPatternFallsBackToUnknown() throws Exception {
    SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    MetricUtils metricUtils = MetricUtils.builder().registry(meterRegistry).build();
    injectMetricUtils(exceptionHandler, metricUtils);

    when(mockRequest.getRequestURI()).thenReturn("/test");
    when(mockRequest.getMethod()).thenReturn("GET");
    when(mockRequest.getAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE)).thenReturn(null);

    exceptionHandler.handleAsyncTimeout(new AsyncRequestTimeoutException(), mockRequest);

    double count =
        meterRegistry.counter("datahub.http.async_timeout", "request_path", "unknown").count();
    assertEquals(count, 1.0);
  }

  @Test
  public void testHandleDatabaseTransactionConflict() {
    DatabaseTransactionConflictException ex =
        new DatabaseTransactionConflictException(
            "Failed to add after 3 retries due to transaction conflict", "40001");

    ResponseEntity<Map<String, Object>> response =
        exceptionHandler.handleDatabaseTransactionConflict(ex);

    assertEquals(response.getStatusCode(), HttpStatus.SERVICE_UNAVAILABLE);
    assertNotNull(response.getBody());
    assertEquals(
        response.getBody().get("error"),
        "Failed to add after 3 retries due to transaction conflict");
    assertEquals(response.getBody().get("code"), DatabaseTransactionConflictException.CODE);
    assertEquals(response.getBody().get("retryable"), true);
    assertEquals(response.getHeaders().getFirst("Retry-After"), "1");
  }

  @Test
  public void testHandleDatabaseTransactionConflict_usesConfiguredRetryAfter() {
    DatabaseTransactionConflictException ex =
        new DatabaseTransactionConflictException(
            "Failed to add after 3 retries due to transaction conflict", "40001", null, 5L);

    ResponseEntity<Map<String, Object>> response =
        exceptionHandler.handleDatabaseTransactionConflict(ex);

    assertEquals(response.getStatusCode(), HttpStatus.SERVICE_UNAVAILABLE);
    assertEquals(response.getHeaders().getFirst("Retry-After"), "5");
  }

  private static void injectMetricUtils(
      GlobalControllerExceptionHandler handler, MetricUtils metricUtils) throws Exception {
    Field field = GlobalControllerExceptionHandler.class.getDeclaredField("metricUtils");
    field.setAccessible(true);
    field.set(handler, metricUtils);
  }

  @Test
  public void testVersionSnapshotExceptionMapsCodeToHttpStatus() {
    final Object[][] cases = {
      {VersionSnapshotException.Code.NOT_FOUND, HttpStatus.NOT_FOUND},
      {VersionSnapshotException.Code.LABEL_EXISTS, HttpStatus.CONFLICT},
      {VersionSnapshotException.Code.SNAPSHOT_TOO_LARGE, HttpStatus.valueOf(413)},
      {VersionSnapshotException.Code.CREATE_LIMIT_REACHED, HttpStatus.SERVICE_UNAVAILABLE},
      {VersionSnapshotException.Code.INVALID_SNAPSHOT_POLICY, HttpStatus.INTERNAL_SERVER_ERROR},
      {VersionSnapshotException.Code.FEATURE_DISABLED, HttpStatus.NOT_IMPLEMENTED},
      {VersionSnapshotException.Code.RESERVED_LABEL, HttpStatus.BAD_REQUEST},
    };
    for (Object[] c : cases) {
      final ResponseEntity<VersionSnapshotErrorResponses.ErrorBody> response =
          GlobalControllerExceptionHandler.handleVersionSnapshotException(
              new VersionSnapshotException((VersionSnapshotException.Code) c[0], "refused"));

      assertEquals(response.getStatusCode(), c[1], String.valueOf(c[0]));
      assertEquals(response.getBody().error(), c[0].toString());
    }
  }

  @Test
  public void testVersionSnapshotLimitReachedAsksClientToRetry() {
    final ResponseEntity<VersionSnapshotErrorResponses.ErrorBody> response =
        GlobalControllerExceptionHandler.handleVersionSnapshotException(
            new VersionSnapshotException(
                VersionSnapshotException.Code.CREATE_LIMIT_REACHED, "busy"));

    assertEquals(response.getHeaders().getFirst("Retry-After"), "1");
    assertEquals(response.getBody().retryable(), true);
  }
}
