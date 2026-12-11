package io.datahubproject.openapi.config;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;

import io.datahubproject.metadata.context.IngressLinkSampler;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.datahubproject.metadata.context.TraceIdGenerator;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * Runs {@link TracingInterceptor} against the real OpenTelemetry SDK with DataHub's trace ID
 * generator, so what is asserted is the trace ID a request really gets.
 */
public class TracingInterceptorIngressTest {

  // A W3C example ID: its first 16 hex characters are not a DataHub timestamp.
  private static final String EXTERNAL_TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
  private static final String EXTERNAL_SPAN_ID = "00f067aa0ba902b7";

  private final List<SpanData> exported = new CopyOnWriteArrayList<>();
  private SdkTracerProvider tracerProvider;

  @BeforeMethod
  public void setUp() {
    exported.clear();
    tracerProvider =
        SdkTracerProvider.builder()
            .setIdGenerator(SystemTelemetryContext.TRACE_ID_GENERATOR)
            .setSampler(IngressLinkSampler.wrap(Sampler.parentBased(Sampler.alwaysOn())))
            .addSpanProcessor(SimpleSpanProcessor.create(new CollectingExporter()))
            .build();
  }

  @AfterMethod
  public void tearDown() {
    tracerProvider.close();
  }

  @Test
  public void linkMode_externalTraceId_startsDataHubTraceLinkedToCaller() {
    RequestResult result = handle("link", traceparent(EXTERNAL_TRACE_ID), null);

    SpanData span = result.span;
    assertNotEquals(span.getTraceId(), EXTERNAL_TRACE_ID);
    assertNotNull(TraceIdGenerator.getTimestampMillis(span.getTraceId()));
    assertFalse(span.getParentSpanContext().isValid());
    assertEquals(span.getLinks().size(), 1);
    SpanContext link = span.getLinks().get(0).getSpanContext();
    assertEquals(link.getTraceId(), EXTERNAL_TRACE_ID);
    assertEquals(link.getSpanId(), EXTERNAL_SPAN_ID);
    assertTrue(result.responseTraceparent.contains(span.getTraceId()));
  }

  @Test
  public void linkMode_dataHubTimestampedTraceId_continues() {
    String dataHubTraceId = SystemTelemetryContext.TRACE_ID_GENERATOR.generateTraceId();

    SpanData span = handle("link", traceparent(dataHubTraceId), null).span;

    assertEquals(span.getTraceId(), dataHubTraceId);
    assertEquals(span.getParentSpanContext().getSpanId(), EXTERNAL_SPAN_ID);
    assertTrue(span.getLinks().isEmpty());
  }

  @Test
  public void linkMode_stalePastTimestampTraceId_linksInsteadOfContinuing() {
    long twoHoursAgoMs = System.currentTimeMillis() - TimeUnit.HOURS.toMillis(2);
    String staleTraceId = SystemTelemetryContext.TRACE_ID_GENERATOR.generateTraceId(twoHoursAgoMs);
    // Still a valid DataHub timestamp for read-side lookups, but too old to adopt at ingress.
    assertNotNull(TraceIdGenerator.getTimestampMillis(staleTraceId));

    RequestResult result = handle("link", traceparent(staleTraceId), null);

    SpanData span = result.span;
    assertNotNull(span);
    assertNotEquals(span.getTraceId(), staleTraceId);
    assertNotNull(TraceIdGenerator.getTimestampMillis(span.getTraceId()));
    assertFalse(span.getParentSpanContext().isValid());
    assertEquals(span.getLinks().size(), 1);
    assertEquals(span.getLinks().get(0).getSpanContext().getTraceId(), staleTraceId);
  }

  @Test
  public void linkMode_staleFutureTimestampTraceId_linksInsteadOfContinuing() {
    long twoHoursAheadMs = System.currentTimeMillis() + TimeUnit.HOURS.toMillis(2);
    String futureTraceId =
        SystemTelemetryContext.TRACE_ID_GENERATOR.generateTraceId(twoHoursAheadMs);
    // Accepted by read-side getTimestampMillis (+24h skew), but outside the ±1h ingress window.
    assertNotNull(TraceIdGenerator.getTimestampMillis(futureTraceId));

    RequestResult result = handle("link", traceparent(futureTraceId), null);

    SpanData span = result.span;
    assertNotNull(span);
    assertNotEquals(span.getTraceId(), futureTraceId);
    assertNotNull(TraceIdGenerator.getTimestampMillis(span.getTraceId()));
    assertFalse(span.getParentSpanContext().isValid());
    assertEquals(span.getLinks().size(), 1);
    assertEquals(span.getLinks().get(0).getSpanContext().getTraceId(), futureTraceId);
  }

  @Test
  public void linkMode_externalUnsampledTraceId_dropsExportButIssuesDataHubTraceId() {
    RequestResult result = handle("link", traceparent(EXTERNAL_TRACE_ID, false), null);

    assertEquals(exported.size(), 0);
    assertNotNull(result.responseTraceparent);
    String[] parts = result.responseTraceparent.split("-");
    assertEquals(parts.length, 4);
    String issuedTraceId = parts[1];
    assertNotEquals(issuedTraceId, EXTERNAL_TRACE_ID);
    assertNotNull(TraceIdGenerator.getTimestampMillis(issuedTraceId));
    assertEquals(parts[3], "00");
  }

  @Test
  public void linkMode_noTraceparent_startsDataHubTrace() {
    SpanData span = handle("link", null, null).span;

    assertNotNull(TraceIdGenerator.getTimestampMillis(span.getTraceId()));
    assertFalse(span.getParentSpanContext().isValid());
    assertTrue(span.getLinks().isEmpty());
  }

  @Test
  public void linkMode_ambientSpanFromAnotherTrace_isNotInherited() {
    // With the OpenTelemetry Java agent attached, its server span is already current, and it has
    // adopted the caller's trace ID, when the interceptor runs.
    SpanContext ambient =
        SpanContext.createFromRemoteParent(
            EXTERNAL_TRACE_ID, EXTERNAL_SPAN_ID, TraceFlags.getSampled(), TraceState.getDefault());

    SpanData span = handle("link", traceparent(EXTERNAL_TRACE_ID), ambient).span;

    assertNotEquals(span.getTraceId(), EXTERNAL_TRACE_ID);
    assertNotNull(TraceIdGenerator.getTimestampMillis(span.getTraceId()));
  }

  @Test
  public void linkMode_ambientSpanWithoutTraceparent_isNotInherited() {
    SpanContext ambient =
        SpanContext.createFromRemoteParent(
            EXTERNAL_TRACE_ID, EXTERNAL_SPAN_ID, TraceFlags.getSampled(), TraceState.getDefault());

    SpanData span = handle("link", null, ambient).span;

    assertNotEquals(span.getTraceId(), EXTERNAL_TRACE_ID);
    assertFalse(span.getParentSpanContext().isValid());
  }

  @Test
  public void honorMode_externalTraceId_continues() {
    RequestResult result = handle("honor", traceparent(EXTERNAL_TRACE_ID), null);

    SpanData span = result.span;
    assertEquals(span.getTraceId(), EXTERNAL_TRACE_ID);
    assertEquals(span.getParentSpanContext().getSpanId(), EXTERNAL_SPAN_ID);
    assertTrue(span.getLinks().isEmpty());
    assertTrue(result.responseTraceparent.contains(EXTERNAL_TRACE_ID));
  }

  @Test
  public void malformedTraceparent_startsDataHubTrace() {
    SpanData span = handle("link", "00-not-a-trace-context", null).span;

    assertNotNull(TraceIdGenerator.getTimestampMillis(span.getTraceId()));
    assertTrue(span.getLinks().isEmpty());
  }

  @Test(expectedExceptions = IllegalArgumentException.class)
  public void unknownParentMode_failsFast() {
    new TracingInterceptor(telemetryContext(), "sometimes");
  }

  @Test
  public void blankParentMode_defaultsToLink() {
    TracingInterceptor interceptor = new TracingInterceptor(telemetryContext(), " ");

    SpanData span = handle(interceptor, traceparent(EXTERNAL_TRACE_ID), null).span;

    assertNotEquals(span.getTraceId(), EXTERNAL_TRACE_ID);
  }

  private static String traceparent(String traceId) {
    return traceparent(traceId, true);
  }

  private static String traceparent(String traceId, boolean sampled) {
    return "00-" + traceId + "-" + EXTERNAL_SPAN_ID + "-" + (sampled ? "01" : "00");
  }

  private SystemTelemetryContext telemetryContext() {
    SystemTelemetryContext context = mock(SystemTelemetryContext.class);
    when(context.getTracer()).thenReturn(tracerProvider.get("test"));
    when(context.getTextMapPropagator()).thenReturn(W3CTraceContextPropagator.getInstance());
    return context;
  }

  private RequestResult handle(
      String mode, String traceparentHeader, SpanContext ambientSpanContext) {
    return handle(
        new TracingInterceptor(telemetryContext(), mode), traceparentHeader, ambientSpanContext);
  }

  private RequestResult handle(
      TracingInterceptor interceptor, String traceparentHeader, SpanContext ambientSpanContext) {
    MockHttpServletRequest request = new MockHttpServletRequest("POST", "/openapi/v3/entity");
    if (traceparentHeader != null) {
      request.addHeader("traceparent", traceparentHeader);
    }
    MockHttpServletResponse response = new MockHttpServletResponse();

    try (Scope ambientScope =
        ambientSpanContext == null ? null : Span.wrap(ambientSpanContext).makeCurrent()) {
      interceptor.preHandle(request, response, new Object());
      interceptor.afterCompletion(request, response, new Object(), null);
    }

    assertTrue(exported.size() <= 1, "Expected at most 1 exported span, got " + exported.size());
    String header = response.getHeader("traceparent");
    return new RequestResult(exported.isEmpty() ? null : exported.get(0), header);
  }

  private static final class RequestResult {
    @Nullable final SpanData span;
    final String responseTraceparent;

    RequestResult(@Nullable SpanData span, String responseTraceparent) {
      this.span = span;
      this.responseTraceparent = responseTraceparent;
    }
  }

  private final class CollectingExporter implements SpanExporter {
    @Override
    public CompletableResultCode export(Collection<SpanData> spans) {
      exported.addAll(spans);
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode flush() {
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode shutdown() {
      return CompletableResultCode.ofSuccess();
    }
  }
}
