package io.datahubproject.openapi.config;

import io.datahubproject.metadata.context.IngressLinkSampler;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.datahubproject.metadata.context.TraceIdGenerator;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import jakarta.servlet.DispatcherType;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.util.Locale;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.AsyncHandlerInterceptor;

@Component
public class TracingInterceptor implements AsyncHandlerInterceptor {
  private static final long INGRESS_TIMESTAMP_WINDOW_MS = TimeUnit.HOURS.toMillis(1);

  @Nullable private final Tracer tracer;
  @Nullable private final TextMapPropagator propagator;
  private final IngressParentMode parentMode;

  /**
   * What an inbound {@code traceparent} does to the trace a request is recorded under.
   *
   * <p>Tracing looks up a write by the timestamp in the first half of its trace ID (see {@link
   * TraceIdGenerator#getTimestampMillis}), so a trace ID without one is second-class: its status
   * can only be matched by ID, never located in time.
   */
  public enum IngressParentMode {
    /**
     * An inbound trace ID that carries a fresh DataHub timestamp (within ±1 hour of server time)
     * continues. Any other is linked: the request starts a new trace with a DataHub-issued ID and
     * records the caller's span as a link, while {@link IngressLinkSampler} preserves the caller's
     * sampling decision.
     */
    LINK,
    /** Every inbound trace ID continues, as W3C Trace Context describes. */
    HONOR;

    static IngressParentMode parse(@Nullable String value) {
      if (value == null || value.isBlank()) {
        return LINK;
      }
      try {
        return valueOf(value.trim().toUpperCase(Locale.ROOT));
      } catch (IllegalArgumentException e) {
        throw new IllegalArgumentException(
            "Unsupported trace.ingress.parentMode '" + value + "'; expected 'link' or 'honor'", e);
      }
    }
  }

  private static final TextMapGetter<HttpServletRequest> HTTP_GETTER =
      new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(HttpServletRequest request) {
          return java.util.Collections.list(request.getHeaderNames());
        }

        @Override
        public String get(HttpServletRequest request, String key) {
          return request.getHeader(key);
        }
      };

  @Autowired
  public TracingInterceptor(
      final SystemTelemetryContext systemTelemetryContext,
      @Value("${trace.ingress.parentMode:link}") final String parentMode) {
    this.tracer = systemTelemetryContext.getTracer();
    this.propagator = systemTelemetryContext.getTextMapPropagator();
    this.parentMode = IngressParentMode.parse(parentMode);
  }

  @Override
  public boolean preHandle(
      HttpServletRequest request, HttpServletResponse response, Object handler) {

    if (request.getDispatcherType() == DispatcherType.ASYNC) {
      Span existingSpan = (Span) request.getAttribute("span");
      if (existingSpan != null && tracer != null) {
        request.setAttribute("otelScope", makeScopeWithSpan(existingSpan));
      }
      return true;
    }

    if (tracer != null) {
      String spanName = request.getMethod() + " " + request.getRequestURI();
      SpanBuilder spanBuilder =
          tracer
              .spanBuilder(spanName)
              .setAttribute("http.method", request.getMethod())
              .setAttribute("http.url", request.getRequestURI());
      applyIngressParent(spanBuilder, request);
      Span span = spanBuilder.startSpan();

      request.setAttribute("span", span);
      request.setAttribute("otelScope", makeScopeWithSpan(span));

      SystemTelemetryContext.enableLogTracing(request);

      if (span.getSpanContext().isValid()) {
        SpanContext spanContext = span.getSpanContext();
        String traceId = spanContext.getTraceId();
        String spanId = spanContext.getSpanId();

        // W3C Trace Context format
        String flags = spanContext.getTraceFlags().isSampled() ? "01" : "00";
        response.setHeader("traceparent", String.format("00-%s-%s-%s", traceId, spanId, flags));

        if (SystemTelemetryContext.isLogTracingEnabled()) {
          // Add trace context to MDC for logging
          MDC.put("telemetryId", String.format("[%s-%s] ", traceId, spanId));
        }
      }
    }

    return true;
  }

  /**
   * Chooses the parent explicitly. The ambient {@link Context#current()} is never used: with the
   * OpenTelemetry Java agent attached it holds the agent's own server span, which has already
   * adopted the inbound trace ID, so inheriting it would defeat {@link IngressParentMode#LINK}.
   */
  private void applyIngressParent(SpanBuilder spanBuilder, HttpServletRequest request) {
    SpanContext inbound = extractInbound(request);
    if (inbound == null) {
      spanBuilder.setNoParent();
    } else if (parentMode == IngressParentMode.HONOR
        || isFreshDataHubTraceId(inbound.getTraceId())) {
      spanBuilder.setParent(Context.root().with(Span.wrap(inbound)));
    } else {
      spanBuilder
          .setNoParent()
          .addLink(inbound, Attributes.of(IngressLinkSampler.INGRESS_LINK_ATTRIBUTE, true));
    }
  }

  private static boolean isFreshDataHubTraceId(String traceId) {
    Long timestampMillis = TraceIdGenerator.getTimestampMillis(traceId);
    return timestampMillis != null
        && Math.abs(System.currentTimeMillis() - timestampMillis) <= INGRESS_TIMESTAMP_WINDOW_MS;
  }

  /** The caller's span context from the request headers, or null if absent or invalid. */
  @Nullable
  private SpanContext extractInbound(HttpServletRequest request) {
    if (propagator == null) {
      return null;
    }
    SpanContext extracted =
        Span.fromContext(propagator.extract(Context.root(), request, HTTP_GETTER)).getSpanContext();
    return extracted.isValid() && extracted.isRemote() ? extracted : null;
  }

  @Override
  public void afterConcurrentHandlingStarted(
      HttpServletRequest request, HttpServletResponse response, Object handler) {
    Scope scope = (Scope) request.getAttribute("otelScope");
    if (scope != null) {
      scope.close();
      request.removeAttribute("otelScope");
    }
  }

  @Override
  public void afterCompletion(
      HttpServletRequest request, HttpServletResponse response, Object handler, Exception ex) {

    if (tracer != null) {
      Span span = (Span) request.getAttribute("span");
      if (span != null) {
        try {
          span.setAttribute("http.status_code", response.getStatus());

          if (ex != null) {
            span.setStatus(StatusCode.ERROR);
            span.recordException(ex);
          } else {
            if (response.getStatus() >= 400) {
              span.setStatus(StatusCode.ERROR);
            } else {
              span.setStatus(StatusCode.OK);
            }
          }
        } finally {
          span.end();
        }
      }

      Scope scope = (Scope) request.getAttribute("otelScope");
      if (scope != null) {
        scope.close();
      }

      if (SystemTelemetryContext.isLogTracingEnabled()) {
        SystemTelemetryContext.clear();
        MDC.clear();
      }
    }
  }

  private Scope makeScopeWithSpan(Span span) {
    return Context.current()
        .with(SystemTelemetryContext.EVENT_SOURCE_CONTEXT_KEY, new AtomicReference<>(""))
        .with(SystemTelemetryContext.SOURCE_IP_CONTEXT_KEY, new AtomicReference<>(""))
        .with(span)
        .makeCurrent();
  }
}
