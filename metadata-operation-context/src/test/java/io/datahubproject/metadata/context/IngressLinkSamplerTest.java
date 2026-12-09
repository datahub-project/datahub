package io.datahubproject.metadata.context;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertSame;

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.trace.data.LinkData;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import io.opentelemetry.sdk.trace.samplers.SamplingDecision;
import java.util.List;
import org.testng.annotations.Test;

public class IngressLinkSamplerTest {

  private static final String CALLER_TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
  private static final String CALLER_SPAN_ID = "00f067aa0ba902b7";
  private static final String NEW_TRACE_ID = "00062c2c3e1403109bbaf3d2e39adcd0";

  private static final Attributes INGRESS_LINK_ATTRS =
      Attributes.of(IngressLinkSampler.INGRESS_LINK_ATTRIBUTE, true);

  @Test
  public void rootSpan_unsampledIngressLink_parentBasedDrops() {
    Sampler sampler = IngressLinkSampler.wrap(Sampler.parentBased(Sampler.alwaysOn()));
    SpanContext unsampledRemote =
        SpanContext.createFromRemoteParent(
            CALLER_TRACE_ID, CALLER_SPAN_ID, TraceFlags.getDefault(), TraceState.getDefault());
    LinkData link = LinkData.create(unsampledRemote, INGRESS_LINK_ATTRS);

    SamplingDecision decision =
        sampler
            .shouldSample(
                Context.root(),
                NEW_TRACE_ID,
                "POST /openapi/v3/entity",
                SpanKind.INTERNAL,
                Attributes.empty(),
                List.of(link))
            .getDecision();

    assertEquals(decision, SamplingDecision.DROP);
  }

  @Test
  public void rootSpan_unsampledIngressLink_alwaysOnOverrideStillSamples() {
    Sampler sampler = IngressLinkSampler.wrap(Sampler.alwaysOn());
    SpanContext unsampledRemote =
        SpanContext.createFromRemoteParent(
            CALLER_TRACE_ID, CALLER_SPAN_ID, TraceFlags.getDefault(), TraceState.getDefault());
    LinkData link = LinkData.create(unsampledRemote, INGRESS_LINK_ATTRS);

    SamplingDecision decision =
        sampler
            .shouldSample(
                Context.root(),
                NEW_TRACE_ID,
                "POST /openapi/v3/entity",
                SpanKind.INTERNAL,
                Attributes.empty(),
                List.of(link))
            .getDecision();

    assertEquals(decision, SamplingDecision.RECORD_AND_SAMPLE);
  }

  @Test
  public void rootSpan_sampledIngressLink_parentBasedSamples() {
    Sampler sampler = IngressLinkSampler.wrap(Sampler.parentBased(Sampler.alwaysOn()));
    SpanContext sampledRemote =
        SpanContext.createFromRemoteParent(
            CALLER_TRACE_ID, CALLER_SPAN_ID, TraceFlags.getSampled(), TraceState.getDefault());
    LinkData link = LinkData.create(sampledRemote, INGRESS_LINK_ATTRS);

    SamplingDecision decision =
        sampler
            .shouldSample(
                Context.root(),
                NEW_TRACE_ID,
                "POST /openapi/v3/entity",
                SpanKind.INTERNAL,
                Attributes.empty(),
                List.of(link))
            .getDecision();

    assertEquals(decision, SamplingDecision.RECORD_AND_SAMPLE);
  }

  @Test
  public void rootSpan_nonIngressLink_unaffected() {
    Sampler sampler = IngressLinkSampler.wrap(Sampler.parentBased(Sampler.alwaysOn()));
    SpanContext unsampledRemote =
        SpanContext.createFromRemoteParent(
            CALLER_TRACE_ID, CALLER_SPAN_ID, TraceFlags.getDefault(), TraceState.getDefault());
    LinkData nonIngressLink = LinkData.create(unsampledRemote);

    SamplingDecision decision =
        sampler
            .shouldSample(
                Context.root(),
                NEW_TRACE_ID,
                "consume",
                SpanKind.CONSUMER,
                Attributes.empty(),
                List.of(nonIngressLink))
            .getDecision();

    assertEquals(decision, SamplingDecision.RECORD_AND_SAMPLE);
  }

  @Test
  public void childSpan_validParent_ignoresIngressLink() {
    Sampler sampler = IngressLinkSampler.wrap(Sampler.parentBased(Sampler.alwaysOn()));
    SpanContext sampledParent =
        SpanContext.create(
            NEW_TRACE_ID, CALLER_SPAN_ID, TraceFlags.getSampled(), TraceState.getDefault());
    SpanContext unsampledRemote =
        SpanContext.createFromRemoteParent(
            CALLER_TRACE_ID, CALLER_SPAN_ID, TraceFlags.getDefault(), TraceState.getDefault());
    LinkData link = LinkData.create(unsampledRemote, INGRESS_LINK_ATTRS);

    SamplingDecision decision =
        sampler
            .shouldSample(
                Context.root().with(Span.wrap(sampledParent)),
                NEW_TRACE_ID,
                "child",
                SpanKind.INTERNAL,
                Attributes.empty(),
                List.of(link))
            .getDecision();

    assertEquals(decision, SamplingDecision.RECORD_AND_SAMPLE);
  }

  @Test
  public void wrap_isIdempotent() {
    Sampler wrapped = IngressLinkSampler.wrap(Sampler.parentBased(Sampler.alwaysOn()));
    assertSame(IngressLinkSampler.wrap(wrapped), wrapped);
  }
}
