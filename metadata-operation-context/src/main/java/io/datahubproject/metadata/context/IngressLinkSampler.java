package io.datahubproject.metadata.context;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.trace.data.LinkData;
import io.opentelemetry.sdk.trace.samplers.Sampler;
import io.opentelemetry.sdk.trace.samplers.SamplingResult;
import java.util.List;
import java.util.Objects;

/**
 * Wraps a {@link Sampler} so root spans that link to an inbound caller span (see {@link
 * #INGRESS_LINK_ATTRIBUTE}) still respect the caller's sampling decision.
 *
 * <p>When DataHub starts a new trace in {@code link} mode, {@code setNoParent()} leaves {@code
 * parentContext} empty, which would otherwise cause {@code ParentBased} samplers to treat the span
 * as a newly sampled root even when the caller sent {@code sampled=0}. Delegating with the linked
 * span as parent preserves the caller's sampling decision while still allowing the SDK to generate
 * a fresh DataHub-timestamped trace ID for API tracing.
 */
public final class IngressLinkSampler implements Sampler {
  public static final AttributeKey<Boolean> INGRESS_LINK_ATTRIBUTE =
      AttributeKey.booleanKey("datahub.ingress.linked");

  private final Sampler delegate;

  private IngressLinkSampler(Sampler delegate) {
    this.delegate = Objects.requireNonNull(delegate, "delegate");
  }

  public static Sampler wrap(Sampler delegate) {
    if (delegate instanceof IngressLinkSampler) {
      return delegate;
    }
    return new IngressLinkSampler(delegate);
  }

  @Override
  public SamplingResult shouldSample(
      Context parentContext,
      String traceId,
      String name,
      SpanKind spanKind,
      Attributes attributes,
      List<LinkData> parentLinks) {
    if (!Span.fromContext(parentContext).getSpanContext().isValid() && parentLinks != null) {
      for (LinkData link : parentLinks) {
        if (Boolean.TRUE.equals(link.getAttributes().get(INGRESS_LINK_ATTRIBUTE))
            && link.getSpanContext().isValid()) {
          Context linkedParent = Context.root().with(Span.wrap(link.getSpanContext()));
          return delegate.shouldSample(
              linkedParent, traceId, name, spanKind, attributes, parentLinks);
        }
      }
    }
    return delegate.shouldSample(parentContext, traceId, name, spanKind, attributes, parentLinks);
  }

  @Override
  public String getDescription() {
    return "IngressLinkSampler{" + delegate.getDescription() + "}";
  }
}
