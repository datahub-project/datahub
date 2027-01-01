package com.linkedin.metadata.search.elasticsearch.query.template;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;

import com.linkedin.common.urn.UrnUtils;
import com.linkedin.data.template.StringArray;
import com.linkedin.metadata.utils.metrics.MetricUtils;
import com.linkedin.search.template.SearchTemplateDialect;
import com.linkedin.search.template.SearchTemplateProperties;
import com.linkedin.search.template.SearchTemplateRoute;
import com.linkedin.search.template.SearchTemplateRouteArray;
import io.datahubproject.metadata.context.OperationContext;
import io.datahubproject.metadata.context.SystemTelemetryContext;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import java.util.concurrent.ForkJoinPool;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/** A template the View a search runs through names is selected as the caller's, in its own slot. */
public class SearchTemplateViewSlotTest {
  private static final String VIEW_TEMPLATE = "urn:li:searchTemplate:viewOwn";

  private SearchTemplateFixtures.Harness harness;
  private SimpleMeterRegistry registry;
  private OperationContext opContext;
  private SearchTemplateCoordinator coordinator;

  @BeforeMethod
  public void setup() {
    harness = new SearchTemplateFixtures.Harness();
    harness.setup();
    registry = new SimpleMeterRegistry();
    MetricUtils metrics = MetricUtils.builder().registry(registry).build();
    opContext =
        harness.opContext.toBuilder()
            .systemTelemetryContext(
                SystemTelemetryContext.TEST.toBuilder().metricUtils(metrics).build())
            .build(harness.opContext.getSessionActorContext(), false);
    coordinator =
        new SearchTemplateCoordinator(
            harness.elastic(),
            null,
            harness.loader,
            ForkJoinPool.commonPool(),
            SearchTemplateComponentRegistry.empty(),
            SearchTemplateGates.none());
    opContext = opContext.withSearchTemplateRuntime(coordinator);
  }

  @Test
  public void testAViewsTemplateIsSelectedInTheViewSlot() {
    harness.store(VIEW_TEMPLATE, template("View own", "{ \"match_all\": {} }"));
    OperationContext named = named(VIEW_TEMPLATE);

    SearchTemplateDryRender throughView =
        coordinator.preview(throughView(VIEW_TEMPLATE), "orders", List.of("dataset"), false, null);

    assertEquals(throughView.resolvedUrn(), VIEW_TEMPLATE);
    assertEquals(throughView.engineSlot(), SearchTemplateMetrics.SLOT_VIEW);
    assertEquals(count("slot", SearchTemplateMetrics.SLOT_VIEW), 1.0);
    assertEquals(count("slot", SearchTemplateMetrics.SLOT_CALLER), 0.0);

    // The same template named by the caller stays in the caller's slot
    SearchTemplateDryRender byCaller =
        coordinator.preview(named, "orders", List.of("dataset"), false, null);
    assertEquals(byCaller.resolvedUrn(), VIEW_TEMPLATE);
    assertEquals(byCaller.engineSlot(), SearchTemplateMetrics.SLOT_CALLER);
  }

  @Test
  public void testAMissingViewTemplateFailsTheSearchAsAMissingCallerTemplateDoes() {
    OperationContext named = named("urn:li:searchTemplate:absent");

    RuntimeException byCaller =
        expectThrows(
            RuntimeException.class,
            () -> coordinator.preview(named, "orders", List.of("dataset"), false, null));
    RuntimeException throughView =
        expectThrows(
            RuntimeException.class,
            () ->
                coordinator.preview(
                    throughView("urn:li:searchTemplate:absent"),
                    "orders",
                    List.of("dataset"),
                    false,
                    null));

    // No fallback to the configured seed: the search fails the same way
    assertEquals(throughView.getClass(), byCaller.getClass());
    assertEquals(throughView.getMessage(), byCaller.getMessage());
    assertEquals(count("slot", SearchTemplateMetrics.SLOT_VIEW), 0.0);
  }

  @Test
  public void testTheRoutesOfAViewsTemplateStillRun() {
    String target = "urn:li:searchTemplate:viewRouteTarget";
    harness.store(target, template("Route target", "{ \"match_all\": {} }"));
    SearchTemplateProperties routed = template("View own", "{ \"match_all\": {} }");
    SearchTemplateRoute route = new SearchTemplateRoute();
    route.setQueryRegex("^orders$");
    route.setTemplate(UrnUtils.getUrn(target));
    routed.setRoutes(new SearchTemplateRouteArray(List.of(route)));
    harness.store(VIEW_TEMPLATE, routed);

    SearchTemplateDryRender matched =
        coordinator.preview(throughView(VIEW_TEMPLATE), "orders", List.of("dataset"), false, null);
    SearchTemplateDryRender missed =
        coordinator.preview(
            throughView(VIEW_TEMPLATE), "customers", List.of("dataset"), false, null);

    assertEquals(matched.resolvedUrn(), target);
    assertEquals(matched.routeChain(), List.of(VIEW_TEMPLATE, target));
    assertEquals(matched.engineSlot(), SearchTemplateMetrics.SLOT_VIEW);
    assertEquals(missed.resolvedUrn(), VIEW_TEMPLATE);
  }

  private OperationContext named(String template) {
    return opContext.withSearchFlags(
        flags -> flags.setFulltext(true).setSearchTemplate(UrnUtils.getUrn(template)));
  }

  private OperationContext throughView(String template) {
    return opContext
        .withSearchFlags(flags -> flags.setFulltext(true))
        .withViewSearchTemplate(UrnUtils.getUrn(template));
  }

  private static SearchTemplateProperties template(String name, String query) {
    SearchTemplateProperties properties = new SearchTemplateProperties();
    properties.setName(name);
    properties.setDialect(SearchTemplateDialect.ELASTICSEARCH);
    properties.setEditable(true);
    properties.setCapabilities(new StringArray("keyword"));
    properties.setQuery(query);
    return properties;
  }

  private double count(String... tags) {
    Counter counter = registry.find(SearchTemplateMetrics.SELECTED).tags(tags).counter();
    return counter == null ? 0 : counter.count();
  }
}
