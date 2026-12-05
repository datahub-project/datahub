/**
 * Semantic Model and Metric lineage topologies.
 *
 * Covers bounding-box membership, canonical Metric → SMD → physical chains,
 * derived metrics, standalone metrics, multi-input metrics, a BI boundary hop,
 * column -> metric and metric -> column lineage highlighting, and Metric-as-home downstream consumers
 * (chart / dashboard via upstreamMetrics).
 *
 * Prerequisites: fixtures/data.json (featureName: 'metrics')
 */

import { test, expect } from '../../fixtures/base-test';
import { LineageV3Page } from '../../pages/lineage-v3.page';
import { TIMEOUTS } from '../../utils/constants';
import {
  CUSTOMERS_LOGICAL_URN,
  DOUBLE_REVENUE_URN,
  METRICS_FEATURE_FLAGS,
  NAMES,
  ORDERS_CHART_URN,
  ORDERS_DASHBOARD_URN,
  ORDERS_LOGICAL_URN,
  PHYS_ORDERS_URN,
  PHYS_STANDALONE_URN,
  REVENUE_PER_CUSTOMER_URN,
  REVENUE_REPORT_URN,
  SEMANTIC_MODEL_ORDERS_URN,
  STANDALONE_EVENT_COUNT_URN,
  TOTAL_REVENUE_URN,
} from './constants';
import { DomainTag, TestTag } from '../../utils/test-tags';

test.use({ featureName: 'metrics' });

test.describe('Metrics lineage topologies', () => {
  let lineagePage: LineageV3Page;

  test.beforeEach(async ({ page, logger, logDir, apiMock }) => {
    await apiMock.setFeatureFlags(METRICS_FEATURE_FLAGS);
    lineagePage = new LineageV3Page(page, logger, logDir);
  });

  async function loadLineageGraph(entityType: string, urn: string): Promise<void> {
    await lineagePage.goToLineageGraph(entityType, urn);
    await lineagePage.waitForGraphToRender();
  }

  test('semantic model root draws members inside a bounding box', { tag: [DomainTag.Catalog] }, async () => {
    await loadLineageGraph('semanticModel', SEMANTIC_MODEL_ORDERS_URN);

    await expect(lineagePage.getPrimaryNode(SEMANTIC_MODEL_ORDERS_URN)).toBeVisible({
      timeout: TIMEOUTS.LONG,
    });
    await lineagePage.checkNodeExists(ORDERS_LOGICAL_URN);
    await lineagePage.checkNodeExists(CUSTOMERS_LOGICAL_URN);
    await lineagePage.checkNodeExists(TOTAL_REVENUE_URN);
  });

  test('expanding a semantic model member reveals physical and BI lineage', { tag: [DomainTag.Catalog] }, async () => {
    test.setTimeout(90000);
    // Confirm the member is present on the Semantic Model bounding-box graph, then open the
    // member as lineage home. Default 1-hop already surfaces physical upstream + chart;
    // expand the chart for the dashboard hop.
    await loadLineageGraph('semanticModel', SEMANTIC_MODEL_ORDERS_URN);
    await lineagePage.checkNodeExists(ORDERS_LOGICAL_URN);

    await loadLineageGraph('dataset', ORDERS_LOGICAL_URN);

    await lineagePage.checkNodeExists(PHYS_ORDERS_URN);
    await lineagePage.checkEdgeExists(PHYS_ORDERS_URN, ORDERS_LOGICAL_URN);
    await lineagePage.checkNodeExists(ORDERS_CHART_URN);
    await lineagePage.checkEdgeExists(ORDERS_LOGICAL_URN, ORDERS_CHART_URN);

    await lineagePage.expandOne(ORDERS_CHART_URN);
    await lineagePage.checkNodeExists(ORDERS_DASHBOARD_URN);
    await lineagePage.checkEdgeExists(ORDERS_CHART_URN, ORDERS_DASHBOARD_URN);
  });

  test(
    'model-backed metric shows logical and physical upstream path',
    { tag: [TestTag.P0, DomainTag.Catalog] },
    async () => {
      await loadLineageGraph('metric', TOTAL_REVENUE_URN);

      await lineagePage.checkNodeExists(TOTAL_REVENUE_URN);
      await lineagePage.checkNodeExists(ORDERS_LOGICAL_URN);
      await lineagePage.checkEdgeExists(ORDERS_LOGICAL_URN, TOTAL_REVENUE_URN);

      await lineagePage.expandOne(ORDERS_LOGICAL_URN);
      await lineagePage.checkNodeExists(PHYS_ORDERS_URN);
      await lineagePage.checkEdgeExists(PHYS_ORDERS_URN, ORDERS_LOGICAL_URN);
    },
  );

  test('derived metric shows base metric lineage', { tag: [DomainTag.Catalog] }, async () => {
    await loadLineageGraph('metric', DOUBLE_REVENUE_URN);

    await lineagePage.checkNodeExists(DOUBLE_REVENUE_URN);
    await lineagePage.checkNodeExists(TOTAL_REVENUE_URN);
    await lineagePage.checkEdgeExists(TOTAL_REVENUE_URN, DOUBLE_REVENUE_URN);
    // Dataset path retained on the derived metric
    await lineagePage.checkNodeExists(ORDERS_LOGICAL_URN);
    await lineagePage.checkEdgeExists(ORDERS_LOGICAL_URN, DOUBLE_REVENUE_URN);
  });

  test('standalone metric links directly to a physical dataset', { tag: [DomainTag.Catalog] }, async () => {
    await loadLineageGraph('metric', STANDALONE_EVENT_COUNT_URN);

    await lineagePage.checkNodeExists(STANDALONE_EVENT_COUNT_URN);
    await lineagePage.checkNodeExists(PHYS_STANDALONE_URN);
    await lineagePage.checkEdgeExists(PHYS_STANDALONE_URN, STANDALONE_EVENT_COUNT_URN);
  });

  test(
    'hovering and selecting a metric highlights the columns it reads and draws arrows to it',
    { tag: [DomainTag.Catalog] },
    async ({ page }) => {
      // total_revenue reads orders_ds.amount (metricUpstreams.fieldUpstreams). Hovering the metric
      // must surface that column and draw a column -> metric arrow, as hovering a column does;
      // selecting the metric must keep them once the pointer leaves.
      await loadLineageGraph('metric', TOTAL_REVENUE_URN);
      await lineagePage.checkNodeExists(ORDERS_LOGICAL_URN);
      // The minimap floats over the bottom-right of the canvas and can intercept pointer events
      await page.addStyleTag({ content: '.react-flow__minimap { pointer-events: none !important; }' });
      await lineagePage.waitForViewportToSettle();

      const ordersNode = lineagePage.getReactFlowNodeByUrn(ORDERS_LOGICAL_URN);
      const amountColumn = ordersNode.getByTestId('column-amount');
      const columnToMetricEdge = lineagePage.getColumnToEntityEdge(ORDERS_LOGICAL_URN, 'amount', TOTAL_REVENUE_URN);
      await expect(amountColumn).not.toBeAttached();

      await lineagePage.hoverNode(TOTAL_REVENUE_URN);
      await expect(amountColumn).toHaveAttribute('data-highlighted', 'true', { timeout: TIMEOUTS.MEDIUM });
      await expect(columnToMetricEdge).toBeAttached({ timeout: TIMEOUTS.MEDIUM });
      await lineagePage.checkEdgeHasArrowMarker(columnToMetricEdge);
      await lineagePage.checkNodeHighlighted(TOTAL_REVENUE_URN, true);

      await lineagePage.selectNode(TOTAL_REVENUE_URN);
      await page.mouse.move(0, 0);
      await expect(lineagePage.lineageSidebar).toBeVisible({ timeout: TIMEOUTS.MEDIUM });
      await expect(columnToMetricEdge).toBeAttached();
      await expect(amountColumn).toHaveAttribute('data-highlighted', 'true');
      await lineagePage.checkNodeHighlighted(TOTAL_REVENUE_URN, true);
    },
  );

  test(
    'hovering a metric highlights the columns computed from it and draws arrows from it',
    { tag: [DomainTag.Catalog] },
    async ({ page }) => {
      // revenue_report.revenue holds total_revenue (upstreamMetrics.fieldMetrics). Hovering the metric
      // must surface that column and draw a metric -> column arrow.
      await loadLineageGraph('metric', TOTAL_REVENUE_URN);
      await lineagePage.checkNodeExists(REVENUE_REPORT_URN);
      await lineagePage.checkEdgeExists(TOTAL_REVENUE_URN, REVENUE_REPORT_URN);
      // The minimap floats over the bottom-right of the canvas and can intercept pointer events
      await page.addStyleTag({ content: '.react-flow__minimap { pointer-events: none !important; }' });
      await lineagePage.waitForViewportToSettle();

      const reportNode = lineagePage.getReactFlowNodeByUrn(REVENUE_REPORT_URN);
      const revenueColumn = reportNode.getByTestId('column-revenue');
      const metricToColumnEdge = lineagePage.getEntityToColumnEdge(TOTAL_REVENUE_URN, REVENUE_REPORT_URN, 'revenue');
      await expect(revenueColumn).not.toBeAttached();

      await lineagePage.hoverNode(TOTAL_REVENUE_URN);
      await expect(revenueColumn).toHaveAttribute('data-highlighted', 'true', { timeout: TIMEOUTS.MEDIUM });
      await expect(metricToColumnEdge).toBeAttached({ timeout: TIMEOUTS.MEDIUM });
      await lineagePage.checkEdgeHasArrowMarker(metricToColumnEdge);
      await lineagePage.checkNodeHighlighted(TOTAL_REVENUE_URN, true);
    },
  );

  test('multi-input metric keeps dataset and metric upstreams', { tag: [DomainTag.Catalog] }, async () => {
    await loadLineageGraph('metric', REVENUE_PER_CUSTOMER_URN);

    await lineagePage.checkNodeExists(REVENUE_PER_CUSTOMER_URN);
    await lineagePage.checkNodeExists(ORDERS_LOGICAL_URN);
    await lineagePage.checkNodeExists(CUSTOMERS_LOGICAL_URN);
    await lineagePage.checkNodeExists(TOTAL_REVENUE_URN);
    await lineagePage.checkEdgeExists(ORDERS_LOGICAL_URN, REVENUE_PER_CUSTOMER_URN);
    await lineagePage.checkEdgeExists(CUSTOMERS_LOGICAL_URN, REVENUE_PER_CUSTOMER_URN);
    await lineagePage.checkEdgeExists(TOTAL_REVENUE_URN, REVENUE_PER_CUSTOMER_URN);
  });

  test('metric home shows chart and dashboard consumers downstream', { tag: [DomainTag.Catalog] }, async () => {
    await loadLineageGraph('metric', TOTAL_REVENUE_URN);

    await lineagePage.checkNodeExists(TOTAL_REVENUE_URN);
    await lineagePage.checkNodeExists(ORDERS_CHART_URN);
    await lineagePage.checkNodeExists(ORDERS_DASHBOARD_URN);
    await lineagePage.checkEdgeExists(TOTAL_REVENUE_URN, ORDERS_CHART_URN);
    await lineagePage.checkEdgeExists(TOTAL_REVENUE_URN, ORDERS_DASHBOARD_URN);

    await lineagePage.openManageLineageMenu(TOTAL_REVENUE_URN);
    await expect(lineagePage.editDownstreamLineageButton).toBeVisible();
    await expect(lineagePage.editUpstreamLineageButton).toBeVisible();
    await lineagePage.expectEditUpstreamLineageDisabled();
    await lineagePage.expectEditDownstreamLineageEnabled();

    await lineagePage.clickEditDownstreamLineage();
    await lineagePage.expectCurrentLineageContains(NAMES.ORDERS_CHART);
    await lineagePage.expectCurrentLineageContains(NAMES.ORDERS_DASHBOARD);
    await lineagePage.expectCurrentLineageNotContains(NAMES.DOUBLE_REVENUE);
  });

  test('metric impact analysis lists chart and dashboard downstream', { tag: [DomainTag.Catalog] }, async () => {
    await loadLineageGraph('metric', TOTAL_REVENUE_URN);
    await lineagePage.clickImpactAnalysis();
    await lineagePage.clickDownstreamOption();

    await lineagePage.expectResultTextVisible(NAMES.ORDERS_CHART, TIMEOUTS.LONG);
    await lineagePage.expectResultTextVisible(NAMES.ORDERS_DASHBOARD, TIMEOUTS.LONG);
  });
});
