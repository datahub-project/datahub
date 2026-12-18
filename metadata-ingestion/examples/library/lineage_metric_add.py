from datahub.metadata.urns import ChartUrn, DatasetUrn, MetricUrn, SchemaFieldUrn
from datahub.sdk import DataHubClient

client = DataHubClient.from_env()

# add_lineage fails if the downstream entity (the metric, or the chart for
# metric -> chart) does not exist; upstreams are not checked. Run
# metric_create.py and chart_add_upstream_metrics.py first.

orders = DatasetUrn(platform="snowflake", name="analytics.orders_model.orders")
total_revenue = MetricUrn(platform="snowflake", path="analytics", id="total_revenue")
average_order_value = MetricUrn(
    platform="snowflake", path="analytics", id="average_order_value"
)
chart = ChartUrn(dashboard_tool="looker", chart_id="revenue_by_month")

# Dataset -> metric (table-level).
client.lineage.add_lineage(upstream=orders, downstream=total_revenue)

# Column -> metric. The column's dataset is added as an upstream too.
client.lineage.add_lineage(
    upstream=SchemaFieldUrn(orders, "amount"), downstream=total_revenue
)

# Metric -> metric: average_order_value is derived from total_revenue.
client.lineage.add_lineage(upstream=total_revenue, downstream=average_order_value)

# Metric -> chart (also dashboard or dataset): the chart reads the metric.
client.lineage.add_lineage(upstream=total_revenue, downstream=chart)
