from datahub.metadata.urns import MetricUrn
from datahub.sdk import Chart, DataHubClient

client = DataHubClient.from_env()

total_revenue = MetricUrn(platform="snowflake", path="analytics", id="total_revenue")
order_count = MetricUrn(platform="snowflake", path="analytics", id="order_count")

# Declare the metrics the chart reads. The metrics' downstream lineage is
# derived from this edge.
chart = Chart(
    name="revenue_by_month",
    platform="looker",
    display_name="Revenue by Month",
    upstream_metrics=[total_revenue],
)
chart.add_upstream_metric(order_count)

# Dashboards and datasets accept the same argument and methods.
# Omitting upstream_metrics leaves the metrics already stored on the server
# alone; set_upstream_metrics([]) clears them.

client.entities.upsert(chart)
