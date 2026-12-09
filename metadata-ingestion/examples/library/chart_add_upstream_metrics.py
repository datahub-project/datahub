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
# add_upstream_metric edits this local object only: the upsert writes the full
# list, replacing the metrics already stored on the server. To keep those, read
# the chart with client.entities.get() first, or use client.lineage.add_lineage.
# Omitting upstream_metrics leaves the server's metrics alone;
# set_upstream_metrics([]) clears them.

client.entities.upsert(chart)
