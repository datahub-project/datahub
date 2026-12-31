from datahub.emitter.mcp_builder import DatabaseKey
from datahub.metadata.urns import DatasetUrn, SchemaFieldUrn, SemanticModelUrn
from datahub.sdk import DataHubClient, Metric

client = DataHubClient.from_env()

semantic_model = SemanticModelUrn(
    platform="snowflake", path="analytics", id="orders_model"
)
# The logical dataset the semantic model exposes for the ORDERS table.
orders = DatasetUrn(platform="snowflake", name="analytics.orders_model.orders")

total_revenue = Metric(
    platform="snowflake",
    path="analytics",
    id="total_revenue",
    semantic_model=semantic_model,
    name="Total Revenue",
    description="Sum of all order amounts.",
    expression="SUM(orders.amount)",
    # Column-level lineage: the logical columns the metric reads. Each column's
    # dataset is added to upstream_datasets automatically.
    upstream_fields=[SchemaFieldUrn(orders, "amount")],
    external_url="https://example.com/metrics/total_revenue",
    subtype="Simple Metric",
    # Metrics have no container; a browse path places them in the browse tree.
    browse_path=DatabaseKey(platform="snowflake", database="analytics"),
)

average_order_value = Metric(
    platform="snowflake",
    path="analytics",
    id="average_order_value",
    semantic_model=semantic_model,
    name="Average Order Value",
    expression="total_revenue / COUNT(orders.order_id)",
    # Metric-to-metric lineage.
    derived_from=[total_revenue.urn],
    # Non-lineage links to other metrics. They share one aspect with
    # derived_from and parent_metric, so the producer that owns a metric's
    # relationships passes them together.
    related_metrics=[total_revenue.urn],
    upstream_fields=[SchemaFieldUrn(orders, "order_id")],
)

client.entities.upsert(total_revenue)
client.entities.upsert(average_order_value)
