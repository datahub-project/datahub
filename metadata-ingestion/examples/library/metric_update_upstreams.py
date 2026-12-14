from datahub.metadata.urns import DatasetUrn, MetricUrn, SchemaFieldUrn
from datahub.sdk import DataHubClient, Metric

client = DataHubClient.from_env()

metric = client.entities.get(
    MetricUrn(platform="snowflake", path="analytics", id="total_revenue")
)
assert isinstance(metric, Metric)

orders = DatasetUrn(platform="snowflake", name="analytics.orders_model.orders")
customers = DatasetUrn(platform="snowflake", name="analytics.orders_model.customers")

# Replacing the datasets keeps the column edges whose dataset is still upstream.
metric.set_upstream_datasets([orders, customers])

# Add one more column; its dataset is added to the upstream datasets if needed.
metric.add_upstream_field(SchemaFieldUrn(customers, "discount"))

# To replace the columns instead, pass them explicitly ([] clears them):
# metric.set_upstream_datasets([orders], upstream_fields=[])

print(metric.upstream_datasets)
print(metric.upstream_fields)

client.entities.upsert(metric)
