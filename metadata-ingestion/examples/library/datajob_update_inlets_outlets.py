# metadata-ingestion/examples/library/datajob_update_inlets_outlets.py
from datahub.metadata.urns import DatasetUrn
from datahub.sdk import DataFlowUrn, DataHubClient, DataJobUrn

client = DataHubClient.from_env()

datajob_urn = DataJobUrn(
    flow=DataFlowUrn(
        orchestrator="airflow", flow_id="daily_etl_pipeline", cluster="prod"
    ),
    job_id="transform_customer_data",
)

datajob = client.entities.get(datajob_urn)

# add_inlet / remove_inlet change one entry and keep the rest of the list:
# the job created in datajob_create_basic.py now reads raw.orders and no
# longer reads raw.addresses.
datajob.add_inlet(DatasetUrn(platform="postgres", name="raw.orders", env="PROD"))
datajob.remove_inlet(DatasetUrn(platform="postgres", name="raw.addresses", env="PROD"))

# set_inlets / set_outlets replace the whole list instead:
# datajob.set_outlets(
#     [DatasetUrn(platform="snowflake", name="analytics.dim_customers", env="PROD")]
# )

client.entities.upsert(datajob)

print(f"Inlets of {datajob_urn}: {datajob.inlets}")
print(f"Outlets of {datajob_urn}: {datajob.outlets}")
