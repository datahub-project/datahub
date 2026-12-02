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

# add_inlet / remove_outlet change one entry and keep the rest of the list.
datajob.add_inlet(DatasetUrn(platform="snowflake", name="raw.public.addresses"))
datajob.remove_outlet(
    DatasetUrn(platform="snowflake", name="analytics.public.customers_legacy")
)

# set_inlets / set_outlets replace the whole list instead:
# datajob.set_inlets([DatasetUrn(platform="snowflake", name="raw.public.customers")])

client.entities.upsert(datajob)

print(f"Inlets of {datajob_urn}: {datajob.inlets}")
print(f"Outlets of {datajob_urn}: {datajob.outlets}")
