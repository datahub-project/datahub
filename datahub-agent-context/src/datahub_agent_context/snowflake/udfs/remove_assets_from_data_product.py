"""REMOVE_ASSETS_FROM_DATA_PRODUCT UDF generator."""

from datahub_agent_context.snowflake.udfs.base import generate_python_udf_code


def generate_remove_assets_from_data_product_udf() -> str:
    """Generate REMOVE_ASSETS_FROM_DATA_PRODUCT UDF using datahub-agent-context.

    This UDF wraps datahub_agent_context.mcp_tools.remove_assets_from_data_product() to
    remove assets from a data product, skipping assets not in it.

    Parameters:
        data_product_urn (STRING): URN of the data product
        entity_urns (STRING): JSON array of asset URNs to remove

    Returns:
        VARIANT: Dictionary with success, removed, not_in_data_product and message

    Example:
        - REMOVE_ASSETS_FROM_DATA_PRODUCT('urn:li:dataProduct:campaigns', '["urn:li:dataset:(...)"]')
    """
    function_body = """from datahub_agent_context.mcp_tools import remove_assets_from_data_product
import json
try:
    datahub_url = _snowflake.get_generic_secret_string('datahub_url_secret')
    datahub_token = _snowflake.get_generic_secret_string('datahub_token_secret')
    datahub_url = datahub_url.rstrip('/')

    client = DataHubClient(server=datahub_url, token=datahub_token)

    entity_urn_list = json.loads(entity_urns) if isinstance(entity_urns, str) else entity_urns

    with DataHubContext(client):
        return remove_assets_from_data_product(
            data_product_urn=data_product_urn,
            entity_urns=entity_urn_list
        )

except Exception as e:
    return {
        'success': False,
        'error': str(e)
    }"""

    return generate_python_udf_code(
        function_name="REMOVE_ASSETS_FROM_DATA_PRODUCT",
        parameters=[
            ("data_product_urn", "STRING"),
            ("entity_urns", "STRING"),
        ],
        return_type="VARIANT",
        function_body=function_body,
    )
