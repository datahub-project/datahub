"""CREATE_DATA_PRODUCT UDF generator."""

from datahub_agent_context.snowflake.udfs.base import generate_python_udf_code


def generate_create_data_product_udf() -> str:
    """Generate CREATE_DATA_PRODUCT UDF using datahub-agent-context.

    This UDF wraps datahub_agent_context.mcp_tools.create_data_product() to
    create a data product in a domain, or return the existing one with the same name.

    Parameters:
        domain_urn (STRING): URN of the domain the data product belongs to
        name (STRING): Display name of the data product
        description (STRING): Optional description (use NULL for none)
        parent_data_product_urn (STRING): Optional parent data product URN (use NULL for none)

    Returns:
        VARIANT: Dictionary with success, data_product_urn, created and an optional note

    Example:
        - CREATE_DATA_PRODUCT('urn:li:domain:marketing', 'Campaign Performance', NULL, NULL)
    """
    function_body = """from datahub_agent_context.mcp_tools import create_data_product
try:
    datahub_url = _snowflake.get_generic_secret_string('datahub_url_secret')
    datahub_token = _snowflake.get_generic_secret_string('datahub_token_secret')
    datahub_url = datahub_url.rstrip('/')

    client = DataHubClient(server=datahub_url, token=datahub_token)

    with DataHubContext(client):
        return create_data_product(
            domain_urn=domain_urn,
            name=name,
            description=description if description else None,
            parent_data_product_urn=parent_data_product_urn if parent_data_product_urn else None
        )

except Exception as e:
    return {
        'success': False,
        'error': str(e)
    }"""

    return generate_python_udf_code(
        function_name="CREATE_DATA_PRODUCT",
        parameters=[
            ("domain_urn", "STRING"),
            ("name", "STRING"),
            ("description", "STRING"),
            ("parent_data_product_urn", "STRING"),
        ],
        return_type="VARIANT",
        function_body=function_body,
    )
