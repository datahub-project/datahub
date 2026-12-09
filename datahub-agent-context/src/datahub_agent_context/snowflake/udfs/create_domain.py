"""CREATE_DOMAIN UDF generator."""

from datahub_agent_context.snowflake.udfs.base import generate_python_udf_code


def generate_create_domain_udf() -> str:
    """Generate CREATE_DOMAIN UDF using datahub-agent-context.

    This UDF wraps datahub_agent_context.mcp_tools.create_domain() to
    create a domain, or return the existing domain with the same name and parent.

    Parameters:
        name (STRING): Display name of the domain
        description (STRING): Optional description (use NULL for none)
        parent_domain_urn (STRING): Optional parent domain URN (use NULL for a top-level domain)

    Returns:
        VARIANT: Dictionary with success, domain_urn, created and an optional note

    Example:
        - CREATE_DOMAIN('Marketing', 'Marketing analytics assets', NULL)
    """
    function_body = """from datahub_agent_context.mcp_tools import create_domain
try:
    datahub_url = _snowflake.get_generic_secret_string('datahub_url_secret')
    datahub_token = _snowflake.get_generic_secret_string('datahub_token_secret')
    datahub_url = datahub_url.rstrip('/')

    client = DataHubClient(server=datahub_url, token=datahub_token)

    with DataHubContext(client):
        return create_domain(
            name=name,
            description=description if description else None,
            parent_domain_urn=parent_domain_urn if parent_domain_urn else None
        )

except Exception as e:
    return {
        'success': False,
        'error': str(e)
    }"""

    return generate_python_udf_code(
        function_name="CREATE_DOMAIN",
        parameters=[
            ("name", "STRING"),
            ("description", "STRING"),
            ("parent_domain_urn", "STRING"),
        ],
        return_type="VARIANT",
        function_body=function_body,
    )
