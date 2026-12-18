"""MOVE_DOMAIN UDF generator."""

from datahub_agent_context.snowflake.udfs.base import generate_python_udf_code


def generate_move_domain_udf() -> str:
    """Generate MOVE_DOMAIN UDF using datahub-agent-context.

    This UDF wraps datahub_agent_context.mcp_tools.move_domain() to
    move a domain under another domain, or to the top level.

    Parameters:
        domain_urn (STRING): URN of the domain to move
        parent_domain_urn (STRING): New parent domain URN (use NULL to move to the top level)

    Returns:
        VARIANT: Dictionary with success status and message

    Example:
        - MOVE_DOMAIN('urn:li:domain:campaigns', 'urn:li:domain:marketing')
    """
    function_body = """from datahub_agent_context.mcp_tools import move_domain
try:
    datahub_url = _snowflake.get_generic_secret_string('datahub_url_secret')
    datahub_token = _snowflake.get_generic_secret_string('datahub_token_secret')
    datahub_url = datahub_url.rstrip('/')

    client = DataHubClient(server=datahub_url, token=datahub_token)

    with DataHubContext(client):
        return move_domain(
            domain_urn=domain_urn,
            parent_domain_urn=parent_domain_urn if parent_domain_urn else None
        )

except Exception as e:
    return {
        'success': False,
        'error': str(e)
    }"""

    return generate_python_udf_code(
        function_name="MOVE_DOMAIN",
        parameters=[
            ("domain_urn", "STRING"),
            ("parent_domain_urn", "STRING"),
        ],
        return_type="VARIANT",
        function_body=function_body,
    )
