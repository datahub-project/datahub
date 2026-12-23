import json

from tests.e2e.utils import run_datahub_cmd


def verify_semantic_content_exists(auth_session, urn: str) -> bool:
    """Check if semanticContent aspect exists for a document."""
    result = run_datahub_cmd(
        ["get", "--urn", urn, "-a", "semanticContent"],
        env={
            "DATAHUB_GMS_URL": auth_session.gms_url(),
            "DATAHUB_GMS_TOKEN": auth_session.gms_token(),
        },
    )

    if result.exit_code != 0:
        return False

    try:
        aspect_data = json.loads(result.stdout)
        return aspect_data.get("semanticContent") is not None
    except (json.JSONDecodeError, KeyError):
        return False
