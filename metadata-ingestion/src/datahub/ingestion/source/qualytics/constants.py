"""Stable identifiers shared across the connector.

Anything here is effectively a contract with DataHub or with already-emitted metadata:
changing a value orphans entities that were emitted under the old one.
"""

from typing import Final

# DataHub platform id for Qualytics: the custom-assertion type and the platform in
# every assertion's dataPlatformInstance. Must match the platform registered in
# DataHub's bootstrap_mcps/data-platforms.yaml.
PLATFORM: Final = "qualytics"

# Qualytics' own API root path. It is configured per deployment, so "/api" is the
# default rather than a guarantee.
DEFAULT_API_ROOT_PATH: Final = "/api"

# API paths, relative to the configured `base_url` (which already ends in the root path,
# e.g. https://acme.qualytics.io/api). The spec's own path keys INCLUDE the root path --
# `/api/datastores` there is `/datastores` here -- which is why
# tests/unit/test_api_paths.py joins the two before comparing. Every path in
# CONSUMED_PATHS is verified against tests/unit/qualytics/fixtures/openapi.json by that test. Do
# not add one from memory; read the spec.

# Not in CONSUMED_PATHS: a deployment does not list its own spec among its paths.
OPENAPI_PATH: Final = "/openapi.json"

DATASTORES_PATH: Final = "/datastores"
CONTAINERS_PATH: Final = "/containers"
# Latest profile for a container, and the latest per-field profiles under it.
CONTAINER_PROFILE_PATH: Final = "/containers/{id}/profile"
CONTAINER_FIELD_PROFILES_PATH: Final = "/containers/{id}/field-profiles"
# The collection-level field-profiles endpoint. Only a cheap capability probe in
# test_connection; real profile reads use the per-container path above.
FIELD_PROFILES_PATH: Final = "/field-profiles"
QUALITY_CHECKS_PATH: Final = "/quality-checks"
ANOMALIES_PATH: Final = "/anomalies"

# Paths the client actually requests, and the paths the spec fixture is trimmed to. An
# entry no code calls turns a contract test into decoration; a path we call but omit is
# unguarded.
CONSUMED_PATHS: Final = (
    DATASTORES_PATH,
    CONTAINERS_PATH,
    CONTAINER_PROFILE_PATH,
    CONTAINER_FIELD_PROFILES_PATH,
    FIELD_PROFILES_PATH,
    QUALITY_CHECKS_PATH,
    ANOMALIES_PATH,
)
