"""Lifecycle stages: list_lifecycle_stages and set_lifecycle_stage."""

import re
from typing import Optional

from fastmcp.exceptions import ToolError

from .. import arg_validation, graphql_helpers
from ..read_backend import get_read_backend, require_existing
from ..version_requirements import destructive, idempotent, min_version, read_only

# listLifecycleStages(entityType:) and userAssignable came with setLifecycleStage's
# authorization check (#20630). Before it, any signed-in user could set any
# entity's stage, including one hidden from search, so both tools wait for it.
LIFECYCLE_MIN_OSS = "1.9.0"
LIFECYCLE_MIN_CLOUD = "2.3.0"

_STAGE_URN_PREFIX = "urn:li:lifecycleStageType:"


# URN entity type names whose GraphQL EntityType is not their camelCase split on
# capitals, from EntityTypeMapper in datahub-graphql-core.
_GRAPHQL_ENTITY_TYPE_EXCEPTIONS = {
    "corpuser": "CORP_USER",
    "mlmodel": "MLMODEL",
    "mlmodelgroup": "MLMODEL_GROUP",
    "mlfeaturetable": "MLFEATURE_TABLE",
    "mlfeature": "MLFEATURE",
    "mlprimarykey": "MLPRIMARY_KEY",
    "datahubingestionsource": "INGESTION_SOURCE",
    "datahubexecutionrequest": "EXECUTION_REQUEST",
    "datahubaccesstoken": "ACCESS_TOKEN",
    "datahubpolicy": "DATAHUB_POLICY",
    "datahubrole": "DATAHUB_ROLE",
    "datahubview": "DATAHUB_VIEW",
    "ownershiptype": "CUSTOM_OWNERSHIP_TYPE",
    "datahubconnection": "DATAHUB_CONNECTION",
    "datahubpagetemplate": "DATAHUB_PAGE_TEMPLATE",
    "datahubpagemodule": "DATAHUB_PAGE_MODULE",
    "datahubfile": "DATAHUB_FILE",
}


def _to_graphql_entity_type(entity_type: str) -> str:
    """Normalize camelCase or GraphQL enum names to EntityType enum values.

    Splitting on capitals would mangle names that are already enum-cased
    ("DOCUMENT" -> "D_O_C_U_M_E_N_T"), so those pass through untouched.
    """
    stripped = entity_type.strip()
    if "_" in stripped or stripped.isupper():
        return stripped.upper()
    exception = _GRAPHQL_ENTITY_TYPE_EXCEPTIONS.get(stripped.lower())
    if exception:
        return exception
    # Acronym-aware: erModelRelationship -> ER_MODEL_RELATIONSHIP.
    return re.sub(
        r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])", "_", stripped
    ).upper()


@read_only
@min_version(cloud=LIFECYCLE_MIN_CLOUD, oss=LIFECYCLE_MIN_OSS)
def list_lifecycle_stages(entity_type: str) -> list:
    """Return lifecycle stages evaluated for a target entity type.

    Call this BEFORE set_lifecycle_stage, passing the target GraphQL entity type
    (for example, "DOCUMENT" or "GLOSSARY_TERM"). Lifecycle stages are
    operator-defined and vary per deployment — never guess or hardcode a URN.

    Each item in the result contains:
      - urn: the value to pass as stage_urn to set_lifecycle_stage()
      - name: human-readable label (e.g. "Draft", "In Review", "Deprecated")
      - userAssignable: whether this stage can be set for entity_type
      - hideInSearch: true if entities in this stage are hidden from default search
      - allowedPreviousStages: URNs of stages that may transition into this one
        (null = any prior stage allowed; empty list = unreachable)
      - entityTypes: entity types this stage applies to (null = all types)

    Example: to move a glossary term to review, find the stage with name "In Review"
    and pass its urn to set_lifecycle_stage().
    """
    graphql_entity_type = _to_graphql_entity_type(entity_type)
    if not graphql_entity_type:
        raise ToolError(
            'list_lifecycle_stages: `entity_type` is required, e.g. "GLOSSARY_TERM".'
        )
    stages = get_read_backend().lifecycle_stages(graphql_entity_type)
    if stages is None:
        raise ToolError(
            "list_lifecycle_stages: this DataHub cannot list lifecycle stages per "
            f"entity type (DataHub Core {LIFECYCLE_MIN_OSS} or DataHub Cloud "
            f"{LIFECYCLE_MIN_CLOUD} or later is needed)."
        )
    # Returned as GMS sends them: null and [] mean different things in
    # allowedPreviousStages and entityTypes, so they must not be cleaned away.
    return stages


@destructive
@idempotent
@min_version(cloud=LIFECYCLE_MIN_CLOUD, oss=LIFECYCLE_MIN_OSS)
def set_lifecycle_stage(
    entity_urn: str,
    stage_urn: Optional[str] = None,
) -> dict:
    """Set or clear the lifecycle stage on an entity (glossary term, document, etc.).

    IMPORTANT: You MUST call list_lifecycle_stages first with the target entity type.
    Choose a result whose userAssignable field is true. Never guess or hardcode lifecycle
    stage URNs.

    stage_urn: a URN returned by list_lifecycle_stages() (e.g. "urn:li:lifecycleStageType:DRAFT"),
               or None to clear the stage and publish/activate the entity.

    Passing None makes the entity visible in default search results.
    The server rejects a move into a stage whose allowedPreviousStages excludes the entity's
    current stage — check allowedPreviousStages from list_lifecycle_stages() first.
    """
    tool = "set_lifecycle_stage"
    urn = arg_validation.require_urn(entity_urn, tool=tool, param="entity_urn")
    stage = (stage_urn or "").strip() or None
    if stage is not None and not stage.startswith(_STAGE_URN_PREFIX):
        raise ToolError(
            f"{tool}: `stage_urn` must be a lifecycle stage URN "
            f"({_STAGE_URN_PREFIX}...), got {stage!r}. Call list_lifecycle_stages "
            "and pass the urn of a stage whose userAssignable is true, or leave it "
            "out to clear the stage."
        )
    # GMS writes the stage onto any URN, so a mistyped one would become a new,
    # empty entity. A column has no entity of its own to check (require_existing
    # checks its dataset), and stages are set on whole entities.
    if urn.startswith("urn:li:schemaField:"):
        raise ToolError(
            f"{tool}: lifecycle stages are set on entities, not columns. Pass the "
            "dataset's URN instead of the schemaField URN."
        )
    require_existing(get_read_backend(), urn)

    result = graphql_helpers.execute_write(
        graphql_helpers.get_datahub_client()._graph,
        query=graphql_helpers.load_gql_document("lifecycle.gql"),
        operation_name="setLifecycleStage",
        variables={"urn": urn, "lifecycleStageUrn": stage},
        unknown_outcome_hint=(
            "Setting the same stage again changes nothing more, so it is safe to "
            "call set_lifecycle_stage again with the same arguments."
        ),
    )
    if not result.get("setLifecycleStage"):
        raise ToolError(
            f"{tool}: DataHub did not apply the change (setLifecycleStage "
            "returned false)."
        )
    return {"success": True, "urn": urn, "lifecycleStage": stage}
