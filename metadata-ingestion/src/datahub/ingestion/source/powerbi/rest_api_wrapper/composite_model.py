import json
import re
from typing import Dict, List, Optional
from urllib.parse import unquote, urlparse

from datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes import (
    AnalysisServicesModel,
    RemoteModelReference,
    is_azure_analysis_services_server,
)

# Power BI Desktop names the shared expression of a "DirectQuery to Power BI
# semantic model" connection `DirectQuery to AS - <Model Name>`.
REMOTE_MODEL_EXPRESSION_PREFIX = "DirectQuery to AS - "

# A Power BI dataset's XMLA endpoint: `powerbi://api.powerbi.com/v1.0/myorg/
# <Workspace>`. Older connections spell the same endpoint with an https URL on
# one of these hosts. Any other AnalysisServices server (`asazure://`, an
# on-premises instance) is not a Power BI dataset.
POWERBI_XMLA_SCHEME = "powerbi"
POWERBI_XMLA_HOSTS = ("api.powerbi.com", "analysis.windows.net")

# The body of an M text literal, which escapes a quote by doubling it.
M_TEXT_BODY = r'(?:[^"]|"")+'
# `AnalysisServices.Database("<url>", "<database>"[, [Catalog="...", ...]])`.
ANALYSIS_SERVICES_DATABASE_RE = re.compile(
    r"AnalysisServices\.Database\(\s*"
    rf'"(?P<url>{M_TEXT_BODY})"\s*,\s*'
    rf'"(?P<database>{M_TEXT_BODY})"'
    r'(?:\s*,\s*\[(?P<options>(?:"(?:[^"]|"")*"|[^\]"])*)\])?'
)
CATALOG_OPTION_RE = re.compile(rf'Catalog\s*=\s*"({M_TEXT_BODY})"')
# A dataset id as the XMLA endpoint exposes it: the bare GUID or the
# `sobe_wowvirtualserver-<guid>` catalog name of a Power BI dataset.
DATASET_ID_RE = re.compile(
    r"^(?:sobe_wowvirtualserver-)?"
    r"([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})$"
)


# M comments outside string literals. Strings are matched first and kept, so
# the `//` of a `powerbi://` URL is not taken for a comment.
M_STRING_OR_COMMENT_RE = re.compile(r'"(?:[^"]|"")*"|//[^\n]*|/\*.*?\*/', re.DOTALL)


def _without_comments(expression: str) -> str:
    # A connection kept as a comment above the live one must not be matched.
    return M_STRING_OR_COMMENT_RE.sub(
        lambda m: m.group(0) if m.group(0).startswith('"') else " ", expression
    )


def is_analysis_services_expression(expression: str) -> bool:
    return (
        ANALYSIS_SERVICES_DATABASE_RE.search(_without_comments(expression)) is not None
    )


def _m_text(literal_body: str) -> str:
    return literal_body.replace('""', '"')


def _dataset_id(value: Optional[str]) -> Optional[str]:
    if value is None:
        return None
    match = DATASET_ID_RE.match(value.strip())
    return match.group(1).casefold() if match else None


def _is_powerbi_endpoint(url: str) -> bool:
    parsed = urlparse(url)
    if parsed.scheme.casefold() == POWERBI_XMLA_SCHEME:
        return True
    host = (parsed.hostname or "").casefold()
    return any(host == h or host.endswith("." + h) for h in POWERBI_XMLA_HOSTS)


def _workspace_name(url: str) -> Optional[str]:
    segment = urlparse(url).path.rstrip("/").rsplit("/", 1)[-1]
    name = unquote(segment).strip()
    return name or None


def parse_remote_model_reference(
    expression_name: str, expression: str
) -> Optional[RemoteModelReference]:
    """The Power BI semantic model a `DirectQuery to AS` shared expression
    connects to, or None when the expression is not an
    AnalysisServices.Database call over a Power BI workspace endpoint.

    The model name is the call's database argument; when that argument is
    itself a dataset id, the name is taken from the expression's own
    `DirectQuery to AS - <Model Name>` title (and stays the id otherwise).
    A dataset id is kept from the `Catalog` option or the database argument
    when either carries one."""
    match = ANALYSIS_SERVICES_DATABASE_RE.search(_without_comments(expression))
    if match is None:
        return None
    url = _m_text(match.group("url")).strip()
    if not _is_powerbi_endpoint(url):
        return None
    workspace_name = _workspace_name(url)
    if workspace_name is None:
        return None

    database = _m_text(match.group("database")).strip()
    options = match.group("options") or ""
    catalog_match = CATALOG_OPTION_RE.search(options)
    catalog = _m_text(catalog_match.group(1)) if catalog_match else None
    dataset_id = _dataset_id(catalog) or _dataset_id(database)

    model_name = database
    if _dataset_id(database) is not None and expression_name.startswith(
        REMOTE_MODEL_EXPRESSION_PREFIX
    ):
        model_name = expression_name[len(REMOTE_MODEL_EXPRESSION_PREFIX) :].strip()
    if not model_name:
        return None
    return RemoteModelReference(
        workspace_name=workspace_name,
        model_name=model_name,
        dataset_id=dataset_id,
    )


def analysis_services_targets(
    expressions: Dict[str, str],
) -> Dict[str, Optional[RemoteModelReference]]:
    """Shared-expression name -> what its AnalysisServices.Database call
    points at: a Power BI semantic model, or None for any other Analysis
    Services server. Expressions that are not AnalysisServices calls are
    absent."""
    targets: Dict[str, Optional[RemoteModelReference]] = {}
    for name, expression in expressions.items():
        if is_analysis_services_expression(expression):
            targets[name] = parse_remote_model_reference(name, expression)
    return targets


def azure_analysis_services_models(
    expression: str, connected_models: List[AnalysisServicesModel]
) -> List[AnalysisServicesModel]:
    """Azure Analysis Services models an M expression reads.

    `connected_models` are the models of the whole dataset. They are used when
    the expression reads Analysis Services without naming the server and
    database literally (parameters, or a shared `DirectQuery to AS`
    expression). A table with any other source reads none of them."""
    expression = _without_comments(expression)
    literal = [
        AnalysisServicesModel(
            server=_m_text(match.group("url")).strip(),
            database=_m_text(match.group("database")).strip(),
        )
        for match in ANALYSIS_SERVICES_DATABASE_RE.finditer(expression)
    ]
    if literal:
        return [m for m in literal if is_azure_analysis_services_server(m.server)]
    if (
        "AnalysisServices.Database" in expression
        or REMOTE_MODEL_EXPRESSION_PREFIX in expression
    ):
        return connected_models
    return []


def remote_model_key(workspace_name: str, model_name: str) -> str:
    """Case-folded (workspace, model) key of the run-wide name index; Power
    BI compares both names case-insensitively. JSON-encoded so a `/` (or any
    other character) inside either name cannot make two pairs collide."""
    return json.dumps(
        [workspace_name.strip().casefold(), model_name.strip().casefold()]
    )
