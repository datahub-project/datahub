import re
from pathlib import Path

from datahub.ingestion.source.vertexai import vertexai_constants
from datahub.ingestion.source.vertexai.vertexai_config import VertexAIConfig
from datahub.ingestion.source.vertexai.vertexai_report import VertexAISourceReport

DOCS_DIR = Path(__file__).parents[3] / "docs" / "sources" / "vertexai"
# Calls the connector no longer makes, so their permissions are not asked for.
UNUSED_PERMISSIONS = [
    "aiplatform.endpoints.get",
    "aiplatform.trainingPipelines.get",
    "aiplatform.executions.get",
]
# Names of the recipe around the source, not of its config or report.
OTHER_NAMES = {
    "datahub_api",
    "file",
    "pipeline_name",
    "remove_stale_metadata",
    "rest_fallback",
}


def incremental_section() -> str:
    page = (DOCS_DIR / "vertexai_post.md").read_text()
    return page.split("# Reading only what changed\n", 1)[1].split("\n#", 1)[0]


def test_pre_doc_permissions_table_lists_no_unused_permission() -> None:
    table_rows = [
        line
        for line in (DOCS_DIR / "vertexai_pre.md").read_text().splitlines()
        if "| `" in line
    ]
    listed = [row.split("`")[1] for row in table_rows]
    assert "aiplatform.models.list" in listed
    assert [name for name in UNUSED_PERMISSIONS if name in listed] == []


def test_names_in_the_docs_exist_in_the_connector() -> None:
    named = set(re.findall(r"`([a-z]+(?:_[a-z]+)*)[`:]", incremental_section()))
    known = (
        set(VertexAIConfig.model_fields)
        | set(VertexAISourceReport.__dataclass_fields__)
        | OTHER_NAMES
    )
    assert named - known == set()


def test_report_entries_in_the_docs_have_the_titles_of_the_connector() -> None:
    package = Path(vertexai_constants.__file__).parent
    source = "".join(file.read_text() for file in package.glob("*.py"))
    quoted = set(re.findall(r'"([A-Z][^"]+)"', incremental_section()))
    assert quoted
    # Some name only what several titles start with, up to the colon.
    unknown = [
        title
        for title in quoted
        if f'"{title}"' not in source and f'"{title}:' not in source
    ]
    assert unknown == []
