from pathlib import Path

DOCS_DIR = Path(__file__).parents[3] / "docs" / "sources" / "vertexai"
# Calls the connector no longer makes, so their permissions are not asked for.
UNUSED_PERMISSIONS = [
    "aiplatform.endpoints.get",
    "aiplatform.trainingPipelines.get",
    "aiplatform.executions.get",
]


def test_pre_doc_permissions_table_lists_no_unused_permission() -> None:
    table_rows = [
        line
        for line in (DOCS_DIR / "vertexai_pre.md").read_text().splitlines()
        if "| `" in line
    ]
    listed = [row.split("`")[1] for row in table_rows]
    assert "aiplatform.models.list" in listed
    assert [name for name in UNUSED_PERMISSIONS if name in listed] == []
