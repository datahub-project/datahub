import re
from pathlib import Path
from typing import List

from datahub.ingestion.source.vertexai.vertexai_config import VertexAIConfig

DOCS_DIR = Path(__file__).parents[3] / "docs" / "sources" / "vertexai"
BREAKING_CHANGES = Path(__file__).parents[4] / "docs" / "how" / "breaking-changes.md"
# Calls the connector no longer makes, so their permissions are not asked for.
UNUSED_PERMISSIONS = [
    "aiplatform.endpoints.get",
    "aiplatform.trainingPipelines.get",
    "aiplatform.executions.get",
]


def read_doc(name: str) -> str:
    return (DOCS_DIR / name).read_text()


def field_description(name: str) -> str:
    description = VertexAIConfig.model_fields[name].description
    assert description is not None
    return description


def doc_paragraph(doc: str, heading: str) -> str:
    (paragraph,) = [p for p in doc.split("\n\n") if p.startswith(heading)]
    return paragraph


def sentences(text: str) -> List[str]:
    return re.split(r"(?<=[.!?])\s+", text)


NEGATION = re.compile(r"\b(?:no|not|never|none)\b", re.IGNORECASE)
APPLIES_WHEN_ON = re.compile(r"\b(?:when|with)\b[^,]*\b(?:on|enabled)\b", re.IGNORECASE)


def one_budget_sentence(text: str) -> str:
    (claim,) = [s for s in sentences(text) if "one budget" in s]
    return claim


def assert_one_budget_for_all_projects_and_regions(text: str) -> None:
    claim = one_budget_sentence(text)
    before, _, after = claim.partition("one budget")
    assert not NEGATION.search(before)
    assert "all projects and regions" in after
    # A budget of its own per project or region is only ever named to deny it.
    for own in re.finditer(
        r"each project|each region|per region|separately|its own|their own|own budget",
        claim,
    ):
        assert NEGATION.search(claim[: own.start()])


def assert_budget_covers_every_request_and_retry_attempt(text: str) -> None:
    claim = one_budget_sentence(text)
    assert "every" in claim and "request" in claim and "retry attempt" in claim


def assert_budget_applies_only_when_on(sentence: str) -> None:
    assert APPLIES_WHEN_ON.search(sentence)


def assert_per_project_per_region_is_only_googles_quota(text: str) -> None:
    per_pair = [s for s in sentences(text) if "per project" in s]
    assert per_pair
    assert all("Google" in s for s in per_pair)


def assert_requests_are_not_limited_with_rate_limit_off(text: str) -> None:
    off = [s for s in sentences(text) if " off" in s]
    assert any("not limited" in s for s in off)


def test_requests_per_min_description_names_one_budget_for_the_run() -> None:
    description = field_description("requests_per_min")
    assert_one_budget_for_all_projects_and_regions(description)
    assert_budget_covers_every_request_and_retry_attempt(description)
    assert_per_project_per_region_is_only_googles_quota(description)
    (switch,) = [s for s in sentences(description) if "`rate_limit`" in s]
    assert_budget_applies_only_when_on(switch)


def test_rate_limit_description_names_one_budget_for_the_run() -> None:
    description = field_description("rate_limit")
    assert_one_budget_for_all_projects_and_regions(description)
    assert_budget_covers_every_request_and_retry_attempt(description)
    assert_budget_applies_only_when_on(one_budget_sentence(description))
    assert_requests_are_not_limited_with_rate_limit_off(description)


def test_pre_doc_names_one_budget_for_the_run() -> None:
    paragraph = doc_paragraph(read_doc("vertexai_pre.md"), "**Rate limiting**")
    assert_one_budget_for_all_projects_and_regions(paragraph)
    assert_budget_covers_every_request_and_retry_attempt(paragraph)
    assert_budget_applies_only_when_on(one_budget_sentence(paragraph))
    assert_per_project_per_region_is_only_googles_quota(paragraph)
    assert_requests_are_not_limited_with_rate_limit_off(paragraph)


def test_pre_doc_says_turn_on_rate_limit_when_report_shows_quota_waits() -> None:
    paragraph = doc_paragraph(read_doc("vertexai_pre.md"), "**Rate limiting**")
    (advice,) = [s for s in sentences(paragraph) if "quota waits" in s]
    assert "report" in advice
    assert "rate_limit" in advice


def test_breaking_changes_has_the_vertex_ai_rate_limit_entry() -> None:
    # Found by its heading anywhere in the file, so it holds after a release
    # renames the "Next" section.
    headings = [
        line
        for line in BREAKING_CHANGES.read_text().splitlines()
        if line.startswith("### Vertex AI: `rate_limit` paces every request")
    ]
    assert len(headings) == 1


def test_pre_doc_permissions_table_lists_no_unused_permission() -> None:
    table_rows = [
        line for line in read_doc("vertexai_pre.md").splitlines() if "| `" in line
    ]
    listed = [row.split("`")[1] for row in table_rows]
    assert "aiplatform.models.list" in listed
    assert [name for name in UNUSED_PERMISSIONS if name in listed] == []
