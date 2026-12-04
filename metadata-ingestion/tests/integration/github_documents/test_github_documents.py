import hashlib
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import List
from unittest.mock import patch

import pytest
import time_machine

from datahub.ingestion.run.pipeline import Pipeline
from datahub.ingestion.source.github_documents.github_documents_source import (
    GitHubDocumentsSource,
)
from datahub.ingestion.source.repository_documents.client import RepositoryFileInfo
from datahub.testing import mce_helpers


@dataclass(frozen=True)
class BundleCase:
    fixtures: str
    golden: str
    files_processed: int
    okf_files_processed: int
    okf_parse_errors: int = 0
    okf_invalid_values: int = 0
    okf_incomplete_verified_events: int = 0
    okf_dot_paths_excluded: int = 0


CASES = {
    # An OKF 0.2 bundle: 0.3 must keep importing it unchanged.
    "okf-0.2": BundleCase(
        fixtures="fixtures",
        golden="github_documents_mces_golden.json",
        files_processed=6,
        okf_files_processed=1,
        # The malformed fixture intentionally produces one non-fatal warning.
        okf_parse_errors=1,
    ),
    # An OKF 0.3 bundle: date-only timestamps, an unquoted okf_version, an
    # unreadable stale_after, an incomplete verified event, x-datahub- keys,
    # empty values and a dot-folder.
    "okf-0.3": BundleCase(
        fixtures="fixtures_okf_0_3",
        golden="github_documents_okf_0_3_mces_golden.json",
        files_processed=5,
        okf_files_processed=2,
        okf_invalid_values=1,
        okf_incomplete_verified_events=1,
        okf_dot_paths_excluded=1,
    ),
}


@time_machine.travel(datetime(2026, 1, 1, tzinfo=timezone.utc), tick=False)
@pytest.mark.integration
@pytest.mark.parametrize("case", CASES.values(), ids=CASES.keys())
def test_github_documents_ingest(
    pytestconfig: pytest.Config, tmp_path: Path, case: BundleCase
) -> None:
    resources = Path(__file__).parent
    fixtures = resources / case.fixtures
    files: List[RepositoryFileInfo] = []
    for path in sorted(fixtures.rglob("*.md")):
        contents = path.read_bytes()
        blob = f"blob {len(contents)}\0".encode() + contents
        files.append(
            RepositoryFileInfo(
                path=path.relative_to(fixtures).as_posix(),
                size=len(contents),
                sha=hashlib.sha1(blob).hexdigest(),
            )
        )

    def fetch_file(repository: str, file_path: str, branch: str) -> str:
        assert repository == "example-org/analytics"
        assert branch == "a" * 40
        return (fixtures / file_path).read_text()

    output = tmp_path / "github_documents_mces.json"
    with patch(
        "datahub.ingestion.source.github_documents.github_documents_source.GitHubApiClient",
        autospec=True,
    ) as client_class:
        client = client_class.return_value
        client.list_matching_files.return_value = (files, False)
        client.index_file_paths = {
            file.path for file in files if file.path.endswith("index.md")
        }
        client.get_latest_commit_sha.return_value = "a" * 40
        client.fetch_file_content.side_effect = fetch_file
        pipeline = Pipeline.create(
            {
                "run_id": "github-documents-golden",
                "pipeline_name": "github-documents-golden",
                "source": {
                    "type": "github-documents",
                    "config": {
                        "repository": "example-org/analytics",
                        "github_token": "fixture-token",
                        "enable_okf": True,
                    },
                },
                "sink": {"type": "file", "config": {"filename": str(output)}},
            },
            report_to=None,
        )
        assert pipeline.ctx.graph is None
        pipeline.run()
        pipeline.raise_from_status(raise_warnings=False)

    assert isinstance(pipeline.source, GitHubDocumentsSource)
    report = pipeline.source.get_report()
    assert report.files_processed == case.files_processed
    assert report.okf_files_processed == case.okf_files_processed
    assert report.okf_parse_errors == case.okf_parse_errors
    assert report.okf_unresolved_values == 0
    assert report.okf_invalid_values == case.okf_invalid_values
    assert report.okf_incomplete_verified_events == case.okf_incomplete_verified_events
    assert report.okf_dot_paths_excluded == case.okf_dot_paths_excluded
    assert report.okf_conflicting_alias_keys == 0
    assert report.warnings
    mce_helpers.check_golden_file(
        pytestconfig,
        output_path=output,
        golden_path=resources / case.golden,
        fail_on_output_mces=True,
    )
