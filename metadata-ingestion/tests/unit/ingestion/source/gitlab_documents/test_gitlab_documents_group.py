from typing import Dict, List, Tuple
from unittest.mock import MagicMock

import pytest
import requests_mock

from datahub.configuration.common import ConfigurationWarning
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.control_workunit import StaleRemovalForceKeep
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.gitlab_documents.gitlab_documents_config import (
    GitLabDocumentsSourceConfig,
)
from datahub.ingestion.source.gitlab_documents.gitlab_documents_source import (
    GitLabDocumentsSource,
)
from datahub.metadata.schema_classes import DocumentInfoClass

BASE = "https://gitlab.example.com"
GROUP_API = f"{BASE}/api/v4/groups/acme%2Fdata/projects"


def _project_api(path: str) -> str:
    return f"{BASE}/api/v4/projects/{path.replace('/', '%2F')}"


def _source(**config: object) -> GitLabDocumentsSource:
    return GitLabDocumentsSource(
        GitLabDocumentsSourceConfig.model_validate(
            {"gitlab_token": "glpat-test", "base_url": BASE, **config}
        ),
        PipelineContext(run_id="test-run"),
    )


def _mock_project(
    m: requests_mock.Mocker, path: str, branch: str, files: Dict[str, str]
) -> None:
    api = _project_api(path)
    m.get(f"{api}/repository/branches/{branch}", json={"commit": {"id": f"sha-{path}"}})
    m.get(
        f"{api}/repository/tree",
        json=[{"id": f"blob-{name}", "type": "blob", "path": name} for name in files],
    )
    for name, text in files.items():
        m.get(f"{api}/repository/files/{name}/raw", text=text)


def _mock_group(m: requests_mock.Mocker, projects: List[Dict[str, object]]) -> None:
    m.get(GROUP_API, json=projects)


def _infos(source: GitLabDocumentsSource) -> List[DocumentInfoClass]:
    return _infos_and_kept(source)[0]


def _infos_and_kept(
    source: GitLabDocumentsSource,
) -> Tuple[List[DocumentInfoClass], List[str]]:
    infos: List[DocumentInfoClass] = []
    kept: List[str] = []
    for wu in source.get_workunits_internal():
        if isinstance(wu, StaleRemovalForceKeep):
            kept.extend(wu.urns)
        elif isinstance(wu, MetadataWorkUnit):
            info = wu.get_aspect_of_type(DocumentInfoClass)
            if info is not None:
                infos.append(info)
    return infos, kept


def test_config_needs_repositories_or_a_group() -> None:
    with pytest.raises(ValueError):
        _source()


def test_repository_is_deprecated_and_hidden_from_the_docs() -> None:
    properties = GitLabDocumentsSourceConfig.model_json_schema()["properties"]
    assert "repository" not in properties
    assert "repositories" in properties

    with pytest.warns(ConfigurationWarning, match="repository is deprecated"):
        legacy = GitLabDocumentsSourceConfig.model_validate(
            {"gitlab_token": "glpat-test", "repository": "acme/data/docs"}
        )
    assert legacy.repository == "acme/data/docs"
    assert not legacy.multi_repository

    current = GitLabDocumentsSourceConfig.model_validate(
        {"gitlab_token": "glpat-test", "repositories": ["acme/data/docs"]}
    )
    assert current.multi_repository


def test_group_options_need_a_group() -> None:
    with pytest.raises(ValueError):
        _source(repository="acme/one", max_projects=5)


def test_config_parses_repositories_on_one_instance_and_drops_duplicates() -> None:
    config = GitLabDocumentsSourceConfig.model_validate(
        {
            "gitlab_token": "glpat-test",
            "repository": f"{BASE}/acme/one/-/tree/main",
            "repositories": ["acme/two", f"{BASE}/acme/one", "acme/two"],
        }
    )
    assert config.base_url == BASE
    assert config.explicit_repositories == ["acme/one", "acme/two"]


def test_group_run_imports_each_project_with_its_own_default_branch() -> None:
    source = _source(group="acme/data", create_repo_root_document=True)
    with requests_mock.Mocker() as m:
        _mock_group(
            m,
            [
                {"path_with_namespace": "acme/data/a", "default_branch": "main"},
                {"path_with_namespace": "acme/data/sub/b", "default_branch": "trunk"},
            ],
        )
        _mock_project(m, "acme/data/a", "main", {"a.md": "# A"})
        _mock_project(m, "acme/data/sub/b", "trunk", {"b.md": "# B"})
        infos = _infos(source)

    repos = {info.customProperties["gitlab_repo"] for info in infos}
    assert repos == {"acme/data/a", "acme/data/sub/b"}
    root_titles = {
        info.title
        for info in infos
        if info.customProperties.get("is_repo_root_document") == "true"
    }
    assert root_titles == {"a", "b"}
    assert source.report.repositories_imported == 2
    assert not source.report.failures


def test_group_projects_nest_under_the_parent_document() -> None:
    parent = "urn:li:document:handbook"
    source = _source(group="acme/data", parent_document_urn=parent)
    with requests_mock.Mocker() as m:
        _mock_group(
            m, [{"path_with_namespace": "acme/data/a", "default_branch": "main"}]
        )
        _mock_project(m, "acme/data/a", "main", {"a.md": "# A"})
        infos = _infos(source)

    [root] = [
        info
        for info in infos
        if info.customProperties.get("is_repo_root_document") == "true"
    ]
    assert root.parentDocument is not None
    assert root.parentDocument.document == parent


def test_project_pattern_narrows_group_projects_but_not_named_ones() -> None:
    source = _source(
        group="acme/data",
        repositories=["acme/other/named"],
        project_pattern={"deny": ["acme/data/skip.*"]},
    )
    with requests_mock.Mocker() as m:
        _mock_group(
            m,
            [
                {"path_with_namespace": "acme/data/keep", "default_branch": "main"},
                {"path_with_namespace": "acme/data/skip-me", "default_branch": "main"},
            ],
        )
        m.get(_project_api("acme/other/named"), json={"default_branch": "main"})
        _mock_project(m, "acme/data/keep", "main", {"k.md": "# K"})
        _mock_project(m, "acme/other/named", "main", {"n.md": "# N"})
        infos = _infos(source)

    assert {info.customProperties["gitlab_repo"] for info in infos} == {
        "acme/data/keep",
        "acme/other/named",
    }


def test_configured_branch_overrides_each_projects_default_branch() -> None:
    source = _source(group="acme/data", branch="docs", create_repo_root_document=False)
    with requests_mock.Mocker() as m:
        _mock_group(
            m, [{"path_with_namespace": "acme/data/a", "default_branch": "main"}]
        )
        _mock_project(m, "acme/data/a", "docs", {"a.md": "# A"})
        infos = _infos(source)

    assert [info.customProperties["gitlab_branch"] for info in infos] == ["docs"]


def _set_last_run(source: GitLabDocumentsSource, urn: str) -> None:
    handler = source.stale_entity_removal_handler
    handler.checkpointing_enabled = True
    source.state_provider.get_last_checkpoint = MagicMock(  # type: ignore[method-assign]
        return_value=MagicMock(state=MagicMock(urns=[urn]))
    )


def test_a_failing_project_is_skipped_and_previous_documents_are_kept() -> None:
    source = _source(group="acme/data", create_repo_root_document=False)
    previous_urn = "urn:li:document:gitlab.acme.data.broken.old-1234"
    _set_last_run(source, previous_urn)
    with requests_mock.Mocker() as m:
        _mock_group(
            m,
            [
                {"path_with_namespace": "acme/data/broken", "default_branch": "main"},
                {"path_with_namespace": "acme/data/ok", "default_branch": "main"},
            ],
        )
        m.get(
            f"{_project_api('acme/data/broken')}/repository/branches/main",
            status_code=404,
        )
        _mock_project(m, "acme/data/ok", "main", {"ok.md": "# OK"})
        infos, kept = _infos_and_kept(source)

    assert {info.customProperties["gitlab_repo"] for info in infos} == {"acme/data/ok"}
    assert list(source.report.repositories_failed) == ["acme/data/broken"]
    assert "Repository skipped" in {w.title for w in source.report.warnings}
    assert not source.report.failures
    assert previous_urn in kept


def test_run_fails_when_no_project_could_be_imported() -> None:
    source = _source(group="acme/data")
    with requests_mock.Mocker() as m:
        _mock_group(
            m, [{"path_with_namespace": "acme/data/a", "default_branch": "main"}]
        )
        m.get(
            f"{_project_api('acme/data/a')}/repository/branches/main", status_code=403
        )
        with pytest.raises(RuntimeError):
            list(source.get_workunits_internal())


def test_projects_without_a_default_branch_are_skipped_and_named() -> None:
    # A token below Reporter sees the project but not its default branch.
    source = _source(group="acme/data")
    with requests_mock.Mocker() as m:
        _mock_group(m, [{"path_with_namespace": "acme/data/a", "default_branch": None}])
        with pytest.raises(RuntimeError):
            list(source.get_workunits_internal())

    [warning] = list(source.report.warnings)
    assert warning.title == "Repository skipped"
    assert "Reporter" in "".join(warning.context)


def test_group_larger_than_max_projects_keeps_previous_documents() -> None:
    source = _source(group="acme/data", max_projects=1, create_repo_root_document=False)
    previous_urn = "urn:li:document:gitlab.acme.data.b.old-1234"
    _set_last_run(source, previous_urn)
    with requests_mock.Mocker() as m:
        _mock_group(
            m,
            [
                {"path_with_namespace": "acme/data/a", "default_branch": "main"},
                {"path_with_namespace": "acme/data/b", "default_branch": "main"},
            ],
        )
        _mock_project(m, "acme/data/a", "main", {"a.md": "# A"})
        _, kept = _infos_and_kept(source)

    assert "Group projects truncated by max_projects" in {
        w.title for w in source.report.warnings
    }
    assert previous_urn in kept


def test_empty_group_imports_nothing_and_keeps_previous_documents() -> None:
    source = _source(group="acme/data")
    previous_urn = "urn:li:document:gitlab.acme.data.a.old-1234"
    _set_last_run(source, previous_urn)
    with requests_mock.Mocker() as m:
        _mock_group(m, [])
        infos, kept = _infos_and_kept(source)

    assert "No repositories to import" in {w.title for w in source.report.warnings}
    assert infos == []
    assert kept == [previous_urn]


def test_test_connection_checks_the_first_group_project() -> None:
    config = {"gitlab_token": "glpat-test", "base_url": BASE, "group": "acme/data"}
    with requests_mock.Mocker() as m:
        _mock_group(
            m, [{"path_with_namespace": "acme/data/a", "default_branch": "main"}]
        )
        m.get(
            f"{_project_api('acme/data/a')}/repository/branches/main",
            json={"commit": {"id": "abc123"}},
        )
        m.get(f"{_project_api('acme/data/a')}/repository/tree", json=[])
        report = GitLabDocumentsSource.test_connection(config)
    assert report.basic_connectivity is not None
    assert report.basic_connectivity.capable is True

    with requests_mock.Mocker() as m:
        _mock_group(m, [])
        report = GitLabDocumentsSource.test_connection(config)
    assert report.basic_connectivity is not None
    assert report.basic_connectivity.capable is False


def test_project_pattern_is_applied_before_max_projects() -> None:
    source = _source(
        group="acme/data",
        max_projects=1,
        project_pattern={"allow": ["acme/data/wanted"]},
        create_repo_root_document=False,
    )
    with requests_mock.Mocker() as m:
        _mock_group(
            m,
            [
                {"path_with_namespace": "acme/data/a", "default_branch": "main"},
                {"path_with_namespace": "acme/data/b", "default_branch": "main"},
                {"path_with_namespace": "acme/data/wanted", "default_branch": "main"},
            ],
        )
        _mock_project(m, "acme/data/wanted", "main", {"w.md": "# W"})
        infos = _infos(source)

    assert [info.customProperties["gitlab_repo"] for info in infos] == [
        "acme/data/wanted"
    ]
    assert not source.report.warnings


def test_named_repositories_use_their_default_branches() -> None:
    source = _source(
        repositories=["acme/one", "acme/gone"], create_repo_root_document=False
    )
    with requests_mock.Mocker() as m:
        m.get(_project_api("acme/one"), json={"default_branch": "trunk"})
        m.get(_project_api("acme/gone"), status_code=404)
        _mock_project(m, "acme/one", "trunk", {"o.md": "# O"})
        infos = _infos(source)

    assert [info.customProperties["gitlab_branch"] for info in infos] == ["trunk"]
    assert list(source.report.repositories_failed) == ["acme/gone"]
    [warning] = list(source.report.warnings)
    # The API error is reported, not a guess that the project is empty.
    assert "404" in "".join(warning.context)


def test_group_listing_supplies_a_branch_a_named_lookup_missed() -> None:
    source = _source(
        group="acme/data",
        repositories=["acme/data/a"],
        create_repo_root_document=False,
    )
    with requests_mock.Mocker() as m:
        m.get(_project_api("acme/data/a"), json={"default_branch": None})
        _mock_group(
            m, [{"path_with_namespace": "acme/data/a", "default_branch": "main"}]
        )
        _mock_project(m, "acme/data/a", "main", {"a.md": "# A"})
        infos = _infos(source)

    assert [info.customProperties["gitlab_branch"] for info in infos] == ["main"]
    assert not source.report.repositories_failed


def test_projects_differing_only_in_case_are_imported_once() -> None:
    # GitLab paths are case-insensitive, so these all name one project.
    config = GitLabDocumentsSourceConfig.model_validate(
        {"gitlab_token": "glpat-test", "repositories": ["Acme/One", "acme/one"]}
    )
    assert config.explicit_repositories == ["Acme/One"]

    source = _source(
        group="acme/data",
        repositories=["Acme/Data/A"],
        create_repo_root_document=False,
    )
    with requests_mock.Mocker() as m:
        m.get(_project_api("Acme/Data/A"), json={"default_branch": "main"})
        _mock_group(
            m, [{"path_with_namespace": "acme/data/a", "default_branch": "main"}]
        )
        _mock_project(m, "Acme/Data/A", "main", {"a.md": "# A"})
        infos = _infos(source)

    assert len(infos) == 1
    assert source.report.repositories_imported == 1


def test_named_repositories_are_imported_when_the_group_cannot_be_listed() -> None:
    source = _source(
        group="acme/data",
        repositories=["acme/other/named"],
        create_repo_root_document=False,
    )
    previous_urn = "urn:li:document:gitlab.acme.data.a.old-1234"
    _set_last_run(source, previous_urn)
    with requests_mock.Mocker() as m:
        m.get(GROUP_API, status_code=403)
        m.get(_project_api("acme/other/named"), json={"default_branch": "main"})
        _mock_project(m, "acme/other/named", "main", {"n.md": "# N"})
        infos, kept = _infos_and_kept(source)

    assert {info.customProperties["gitlab_repo"] for info in infos} == {
        "acme/other/named"
    }
    assert "Group projects not listed" in {w.title for w in source.report.warnings}
    assert previous_urn in kept


def test_a_group_listing_failure_fails_a_group_only_run() -> None:
    source = _source(group="acme/data")
    with requests_mock.Mocker() as m:
        m.get(GROUP_API, status_code=403)
        with pytest.raises(RuntimeError):
            list(source.get_workunits_internal())


def test_test_connection_checks_a_project_the_pattern_allows() -> None:
    config = {
        "gitlab_token": "glpat-test",
        "base_url": BASE,
        "group": "acme/data",
        "project_pattern": {"allow": ["acme/data/b"]},
    }
    with requests_mock.Mocker() as m:
        _mock_group(
            m,
            [
                {"path_with_namespace": "acme/data/a", "default_branch": "main"},
                {"path_with_namespace": "acme/data/b", "default_branch": "main"},
            ],
        )
        m.get(
            f"{_project_api('acme/data/b')}/repository/branches/main",
            json={"commit": {"id": "abc123"}},
        )
        m.get(f"{_project_api('acme/data/b')}/repository/tree", json=[])
        report = GitLabDocumentsSource.test_connection(config)
    assert report.basic_connectivity is not None
    assert report.basic_connectivity.capable is True


def test_test_connection_skips_projects_without_a_default_branch() -> None:
    config = {"gitlab_token": "glpat-test", "base_url": BASE, "group": "acme/data"}
    with requests_mock.Mocker() as m:
        _mock_group(
            m,
            [
                {"path_with_namespace": "acme/data/empty", "default_branch": None},
                {"path_with_namespace": "acme/data/b", "default_branch": "main"},
            ],
        )
        m.get(
            f"{_project_api('acme/data/b')}/repository/branches/main",
            json={"commit": {"id": "abc123"}},
        )
        m.get(f"{_project_api('acme/data/b')}/repository/tree", json=[])
        report = GitLabDocumentsSource.test_connection(config)
    assert report.basic_connectivity is not None
    assert report.basic_connectivity.capable is True


def test_test_connection_falls_back_from_unreadable_named_projects() -> None:
    config = {
        "gitlab_token": "glpat-test",
        "base_url": BASE,
        "repositories": ["acme/gone", "acme/one"],
    }
    with requests_mock.Mocker() as m:
        m.get(_project_api("acme/gone"), status_code=404)
        m.get(_project_api("acme/one"), json={"default_branch": "main"})
        m.get(
            f"{_project_api('acme/one')}/repository/branches/main",
            json={"commit": {"id": "abc123"}},
        )
        m.get(f"{_project_api('acme/one')}/repository/tree", json=[])
        report = GitLabDocumentsSource.test_connection(config)
    assert report.basic_connectivity is not None
    assert report.basic_connectivity.capable is True


def test_test_connection_moves_past_a_project_missing_the_configured_branch() -> None:
    config = {
        "gitlab_token": "glpat-test",
        "base_url": BASE,
        "branch": "main",
        "repositories": ["acme/gone", "acme/one"],
    }
    with requests_mock.Mocker() as m:
        m.get(f"{_project_api('acme/gone')}/repository/branches/main", status_code=404)
        m.get(
            f"{_project_api('acme/one')}/repository/branches/main",
            json={"commit": {"id": "abc123"}},
        )
        m.get(f"{_project_api('acme/one')}/repository/tree", json=[])
        report = GitLabDocumentsSource.test_connection(config)
    assert report.basic_connectivity is not None
    assert report.basic_connectivity.capable is True


def test_test_connection_fails_when_no_project_has_the_configured_branch() -> None:
    config = {
        "gitlab_token": "glpat-test",
        "base_url": BASE,
        "branch": "main",
        "repositories": ["acme/gone", "acme/also-gone"],
    }
    with requests_mock.Mocker() as m:
        for path in ("acme/gone", "acme/also-gone"):
            m.get(f"{_project_api(path)}/repository/branches/main", status_code=404)
        report = GitLabDocumentsSource.test_connection(config)
    assert report.basic_connectivity is not None
    assert report.basic_connectivity.capable is False


def test_projects_with_identical_file_names_stay_separate() -> None:
    source = _source(group="acme/data", create_repo_root_document=True)
    with requests_mock.Mocker() as m:
        _mock_group(
            m,
            [
                {"path_with_namespace": "acme/data/a", "default_branch": "main"},
                {"path_with_namespace": "acme/data/b", "default_branch": "main"},
            ],
        )
        _mock_project(m, "acme/data/a", "main", {"README.md": "# A"})
        _mock_project(m, "acme/data/b", "main", {"README.md": "# B"})
        workunits = [
            wu
            for wu in source.get_workunits_internal()
            if isinstance(wu, MetadataWorkUnit)
            and wu.get_aspect_of_type(DocumentInfoClass) is not None
        ]

    infos = {wu.get_urn(): wu.get_aspect_of_type(DocumentInfoClass) for wu in workunits}
    assert len(infos) == 4
    for repo in ("acme/data/a", "acme/data/b"):
        root_urn, root = next(
            (urn, info)
            for urn, info in infos.items()
            if info
            and info.customProperties["gitlab_repo"] == repo
            and info.customProperties.get("is_repo_root_document") == "true"
        )
        readme = next(
            info
            for info in infos.values()
            if info
            and info.customProperties["gitlab_repo"] == repo
            and info.customProperties.get("is_repo_root_document") != "true"
        )
        assert readme.parentDocument is not None
        assert readme.parentDocument.document == root_urn
