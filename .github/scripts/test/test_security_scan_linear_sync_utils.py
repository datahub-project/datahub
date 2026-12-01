"""Unit tests for security_scan_utils module."""

from __future__ import annotations

import json
import importlib.util
import os
import sys
from pathlib import Path

import pytest

MODULE_PATH = (
    Path(__file__).resolve().parent.parent / "utils" / "security_scan_utils.py"
)
spec = importlib.util.spec_from_file_location("security_scan_utils", MODULE_PATH)
assert spec and spec.loader
utils = importlib.util.module_from_spec(spec)
sys.modules["security_scan_utils"] = utils
spec.loader.exec_module(utils)


def test_split_image_ref_and_scope_label_with_variant(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DATAHUB_VARIANT_TAG_SUFFIXES", "slim,locked")
    utils._variant_suffix_labels_from_env.cache_clear()
    repo, tag = utils.split_image_ref("acryldata/datahub-actions:v1.2.3-locked")
    assert repo == "datahub-actions"
    assert tag == "v1.2.3-locked"
    assert utils.repo_scope_ticket_label("acryldata/datahub-actions:v1.2.3-locked") == (
        "datahub-actions-locked"
    )


def test_split_image_ref_digest_and_primary_scope(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DATAHUB_VARIANT_TAG_SUFFIXES", "slim,locked")
    utils._variant_suffix_labels_from_env.cache_clear()
    repo, tag = utils.split_image_ref("acryldata/datahub-gms@sha256:deadbeef")
    assert repo == "datahub-gms"
    assert tag == ""
    assert (
        utils.repo_scope_ticket_label("acryldata/datahub-gms:abc123") == "datahub-gms"
    )


def test_variant_label_uses_configured_suffixes(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("DATAHUB_VARIANT_TAG_SUFFIXES", "foo,bar")
    utils._variant_suffix_labels_from_env.cache_clear()
    assert utils.variant_label_from_tag("v1.0.0-bar") == "bar"
    assert utils.variant_label_from_tag("v1.0.0-slim") == ""


def test_parse_trivy_reports_groups_by_cve_and_scope(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("DATAHUB_VARIANT_TAG_SUFFIXES", "slim,locked")
    utils._variant_suffix_labels_from_env.cache_clear()
    report = {
        "ArtifactName": "acryldata/datahub-actions:tag-slim",
        "Results": [
            {
                "Target": "acryldata/datahub-actions:tag-slim",
                "Class": "os-pkgs",
                "Type": "alpine",
                "Vulnerabilities": [
                    {
                        "VulnerabilityID": "CVE-123",
                        "PkgName": "openssl",
                        "Severity": "HIGH",
                    }
                ],
            }
        ],
    }
    p = tmp_path / "trivy.json"
    p.write_text(json.dumps(report), encoding="utf-8")
    groups = utils.parse_trivy_reports([p])
    assert len(groups) == 1
    key = next(iter(groups.keys()))
    assert key.endswith("\x1fdatahub-actions-slim")


def test_parse_trivy_grype_merged_prefers_trivy_and_records_scanners(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    monkeypatch.setenv("DATAHUB_VARIANT_TAG_SUFFIXES", "slim,locked")
    utils._variant_suffix_labels_from_env.cache_clear()
    trivy_doc = {
        "ArtifactName": "acryldata/datahub-actions:tag-locked",
        "Results": [
            {
                "Target": "acryldata/datahub-actions:tag-locked",
                "Class": "os-pkgs",
                "Type": "alpine",
                "Vulnerabilities": [
                    {
                        "VulnerabilityID": "CVE-999",
                        "PkgName": "libz",
                        "Severity": "CRITICAL",
                    }
                ],
            }
        ],
    }
    grype_doc = {
        "source": {"target": {"userInput": "acryldata/datahub-actions:tag-locked"}},
        "matches": [
            {
                "vulnerability": {
                    "id": "CVE-999",
                    "severity": "High",
                    "description": "desc",
                    "urls": ["https://example.com/cve-999"],
                },
                "artifact": {"name": "libz", "version": "1.2.3", "type": "apk"},
            }
        ],
    }
    tp = tmp_path / "trivy.json"
    gp = tmp_path / "grype.json"
    tp.write_text(json.dumps(trivy_doc), encoding="utf-8")
    gp.write_text(json.dumps(grype_doc), encoding="utf-8")

    groups = utils.parse_trivy_grype_merged([tp, gp])
    assert len(groups) == 1
    occ = next(iter(groups.values()))
    assert len(occ) == 1
    vuln = occ[0][3]
    assert vuln["_datahub_scanners"] == ["trivy", "grype"]


def test_grype_pkg_name_normalizes_maven_to_trivy_form():
    # purl is the primary source
    assert (
        utils.grype_pkg_name(
            {
                "name": "netty-codec-http2",
                "purl": "pkg:maven/io.netty/netty-codec-http2@4.1.96.Final?type=jar",
            }
        )
        == "io.netty:netty-codec-http2"
    )
    # pom metadata fallback when purl is absent
    assert (
        utils.grype_pkg_name(
            {
                "name": "netty-codec-http2",
                "metadata": {
                    "pomGroupID": "io.netty",
                    "pomArtifactID": "netty-codec-http2",
                },
            }
        )
        == "io.netty:netty-codec-http2"
    )
    # non-maven artifacts keep grype's name
    assert (
        utils.grype_pkg_name({"name": "urllib3", "purl": "pkg:pypi/urllib3@1.26.0"})
        == "urllib3"
    )
    assert utils.grype_pkg_name({"name": "libz"}) == "libz"


@pytest.mark.parametrize(
    ("name", "purl", "expected"),
    [
        # Artifact records as they appear in real grype scan reports
        (
            "netty-codec-http2",
            "pkg:maven/io.netty/netty-codec-http2@4.1.96.Final",
            "io.netty:netty-codec-http2",
        ),
        (
            "jackson-databind",
            "pkg:maven/com.fasterxml.jackson.core/jackson-databind@2.13.4.2",
            "com.fasterxml.jackson.core:jackson-databind",
        ),
        # groupId == artifactId (Trivy still names these commons-io:commons-io)
        (
            "commons-io",
            "pkg:maven/commons-io/commons-io@2.8.0",
            "commons-io:commons-io",
        ),
        # version containing dots and a 'v' segment
        (
            "jetty-http",
            "pkg:maven/org.eclipse.jetty/jetty-http@9.4.43.v20210629",
            "org.eclipse.jetty:jetty-http",
        ),
        # non-maven purl with qualifiers passes through untouched
        (
            "python-3.11",
            "pkg:apk/wolfi/python-3.11@3.11.15-r6?arch=x86_64&distro=wolfi-20230201",
            "python-3.11",
        ),
    ],
)
def test_grype_pkg_name_on_real_scan_purls(name: str, purl: str, expected: str):
    assert utils.grype_pkg_name({"name": name, "purl": purl}) == expected


def test_grype_only_maven_finding_titles_like_trivy():
    vuln = utils.grype_match_to_trivy_vuln(
        {
            "vulnerability": {"id": "CVE-2025-55163", "severity": "High"},
            "artifact": {
                "name": "netty-codec-http2",
                "version": "4.1.96.Final",
                "type": "java-archive",
                "purl": "pkg:maven/io.netty/netty-codec-http2@4.1.96.Final",
            },
        }
    )
    title = utils.linear_issue_title(
        "CVE-2025-55163", vuln, "datahub-gms", scanner="trivy_grype"
    )
    assert title == "[datahub-gms] CVE-2025-55163 in io.netty:netty-codec-http2"


def test_parse_trivy_grype_merged_filters_out_non_high_critical_grype(tmp_path: Path):
    os_env_key = "DATAHUB_SCAN_SEVERITIES"
    old = os.environ.get(os_env_key)
    os.environ[os_env_key] = "CRITICAL,HIGH"
    utils._scan_severity_allowlist_from_env.cache_clear()
    grype_doc = {
        "source": {"target": {"userInput": "acryldata/datahub-actions:tag"}},
        "matches": [
            {
                "vulnerability": {"id": "CVE-LOW", "severity": "Low"},
                "artifact": {"name": "pkg", "version": "1.0.0", "type": "apk"},
            }
        ],
    }
    gp = tmp_path / "grype.json"
    gp.write_text(json.dumps(grype_doc), encoding="utf-8")
    try:
        assert utils.parse_trivy_grype_merged([gp]) == {}
    finally:
        if old is None:
            os.environ.pop(os_env_key, None)
        else:
            os.environ[os_env_key] = old
        utils._scan_severity_allowlist_from_env.cache_clear()


def test_parse_trivy_grype_merged_allows_low_when_no_severity_filter(tmp_path: Path):
    os.environ.pop("DATAHUB_SCAN_SEVERITIES", None)
    utils._scan_severity_allowlist_from_env.cache_clear()
    grype_doc = {
        "source": {"target": {"userInput": "acryldata/datahub-actions:tag"}},
        "matches": [
            {
                "vulnerability": {"id": "CVE-LOW", "severity": "Low"},
                "artifact": {"name": "pkg", "version": "1.0.0", "type": "apk"},
            }
        ],
    }
    gp = tmp_path / "grype.json"
    gp.write_text(json.dumps(grype_doc), encoding="utf-8")
    groups = utils.parse_trivy_grype_merged([gp])
    assert len(groups) == 1


def test_load_json_files_raises_when_file_missing(tmp_path: Path):
    missing = tmp_path / "missing.json"
    with pytest.raises(FileNotFoundError):
        utils.load_json_files([missing])


def test_linear_issue_title_includes_repo_scope():
    vuln = {"PkgName": "openssl"}
    title = utils.linear_issue_title(
        "CVE-2026-1111", vuln, "datahub-gms-slim", scanner="trivy"
    )
    assert title == "[datahub-gms-slim] CVE-2026-1111 in openssl"


def test_merge_refs_comment_is_deduplicated():
    first = utils.merge_refs_comment(
        None,
        "branch",
        "main",
        "abc1234",
        "https://github.com/acryldata/datahub/actions/runs/1",
    )
    second = utils.merge_refs_comment(
        first,
        "branch",
        "main",
        "abc1234",
        "https://github.com/acryldata/datahub/actions/runs/1",
    )
    assert second.count("**Branch**: `main`") == 1
    assert utils.comment_has_refs_anchor(second)
    assert "[//]: # (datahub-security-scan-refs)" in second
    assert "### Git branch/tag scan history" in second
    assert "<!--" not in second


def test_merge_refs_comment_accumulates_multiple_refs():
    body = utils.merge_refs_comment(
        None,
        "tag",
        "v1.0.0",
        "aaa1111",
        "https://github.com/acryldata/datahub/actions/runs/1",
    )
    body = utils.merge_refs_comment(
        body,
        "tag",
        "v1.0.1",
        "bbb2222",
        "https://github.com/acryldata/datahub/actions/runs/2",
    )
    body = utils.merge_refs_comment(
        body,
        "branch",
        "acryl-main",
        "ccc3333",
        "https://github.com/acryldata/datahub/actions/runs/3",
    )
    assert "v1.0.0" in body
    assert "v1.0.1" in body
    assert "acryl-main" in body
    assert body.count("**Tag**") == 2
    assert body.count("**Branch**") == 1


def test_merge_refs_comment_preserves_foreign_section_when_adding_new_ref():
    # Other automation sharing this Linear issue appended a section this codebase doesn't
    # know about after the refs block.
    body_with_section = utils.merge_refs_comment(
        None, "tag", "v1.0.0", "abc1234", "https://github.com/o/r/actions/runs/1"
    )
    body_with_section = (
        body_with_section.rstrip()
        + "\n\n"
        + utils.SLACK_NOTIFIED_SECTION_HEADER
        + "\n\n- notified 2026-01-01T00:00:00Z\n"
    )

    updated = utils.merge_refs_comment(
        body_with_section,
        "tag",
        "v1.0.1",
        "def5678",
        "https://github.com/o/r/actions/runs/2",
    )
    assert utils.SLACK_NOTIFIED_SECTION_HEADER in updated, (
        "foreign section was dropped when a new ref was added"
    )
    assert "v1.0.0" in updated
    assert "v1.0.1" in updated


def test_merge_refs_comment_preserves_foreign_section_on_dedup():
    # Same ref scanned again (dedup path) — foreign section must also survive.
    body_with_section = utils.merge_refs_comment(
        None, "branch", "acryl-main", "abc1234", "https://github.com/o/r/actions/runs/1"
    )
    body_with_section = (
        body_with_section.rstrip()
        + "\n\n"
        + utils.SLACK_NOTIFIED_SECTION_HEADER
        + "\n\n- notified\n"
    )

    updated = utils.merge_refs_comment(
        body_with_section,
        "branch",
        "acryl-main",
        "abc1234",
        "https://github.com/o/r/actions/runs/2",
    )
    assert utils.SLACK_NOTIFIED_SECTION_HEADER in updated, (
        "foreign section was dropped on dedup path"
    )


def test_comment_has_refs_anchor_still_finds_legacy_html_block():
    body = "<!-- datahub-security-scan-refs\n### Git branch/tag scan history\n-->\n"
    assert utils.comment_has_refs_anchor(body)


def test_issue_pairs_cve_or_pkg_connects_transitively():
    created = [
        ("I-1", "CVE-1", "pkg-a"),
        ("I-2", "CVE-1", "pkg-b"),
        ("I-3", "CVE-2", "pkg-b"),
    ]
    pairs = utils.issue_pairs_cve_or_pkg(created)
    assert ("I-1", "I-2") in pairs
    assert ("I-2", "I-3") in pairs
    assert ("I-1", "I-3") in pairs
