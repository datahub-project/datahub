import pathlib
from typing import List, Optional, Tuple
from unittest.mock import MagicMock

import pytest

from datahub.configuration.common import AllowDenyPattern
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.source.git.git_import import GitClone as _RealGitClone
from datahub.ingestion.source.looker.lookml_config import (
    BASE_PROJECT_NAME,
    LookMLSourceConfig,
)
from datahub.ingestion.source.looker.lookml_source import (
    LookMLSource,
    _hostname_from_git_url,
    check_remote_dependency_url,
    is_valid_remote_dependency_name,
)

_GITHUB_PATTERN = AllowDenyPattern(allow=["^github\\.com$", ".*\\.github\\.com$"])


def test_hostname_from_https_url() -> None:
    assert _hostname_from_git_url("https://github.com/org/repo.git") == "github.com"


def test_hostname_from_ssh_url() -> None:
    assert (
        _hostname_from_git_url("ssh://git@gitlab.example.com/org/repo.git")
        == "gitlab.example.com"
    )


def test_hostname_from_scp_style_url() -> None:
    assert _hostname_from_git_url("git@github.com:org/repo.git") == "github.com"


def test_hostname_from_empty_url() -> None:
    assert _hostname_from_git_url("   ") is None


def test_https_github_url_allowed_without_domain_list() -> None:
    result = check_remote_dependency_url("https://github.com/org/repo.git")
    assert result.allowed
    assert result.hostname == "github.com"


def test_git_at_url_allowed_without_domain_list() -> None:
    result = check_remote_dependency_url("git@github.com:org/repo.git")
    assert result.allowed
    assert result.hostname == "github.com"


def test_http_scheme_rejected() -> None:
    result = check_remote_dependency_url("http://127.0.0.1:9876/attacker-repo.git")
    assert not result.allowed
    assert result.reason is not None
    assert "scheme" in result.reason


def test_file_scheme_rejected() -> None:
    result = check_remote_dependency_url("file:///etc/passwd")
    assert not result.allowed


def test_localhost_rejected() -> None:
    result = check_remote_dependency_url("https://localhost/repo.git")
    assert not result.allowed
    assert result.hostname == "localhost"


def test_loopback_ip_rejected() -> None:
    result = check_remote_dependency_url("https://127.0.0.1/repo.git")
    assert not result.allowed


def test_link_local_metadata_ip_rejected() -> None:
    result = check_remote_dependency_url("https://169.254.169.254/latest/meta-data")
    assert not result.allowed


def test_allowlist_accepts_matching_host() -> None:
    result = check_remote_dependency_url(
        "https://github.com/org/repo.git",
        allowed_pattern=AllowDenyPattern(allow=["^github\\.com$"]),
    )
    assert result.allowed


def test_allowlist_accepts_subdomain() -> None:
    result = check_remote_dependency_url(
        "https://gist.github.com/org/repo.git",
        allowed_pattern=_GITHUB_PATTERN,
    )
    assert result.allowed


def test_allowlist_rejects_other_host() -> None:
    result = check_remote_dependency_url(
        "https://evil.example/repo.git",
        allowed_pattern=_GITHUB_PATTERN,
    )
    assert not result.allowed
    assert result.reason is not None
    assert "remote_dependency_domain_pattern" in result.reason


def test_empty_allowlist_rejects_all_hosts() -> None:
    result = check_remote_dependency_url(
        "https://github.com/org/repo.git",
        allowed_pattern=AllowDenyPattern(allow=[]),
    )
    assert not result.allowed


def test_deny_pattern_overrides_allow_all() -> None:
    # allow_all() would normally permit evil.example; a deny pattern blocks it.
    result = check_remote_dependency_url(
        "https://evil.example/repo.git",
        allowed_pattern=AllowDenyPattern(allow=[".*"], deny=["^evil\\.example$"]),
    )
    assert not result.allowed
    assert result.reason is not None
    assert "remote_dependency_domain_pattern" in result.reason


def _lookml_source_for_folder(
    folder: pathlib.Path, extra_config: Optional[dict] = None
) -> LookMLSource:
    payload: dict = {
        "base_folder": str(folder),
        "connection_to_platform_map": {"my_connection": "postgres"},
        "project_name": "test_project",
    }
    if extra_config:
        payload.update(extra_config)
    config = LookMLSourceConfig.model_validate(payload)
    ctx = MagicMock(spec=PipelineContext)
    ctx.graph = None
    return LookMLSource(config, ctx)


def _check_manifests(
    source: LookMLSource, project_folder: pathlib.Path, tmp_dir: str
) -> None:
    """Walk the root project's manifest.lkml, as the source does at run start."""
    source.base_projects_folder[BASE_PROJECT_NAME] = project_folder
    source._recursively_check_manifests(
        tmp_dir=tmp_dir,
        project_name=BASE_PROJECT_NAME,
        project_visited=set(),
        manifest_constants={},
    )


def test_get_manifest_reads_lkml_plural_keys(tmp_path: pathlib.Path) -> None:
    (tmp_path / "manifest.lkml").write_text(
        """
project_name: "ssrf_repro_project"

local_dependency: {
  project: "looker-hub"
}

remote_dependency: ssrf_test {
  url: "https://github.com/org/repo.git"
  ref: "main"
}
"""
    )
    source = _lookml_source_for_folder(tmp_path)
    manifest = source.get_manifest_if_present(tmp_path)
    assert manifest is not None
    assert manifest.local_dependencies == ["looker-hub"]
    assert len(manifest.remote_dependencies) == 1
    assert manifest.remote_dependencies[0].name == "ssrf_test"
    assert manifest.remote_dependencies[0].url == "https://github.com/org/repo.git"


def test_recursively_check_manifests_does_not_clone_http_url(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "manifest.lkml").write_text(
        """
project_name: "ssrf_repro_project"

remote_dependency: ssrf_test {
  url: "http://127.0.0.1:9876/attacker-repo.git"
  ref: "main"
}
"""
    )
    mock_clone = MagicMock()
    monkeypatch.setattr(
        "datahub.ingestion.source.looker.lookml_source.GitClone",
        MagicMock(return_value=MagicMock(clone=mock_clone)),
    )
    source = _lookml_source_for_folder(tmp_path)
    _check_manifests(source, tmp_path, tmp_dir=str(tmp_path / "tmp"))
    mock_clone.assert_not_called()
    assert source.reporter.warnings


def test_recursively_check_manifests_does_not_clone_host_outside_allowlist(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "manifest.lkml").write_text(
        """
project_name: "ssrf_repro_project"

remote_dependency: other_host {
  url: "https://evil.example/repo.git"
  ref: "main"
}
"""
    )
    mock_clone = MagicMock()
    monkeypatch.setattr(
        "datahub.ingestion.source.looker.lookml_source.GitClone",
        MagicMock(return_value=MagicMock(clone=mock_clone)),
    )
    source = _lookml_source_for_folder(
        tmp_path,
        extra_config={
            "remote_dependency_domain_pattern": {"allow": ["^github\\.com$"]}
        },
    )
    _check_manifests(source, tmp_path, tmp_dir=str(tmp_path / "tmp"))
    mock_clone.assert_not_called()


def test_recursively_check_manifests_clones_valid_allowed_url(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A valid allowlisted URL is cloned and registered for downstream parsing."""
    (tmp_path / "manifest.lkml").write_text(
        """
project_name: "ssrf_repro_project"

remote_dependency: shared {
  url: "https://github.com/org/shared-lookml.git"
  ref: "main"
}
"""
    )
    fake_repo = MagicMock()
    fake_repo.active_branch.name = "main"
    mock_clone = MagicMock(return_value=pathlib.Path("/tmp/checkout"))
    mock_cloner = MagicMock()
    mock_cloner.clone = mock_clone
    mock_cloner.get_last_repo_cloned.return_value = fake_repo
    monkeypatch.setattr(
        "datahub.ingestion.source.looker.lookml_source.GitClone",
        MagicMock(return_value=mock_cloner),
    )
    source = _lookml_source_for_folder(
        tmp_path,
        extra_config={
            "remote_dependency_domain_pattern": {"allow": ["^github\\.com$"]}
        },
    )
    _check_manifests(source, tmp_path, tmp_dir=str(tmp_path / "tmp"))
    mock_clone.assert_called_once()
    assert "shared" in source.base_projects_folder


# ---- Bypass cases raised by review ----
#
# Each case is a host obfuscation that reaches a different (blocked) target than
# a naive validator would see. The `why` note explains that divergence and is
# the most valuable part of each case, so it travels with the URL as the failure
# message instead of a per-function comment.
@pytest.mark.parametrize(
    ("url", "why"),
    [
        (
            "https://localhost./repo.git",
            "trailing dot: 'localhost.' normalizes to localhost",
        ),
        (
            "https://2130706433/repo.git",
            "decimal 2130706433 == 127.0.0.1; curl/git accept this form",
        ),
        ("https://0x7f000001/repo.git", "hex 0x7f000001 == 127.0.0.1"),
        (
            "https://[::ffff:127.0.0.1]/repo.git",
            "IPv4-mapped IPv6 form of loopback",
        ),
        (
            "https://[::ffff:100.100.100.200]/repo.git",
            "mapped AliCloud metadata; the mapped form has none of "
            "is_loopback/is_link_local/is_unspecified",
        ),
        (
            "https://[::ffff:169.254.169.254]/repo.git",
            "IPv4-mapped IPv6 form of the AWS metadata IP",
        ),
        (
            "git@[fe80::1%eth0]:org/repo.git",
            "scoped IPv6 host: '%' is not an allowed host char, and a zone id is "
            "never a real clone target",
        ),
        (
            "https://017700000001/repo.git",
            "octal 017700000001 == 2130706433 == 127.0.0.1",
        ),
        (
            "https://0177.0.0.1/repo.git",
            "per-octet octal 0177.0.0.1 == 127.0.0.1",
        ),
        ("https://0x7f.0.0.1/repo.git", "per-octet hex 0x7f.0.0.1 == 127.0.0.1"),
        (
            "https://169%2e254%2e169%2e254/repo.git",
            "git/libcurl percent-decode the host, so %2e must not hide the metadata IP",
        ),
        (
            "https://127%2e0%2e0%2e1/repo.git",
            "percent-encoded dots decode to loopback",
        ),
        (
            "https://metadata%2egoogle%2einternal/x.git",
            "percent-encoded dots decode to the GCP metadata host",
        ),
        (
            "https://[::1%2565]/r.git",
            "%2565 decodes once to %65, an IPv6 zone on ::1; a twice-decoding "
            "validator would see ::1e and allow it, so reject '%'",
        ),
        (
            "git@[::1%2f]:x/repo.git",
            "ssh gets the literal zone and resolves ::1; reject '%'",
        ),
        (
            "https://127.0.0.1%00github.com/r.git",
            "percent-encoded null must be rejected, not decoded into a byte that "
            "aborts the run",
        ),
        (
            "https://münchen.example.com/r.git",
            "libcurl NFKC-normalizes non-ASCII; a homoglyph could map to a blocked "
            "host we never see, so reject non-ASCII",
        ),
        (
            "https://metadata/repo.git",
            "GCP search domain resolves bare 'metadata' to 169.254.169.254",
        ),
        (
            "https://127.0.0.1\\@github.com/r.git",
            "backslash in authority: parsers disagree on the host, so reject",
        ),
    ],
    ids=[
        "trailing_dot_localhost",
        "decimal_ip",
        "hex_ip",
        "ipv4_mapped_loopback",
        "ipv4_mapped_alicloud_metadata",
        "ipv4_mapped_aws_metadata",
        "ipv6_zone_id_link_local",
        "octal_ip",
        "octal_dotted_ip",
        "hex_dotted_ip",
        "percent_encoded_metadata_ip",
        "percent_encoded_loopback",
        "percent_encoded_metadata_host",
        "double_percent_encoded_ipv6_zone",
        "scp_ipv6_zone_percent",
        "null_byte_in_host",
        "non_ascii_host",
        "bare_metadata_hostname",
        "backslash_in_authority",
    ],
)
def test_obfuscated_blocked_host_rejected(url: str, why: str) -> None:
    result = check_remote_dependency_url(url)
    assert not result.allowed, why


def test_dns_rebinding_to_loopback_rejected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import socket as _socket

    def fake_getaddrinfo(host, *args, **kwargs):
        assert host == "127.0.0.1.nip.io"
        return [(None, None, None, None, ("127.0.0.1", 0))]

    monkeypatch.setattr(_socket, "getaddrinfo", fake_getaddrinfo)
    result = check_remote_dependency_url("https://127.0.0.1.nip.io/repo.git")
    assert not result.allowed
    assert result.reason is not None
    assert "resolves to a blocked IP" in result.reason


def test_localhost_tld_rejected_even_when_dns_down(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # RFC 6761 reserves the whole .localhost TLD for loopback. Block it by name
    # so the guarantee does not rest on git's resolver agreeing with ours: with
    # DNS down, the resolve-based check below cannot catch foo.localhost.
    import socket as _socket

    def fail_getaddrinfo(*args, **kwargs):
        raise OSError("simulated DNS failure")

    monkeypatch.setattr(_socket, "getaddrinfo", fail_getaddrinfo)
    result = check_remote_dependency_url("https://foo.localhost/repo.git")
    assert not result.allowed


def test_malformed_url_does_not_raise() -> None:
    result = check_remote_dependency_url("https://[::1/repo.git")
    assert not result.allowed


def test_empty_label_host_does_not_crash() -> None:
    # getaddrinfo IDNA-encodes str hosts and raises UnicodeError (a ValueError,
    # not an OSError) for an empty or over-long DNS label. The DNS check must
    # swallow it so a manifest typo like "a..b" skips the dependency instead of
    # aborting the whole run before any metadata is emitted.
    result = check_remote_dependency_url("https://a..b/shared.git")
    assert result.allowed


def test_non_string_url_does_not_crash() -> None:
    # lkml parses `url: { ... }` / `url: [ ... ]` to a dict/list, and
    # LookerRemoteDependency does not enforce str, so a committer can drive a
    # non-str url here. It must be rejected, not crash the run on url.strip().
    result = check_remote_dependency_url({"foo": "bar"})  # type: ignore[arg-type]
    assert not result.allowed


def test_url_with_credentials_is_sanitized_in_warning(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "manifest.lkml").write_text(
        """
project_name: "ssrf_repro_project"

remote_dependency: leak {
  url: "https://user:supersecret@evil.example/repo.git"
  ref: "main"
}
"""
    )
    mock_clone = MagicMock()
    mock_git_clone = MagicMock(return_value=MagicMock(clone=mock_clone))
    # Keep the real static sanitizer so credentials are actually redacted.
    mock_git_clone.sanitize_repo_url = _RealGitClone.sanitize_repo_url
    monkeypatch.setattr(
        "datahub.ingestion.source.looker.lookml_source.GitClone",
        mock_git_clone,
    )
    source = _lookml_source_for_folder(
        tmp_path,
        extra_config={
            "remote_dependency_domain_pattern": {"allow": ["^github\\.com$"]}
        },
    )
    _check_manifests(source, tmp_path, tmp_dir=str(tmp_path / "tmp"))
    mock_clone.assert_not_called()
    contexts = [str(w.context) for w in source.reporter.warnings]
    assert contexts, "expected a skip warning"
    joined = " ".join(contexts)
    assert "supersecret" not in joined
    assert "*****" in joined  # sanitized userinfo marker


# ---- Bypasses reproduced during review (red before the fix) ----


@pytest.mark.parametrize(
    "url",
    [
        "git@github.com@127.0.0.1:org/repo.git",
        "git@github.com@169.254.169.254:org/repo.git",
    ],
    ids=["scp_double_at_loopback", "scp_double_at_metadata"],
)
def test_scp_double_at_host_is_blocked(url: str) -> None:
    # ssh connects to the host after the LAST '@', so a leading "github.com" does
    # not make these safe -- they reach 127.0.0.1 / the metadata IP.
    result = check_remote_dependency_url(url)
    assert not result.allowed


@pytest.mark.parametrize(
    "url",
    ["https://127.1/repo.git", "https://127.0.1/repo.git"],
    ids=["short_2part", "short_3part"],
)
def test_short_form_ipv4_blocked_without_dns(
    url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # 127.1 / 127.0.1 decode to loopback; they must be caught as IP literals,
    # not left to a DNS lookup that fails open.
    import socket as _socket

    def _no_dns(*args: object, **kwargs: object) -> None:
        raise _socket.gaierror("dns disabled")

    monkeypatch.setattr(_socket, "getaddrinfo", _no_dns)
    result = check_remote_dependency_url(url)
    assert not result.allowed


def test_oracle_cloud_metadata_ip_rejected() -> None:
    # 192.0.0.0/24 is IETF Protocol Assignments, not covered by the generic
    # loopback / link-local / unspecified checks.
    result = check_remote_dependency_url("https://192.0.0.192/repo.git")
    assert not result.allowed


@pytest.mark.parametrize(
    "url",
    ["https://[fd00:ec2::254]/repo.git", "https://100.100.100.200/repo.git"],
    ids=["aws_ipv6_imds", "alicloud_metadata"],
)
def test_load_bearing_metadata_ips_stay_blocked(url: str) -> None:
    # Not caught by the generic checks; must remain in the explicit blocklist
    # after it is trimmed.
    result = check_remote_dependency_url(url)
    assert not result.allowed


def test_get_manifest_drops_blocks_missing_required_keys(
    tmp_path: pathlib.Path,
) -> None:
    # A url-less remote_dependency and a project-less local_dependency are valid
    # (project_dependencies supplies the repo); they must be dropped, not crash
    # get_manifest_if_present with a KeyError once the plural keys are read.
    (tmp_path / "manifest.lkml").write_text(
        """
project_name: "p"

remote_dependency: no_url {
  ref: "main"
}

local_dependency: {
  ref: "x"
}
"""
    )
    source = _lookml_source_for_folder(tmp_path)
    manifest = source.get_manifest_if_present(tmp_path)
    assert manifest is not None
    assert manifest.remote_dependencies == []
    assert manifest.local_dependencies == []


def test_unanchored_pattern_matches_prefix_only() -> None:
    # AllowDenyPattern matches from the START of the string, so an unanchored
    # "github\\.com" also matches "github.com.evil.example". Config validation
    # rejects such patterns; this pins the underlying function behavior so it
    # cannot change silently.
    result = check_remote_dependency_url(
        "https://github.com.evil.example/repo.git",
        allowed_pattern=AllowDenyPattern(allow=["github\\.com"]),
    )
    assert result.allowed
    assert result.hostname == "github.com.evil.example"


@pytest.mark.parametrize(
    "url",
    [
        "git@[::1]:org/repo.git",
        "git@[fd00:ec2::254]:org/repo.git",
        "git@[::1]:evil@path",
    ],
    ids=["ipv6_loopback", "ipv6_aws_imds", "ipv6_loopback_path_at"],
)
def test_scp_bracketed_ipv6_host_is_blocked(url: str) -> None:
    # ssh strips the brackets and connects to the IPv6 host (git@[::1]:x -> ::1),
    # so the validator must unwrap [ ] instead of reading '[' and allowing it.
    result = check_remote_dependency_url(url)
    assert not result.allowed


@pytest.mark.parametrize(
    "url",
    [
        "[127.0.0.1]@github.com:x/repo.git",
        "[::1]@github.com:x/repo.git",
        "[169.254.169.254]@github.com:x/repo.git",
        "git@[x@127.0.0.1:repo.git",
        "git@[@127.0.0.1:repo.git",
    ],
    ids=[
        "leading_bracket_loopback",
        "leading_bracket_ipv6",
        "leading_bracket_metadata",
        "unmatched_bracket_user",
        "unmatched_bracket_empty",
    ],
)
def test_scp_bracket_host_confusion_is_blocked(url: str) -> None:
    # git unwraps a bracket group at the start (or right after '@') as the host
    # and discards a trailing @benign-host, and an unmatched '[' desyncs a naive
    # parser, so ssh clones from the bracketed IP while a benign host is read.
    result = check_remote_dependency_url(url)
    assert not result.allowed


def test_leading_bracket_defeats_allowlist() -> None:
    # The operator allowlisted github.com, but git clones from 127.0.0.1 (the
    # leading bracket group), so this must be blocked, not read as github.com.
    result = check_remote_dependency_url(
        "[127.0.0.1]@github.com:x/repo.git",
        allowed_pattern=AllowDenyPattern(allow=["^github\\.com$"]),
    )
    assert not result.allowed


@pytest.mark.parametrize(
    "url",
    [
        "[github.com]@[169.254.169.254]:x/repo.git",
        "[github.com]@[::1]:x/repo.git",
        "[github.com]@[fd00:ec2::254]:x/repo.git",
        "[foo]@[127.0.0.1]:x/repo.git",
    ],
    ids=["dual_metadata", "dual_loopback", "dual_ipv6_imds", "dual_loopback2"],
)
def test_scp_dual_bracket_host_confusion_is_blocked(url: str) -> None:
    # git treats a leading [benign] as the user and connects to the SECOND
    # bracket, so [github.com]@[169.254.169.254]:x clones from the metadata IP
    # while a naive parser reads github.com. A multi-bracket authority is
    # ambiguous and must be rejected.
    result = check_remote_dependency_url(url)
    assert not result.allowed


def test_dual_bracket_defeats_anchored_allowlist() -> None:
    # The validator would read the host as github.com and pass an anchored
    # ^github\.com$ allowlist, but git clones from 169.254.169.254, so it must
    # be blocked regardless of the allowlist.
    result = check_remote_dependency_url(
        "[github.com]@[169.254.169.254]:x/repo.git",
        allowed_pattern=AllowDenyPattern(allow=["^github\\.com$"]),
    )
    assert not result.allowed


# ---- remote_dependency names ----
#
# The name is free text in manifest.lkml. It must never reach a shell or a
# filesystem path; names that are not plain identifiers are skipped.

_UNSAFE_REMOTE_DEPENDENCY_NAMES = [
    "x$(touch$IFS/tmp/placeholder)",
    "x`id`",
    "../../escaped_from_run_tmp/shared",
    "a/b",
]


@pytest.mark.parametrize("name", ["shared", "my-shared_project", "v1.2", "_x"])
def test_plain_remote_dependency_names_are_valid(name: str) -> None:
    assert is_valid_remote_dependency_name(name)


@pytest.mark.parametrize(
    "name", [*_UNSAFE_REMOTE_DEPENDENCY_NAMES, "", ".hidden", "-flag", "a b"]
)
def test_unsafe_remote_dependency_names_are_invalid(name: str) -> None:
    assert not is_valid_remote_dependency_name(name)


def _public_getaddrinfo(
    *args: object, **kwargs: object
) -> List[Tuple[None, None, None, None, Tuple[str, int]]]:
    # TEST-NET-3 (RFC 5737): public, so check_remote_dependency_url allows it.
    return [(None, None, None, None, ("203.0.113.10", 0))]


def _write_manifest_with_remote_dependency(folder: pathlib.Path, name: str) -> None:
    (folder / "manifest.lkml").write_text(
        f"""
project_name: "my_project"

remote_dependency: {name} {{
  url: "https://github.com/org/shared-lookml.git"
  ref: "main"
}}
"""
    )


@pytest.mark.parametrize("name", _UNSAFE_REMOTE_DEPENDENCY_NAMES)
def test_remote_dependency_with_unsafe_name_is_skipped(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    _write_manifest_with_remote_dependency(tmp_path, name)
    mock_git_clone = MagicMock()
    monkeypatch.setattr(
        "datahub.ingestion.source.looker.lookml_source.GitClone", mock_git_clone
    )
    # The URL is public and allowed, so only the name check can stop the clone.
    monkeypatch.setattr("socket.getaddrinfo", _public_getaddrinfo)
    source = _lookml_source_for_folder(tmp_path)
    manifest = source.get_manifest_if_present(tmp_path)
    assert manifest is not None
    assert manifest.remote_dependencies[0].name == name  # lkml accepts it

    _check_manifests(source, tmp_path, tmp_dir=str(tmp_path / "tmp"))

    mock_git_clone.assert_not_called()
    assert name not in source.base_projects_folder
    assert source.reporter.num_remote_dependencies_skipped == 1
    assert [w.title for w in source.reporter.warnings] == [
        "Skipped remote LookML dependency with an invalid name"
    ]


def test_remote_dependency_deploy_key_stays_in_run_tmp_dir(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    _write_manifest_with_remote_dependency(project, "shared")
    run_tmp = tmp_path / "run_tmp"
    run_tmp.mkdir()

    fake_repo = MagicMock()
    fake_repo.active_branch.name = "main"
    monkeypatch.setattr("git.Repo.clone_from", MagicMock(return_value=fake_repo))
    monkeypatch.setattr("socket.getaddrinfo", _public_getaddrinfo)
    source = _lookml_source_for_folder(
        project,
        extra_config={
            "git_info": {
                "repo": "org/my_lookml",
                "deploy_key": "placeholder-not-a-real-key",
            }
        },
    )
    _check_manifests(source, project, tmp_dir=str(run_tmp))

    assert "shared" in source.base_projects_folder
    keys = list(tmp_path.rglob("ssh_key"))
    assert keys
    assert all((run_tmp / "_remote_") in k.parents for k in keys)
    # The dependency name is not part of the on-disk layout.
    assert not list(run_tmp.rglob("shared"))
