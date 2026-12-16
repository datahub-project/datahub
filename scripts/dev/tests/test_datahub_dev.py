"""Unit tests for security-relevant guards in datahub_dev.py."""

import argparse
import os
import subprocess
import sys
from pathlib import Path
import pytest
import json
import time


# Add the scripts/dev directory to the path so we can import datahub_dev
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import datahub_dev


def _make_set_args(assignment: str) -> argparse.Namespace:
    return argparse.Namespace(assignment=assignment)


def test_env_set_rejects_newline_in_key(tmp_path, monkeypatch):
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", tmp_path / "test.env")
    result = datahub_dev.cmd_env_set(_make_set_args("BAD\nKEY=value"))
    assert result == 1


def test_env_set_rejects_newline_in_value(tmp_path, monkeypatch):
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", tmp_path / "test.env")
    result = datahub_dev.cmd_env_set(_make_set_args("MY_VAR=bad\nvalue"))
    assert result == 1


@pytest.mark.parametrize("bad_key", ["bad key", "#bad", "1INVALID", ""])
def test_env_set_rejects_invalid_key_chars(tmp_path, monkeypatch, bad_key):
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", tmp_path / "test.env")
    result = datahub_dev.cmd_env_set(_make_set_args(f"{bad_key}=value"))
    assert result == 1


def test_env_set_accepts_valid_key(tmp_path, monkeypatch):
    env_file = tmp_path / "test.env"
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", env_file)
    result = datahub_dev.cmd_env_set(_make_set_args("MY_VAR_123=somevalue"))
    assert result == 0
    assert "MY_VAR_123=somevalue" in env_file.read_text()


def test_dev_env_promotes_configured_aws_profile(tmp_path, monkeypatch, isolated_home):
    env_file = tmp_path / "test.env"
    env_file.write_text("AWS_PROFILE=developer\n")
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", env_file)
    monkeypatch.delenv("AWS_PROFILE", raising=False)

    assert datahub_dev._dev_env()["AWS_PROFILE"] == "developer"


def test_dev_env_omits_blank_aws_profile(tmp_path, monkeypatch, isolated_home):
    env_file = tmp_path / "test.env"
    env_file.write_text("AWS_PROFILE=\n")
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", env_file)
    monkeypatch.delenv("AWS_PROFILE", raising=False)

    assert "AWS_PROFILE" not in datahub_dev._dev_env()


def test_dev_env_publishes_every_promoted_key_for_gradle(
    tmp_path, monkeypatch, isolated_home
):
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", tmp_path / "test.env")

    published = datahub_dev._dev_env()["DATAHUB_DEV_PROMOTED_ENV_KEYS"].split(",")

    assert set(datahub_dev._PROMOTED_ENV_KEYS) <= set(published)


@pytest.fixture(autouse=True)
def isolated_home(tmp_path, monkeypatch):
    # _dev_env() prepares ~/.aws/sso/cache and placeholders under ~/.datahub/dev.
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(datahub_dev, "DATAHUB_DEV_DIR", tmp_path / "dev")
    monkeypatch.setattr(
        datahub_dev, "INSTANCES_FILE", tmp_path / "dev" / "instances.json"
    )
    (tmp_path / "dev").mkdir()
    monkeypatch.delenv("DATAHUB_DEV_AWS_DIR", raising=False)
    monkeypatch.delenv("DATAHUB_DEV_GCLOUD_DIR", raising=False)
    return home


def test_dev_env_promotes_cloud_session_settings(tmp_path, monkeypatch, isolated_home):
    env_file = tmp_path / "test.env"
    env_file.write_text(
        "AWS_REGION=eu-central-2\n"
        "BEDROCK_EMBEDDING_AWS_REGION=eu-central-1\n"
        "BEDROCK_AWS_REGION=eu-central-2\n"
        "GOOGLE_CLOUD_PROJECT=my-project\n"
        "UNRELATED_SETTING=ignored\n"
    )
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", env_file)
    for key in (
        "AWS_REGION",
        "BEDROCK_EMBEDDING_AWS_REGION",
        "BEDROCK_AWS_REGION",
        "GOOGLE_CLOUD_PROJECT",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.delenv("UNRELATED_SETTING", raising=False)

    env = datahub_dev._dev_env()

    assert env["AWS_REGION"] == "eu-central-2"
    assert env["BEDROCK_EMBEDDING_AWS_REGION"] == "eu-central-1"
    assert env["BEDROCK_AWS_REGION"] == "eu-central-2"
    assert env["GOOGLE_CLOUD_PROJECT"] == "my-project"
    assert "UNRELATED_SETTING" not in env


def test_dev_env_shell_value_wins_over_saved_value(
    tmp_path, monkeypatch, isolated_home
):
    env_file = tmp_path / "test.env"
    env_file.write_text("AWS_REGION=eu-central-2\n")
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", env_file)
    monkeypatch.setenv("AWS_REGION", "us-east-1")

    assert datahub_dev._dev_env()["AWS_REGION"] == "us-east-1"


def test_dev_env_uses_placeholders_for_missing_cloud_config_dirs(
    tmp_path, monkeypatch, isolated_home
):
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", tmp_path / "test.env")

    env = datahub_dev._dev_env()

    assert (Path(env["DATAHUB_DEV_AWS_DIR"]) / "sso" / "cache").is_dir()
    assert Path(env["DATAHUB_DEV_GCLOUD_DIR"]).is_dir()
    assert not (isolated_home / ".aws").exists()


def test_dev_env_uses_placeholder_for_unwritable_empty_aws_dir(
    tmp_path, monkeypatch, isolated_home
):
    aws_dir = isolated_home / ".aws"
    aws_dir.mkdir(parents=True)
    aws_dir.chmod(0o555)
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", tmp_path / "test.env")

    try:
        env = datahub_dev._dev_env()
    finally:
        aws_dir.chmod(0o755)

    assert (Path(env["DATAHUB_DEV_AWS_DIR"]) / "sso" / "cache").is_dir()
    assert env["DATAHUB_DEV_AWS_DIR"] != str(aws_dir)


def test_dev_env_uses_placeholder_for_unwritable_aws_dir_that_already_has_sso_cache(
    tmp_path, monkeypatch, isolated_home
):
    aws_dir = isolated_home / ".aws"
    (aws_dir / "sso" / "cache").mkdir(parents=True)
    aws_dir.chmod(0o555)
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", tmp_path / "test.env")
    monkeypatch.setattr(datahub_dev, "DATAHUB_DEV_DIR", tmp_path / "dev")

    try:
        env = datahub_dev._dev_env()
    finally:
        aws_dir.chmod(0o755)

    assert (Path(env["DATAHUB_DEV_AWS_DIR"]) / "sso" / "cache").is_dir()
    assert env["DATAHUB_DEV_AWS_DIR"] != str(aws_dir)


def test_dev_env_keeps_unwritable_aws_dir_that_has_credentials(
    tmp_path, monkeypatch, isolated_home
):
    aws_dir = isolated_home / ".aws"
    aws_dir.mkdir(parents=True)
    (aws_dir / "credentials").write_text("[default]\n")
    aws_dir.chmod(0o555)
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", tmp_path / "test.env")

    try:
        env = datahub_dev._dev_env()
    finally:
        aws_dir.chmod(0o755)

    assert "DATAHUB_DEV_AWS_DIR" not in env


def test_dev_env_uses_placeholder_for_unwritable_empty_gcloud_dir(
    tmp_path, monkeypatch, isolated_home
):
    gcloud_dir = isolated_home / ".config" / "gcloud"
    gcloud_dir.mkdir(parents=True)
    gcloud_dir.chmod(0o555)
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", tmp_path / "test.env")
    monkeypatch.setattr(datahub_dev, "DATAHUB_DEV_DIR", tmp_path / "dev")

    try:
        env = datahub_dev._dev_env()
    finally:
        gcloud_dir.chmod(0o755)

    assert env["DATAHUB_DEV_GCLOUD_DIR"] != str(gcloud_dir)
    assert Path(env["DATAHUB_DEV_GCLOUD_DIR"]).is_dir()


def test_dev_env_keeps_unwritable_gcloud_dir_that_has_content(
    tmp_path, monkeypatch, isolated_home
):
    gcloud_dir = isolated_home / ".config" / "gcloud"
    gcloud_dir.mkdir(parents=True)
    (gcloud_dir / "application_default_credentials.json").write_text("{}")
    gcloud_dir.chmod(0o555)
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", tmp_path / "test.env")

    try:
        env = datahub_dev._dev_env()
    finally:
        gcloud_dir.chmod(0o755)

    assert "DATAHUB_DEV_GCLOUD_DIR" not in env


def test_dev_env_mounts_existing_cloud_config_dirs(
    tmp_path, monkeypatch, isolated_home
):
    (isolated_home / ".aws").mkdir(parents=True)
    (isolated_home / ".config" / "gcloud").mkdir(parents=True)
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", tmp_path / "test.env")

    env = datahub_dev._dev_env()

    assert "DATAHUB_DEV_AWS_DIR" not in env
    assert "DATAHUB_DEV_GCLOUD_DIR" not in env
    # Pre-created so Docker does not create the SSO cache sub-mount source as root.
    assert (isolated_home / ".aws" / "sso" / "cache").is_dir()


def test_dev_env_makes_gcp_credentials_path_absolute(
    tmp_path, monkeypatch, isolated_home
):
    key_file = tmp_path / "key.json"
    key_file.write_text("{}")
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", tmp_path / "test.env")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", "key.json")

    assert datahub_dev._dev_env()["GOOGLE_APPLICATION_CREDENTIALS"] == str(key_file)


def test_dev_env_drops_missing_gcp_credentials_file(
    tmp_path, monkeypatch, isolated_home
):
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", tmp_path / "test.env")
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(tmp_path / "missing.json"))

    assert "GOOGLE_APPLICATION_CREDENTIALS" not in datahub_dev._dev_env()


def test_load_flag_classification_handles_corrupt_json(tmp_path, monkeypatch):
    corrupt_file = tmp_path / "flag-classification.json"
    corrupt_file.write_text("{this is not valid json")
    monkeypatch.setattr(datahub_dev, "GENERATED_MANIFEST", corrupt_file)
    result = datahub_dev._load_flag_classification()
    assert result == {"dynamic": {}, "static": {}}


def test_plugin_loading_extend_config(tmp_path, monkeypatch):
    """A valid ext file's extend_config() is called and augments the config."""
    ext_file = tmp_path / "datahub_dev_ext.py"
    ext_file.write_text(
        "from datahub_dev import DevToolingConfig, ServiceConfig\n"
        "def extend_config(config: DevToolingConfig) -> DevToolingConfig:\n"
        "    config.rebuild_module_aliases['integrations'] = 'datahub-integrations-service'\n"
        "    config.services.append(ServiceConfig('integrations', 'http://localhost:9003/health', required=False))\n"
        "    return config\n"
    )
    # Make _load_config() look for the ext file in tmp_path
    monkeypatch.setattr(datahub_dev, "__file__", str(tmp_path / "datahub_dev.py"))
    config = datahub_dev._load_config()
    assert "integrations" in config.rebuild_module_aliases
    assert (
        config.rebuild_module_aliases["integrations"] == "datahub-integrations-service"
    )
    assert any(svc.name == "integrations" for svc in config.services)


def test_env_list_pending_restart_no_sentinel(tmp_path, monkeypatch, capsys):
    """pending_restart=true when vars exist but sentinel has never been written."""
    env_file = tmp_path / "test.env"
    sentinel = tmp_path / "test.applied.env"
    env_file.write_text("FOO=bar\n")
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", env_file)
    monkeypatch.setattr(datahub_dev, "DEV_ENV_SENTINEL", sentinel)
    monkeypatch.setattr(datahub_dev, "REPO_ROOT", tmp_path)

    result = datahub_dev.cmd_env_list(argparse.Namespace())
    assert result == 0
    out = json.loads(capsys.readouterr().out)
    assert out["pending_restart"] is True
    assert out["vars"] == {"FOO": "bar"}


def test_env_list_pending_restart_false_after_sentinel(tmp_path, monkeypatch, capsys):
    """pending_restart=false when sentinel is newer than env file."""
    env_file = tmp_path / "test.env"
    sentinel = tmp_path / "test.applied.env"
    env_file.write_text("FOO=bar\n")
    # Write sentinel after env file so its mtime is newer
    sentinel.write_text(str(time.time()))
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", env_file)
    monkeypatch.setattr(datahub_dev, "DEV_ENV_SENTINEL", sentinel)
    monkeypatch.setattr(datahub_dev, "REPO_ROOT", tmp_path)

    result = datahub_dev.cmd_env_list(argparse.Namespace())
    assert result == 0
    out = json.loads(capsys.readouterr().out)
    assert out["pending_restart"] is False
    assert out["vars"] == {"FOO": "bar"}


def test_env_list_pending_restart_true_after_newer_env(tmp_path, monkeypatch, capsys):
    """pending_restart=true when env file is newer than sentinel."""

    sentinel = tmp_path / "test.applied.env"
    env_file = tmp_path / "test.env"
    # Write sentinel first (older mtime), then env file (newer mtime)
    sentinel.write_text("0")
    env_file.write_text("FOO=bar\n")
    # Ensure env file mtime > sentinel mtime
    os.utime(sentinel, (0, 0))

    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", env_file)
    monkeypatch.setattr(datahub_dev, "DEV_ENV_SENTINEL", sentinel)
    monkeypatch.setattr(datahub_dev, "REPO_ROOT", tmp_path)

    result = datahub_dev.cmd_env_list(argparse.Namespace())
    assert result == 0
    out = json.loads(capsys.readouterr().out)
    assert out["pending_restart"] is True


def test_env_list_empty_no_pending(tmp_path, monkeypatch, capsys):
    """pending_restart=false when no vars are set (nothing to apply)."""
    env_file = tmp_path / "test.env"
    sentinel = tmp_path / "test.applied.env"
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", env_file)
    monkeypatch.setattr(datahub_dev, "DEV_ENV_SENTINEL", sentinel)
    monkeypatch.setattr(datahub_dev, "REPO_ROOT", tmp_path)

    result = datahub_dev.cmd_env_list(argparse.Namespace())
    assert result == 0
    out = json.loads(capsys.readouterr().out)
    assert out["pending_restart"] is False
    assert out["vars"] == {}


def test_env_clean_removes_sentinel(tmp_path, monkeypatch):
    """env clean removes sentinel alongside stale env file."""
    # Create a stale env file + sentinel for a branch that doesn't exist
    stale_env = tmp_path / "datahub-dev-old-branch.env"
    stale_sentinel = tmp_path / "datahub-dev-old-branch.applied.env"
    stale_env.write_text("OLD=1\n")
    stale_sentinel.write_text("12345")

    monkeypatch.setattr(datahub_dev, "DOCKER_DIR", tmp_path)
    monkeypatch.setattr(
        datahub_dev, "DEV_ENV_FILE", tmp_path / "datahub-dev-current.env"
    )
    # No local branches → only 'local' fallback is active
    monkeypatch.setattr(
        datahub_dev,
        "_run",
        lambda *a, **kw: type("R", (), {"returncode": 0, "stdout": ""})(),
    )

    result = datahub_dev.cmd_env_clean(argparse.Namespace(dry_run=False))
    assert result == 0
    assert not stale_env.exists()
    assert not stale_sentinel.exists()


def test_plugin_loading_bad_ext_does_not_crash(tmp_path, monkeypatch):
    """A broken ext file is silently skipped; default config is returned."""
    ext_file = tmp_path / "datahub_dev_ext.py"
    ext_file.write_text("this is not valid python !!!\n")
    monkeypatch.setattr(datahub_dev, "__file__", str(tmp_path / "datahub_dev.py"))
    # Should not raise — bad ext file produces a warning but returns default config
    config = datahub_dev._load_config()
    assert "gms" in config.rebuild_module_aliases
    assert any(svc.name == "gms" for svc in config.services)


@pytest.mark.parametrize(
    "changed_files,expected_services,expected_build_modules",
    [
        (
            {"metadata-service/war/src/A.java"},
            {"datahub-gms"},
            {":metadata-service:war"},
        ),
        (
            {"datahub-web-react/src/a.tsx", "datahub-frontend/app/B.java"},
            {"datahub-frontend-react"},
            {":datahub-frontend"},
        ),
        # The ai-service image bundles the shared tools package.
        (
            {
                "packages/datahub-core-mcp-tools/src/a.py",
                "packages/datahub-ai-service/src/b.py",
            },
            {"datahub-ai-service"},
            {":packages:datahub-ai-service"},
        ),
        # Shared or unmapped sources keep the full build graph.
        ({"metadata-io/src/C.java"}, set(), set()),
        ({"metadata-service/war/src/A.java", "README.md"}, set(), set()),
    ],
)
def test_detect_changed_modules_narrows_only_service_owned_changes(
    changed_files, expected_services, expected_build_modules
):
    modules = datahub_dev._detect_changed_modules(changed_files)
    assert {container for _, _, container in modules} == expected_services
    assert {task.rsplit(":", 1)[0] for _, task, _ in modules} == expected_build_modules


def test_detect_changed_modules_overlapping_prefixes_keep_full_graph(monkeypatch):
    monkeypatch.setitem(
        datahub_dev.CONFIG.module_to_container,
        "metadata-service/",
        (":metadata-service:other:bootJar", "datahub-other"),
    )
    assert datahub_dev._detect_changed_modules({"metadata-service/war/A.java"}) == []


def _rebuild_gradle_cmd(monkeypatch, module=None, changed_files=None):
    calls = []

    def fake_run(cmd, **kwargs):
        calls.append(cmd)
        return argparse.Namespace(returncode=1)

    monkeypatch.setattr(datahub_dev, "_run", fake_run)
    monkeypatch.setattr(
        datahub_dev, "_changed_worktree_files", lambda: changed_files or set()
    )
    datahub_dev.cmd_rebuild(argparse.Namespace(module=module, wait=False))
    return calls[0]


def test_rebuild_passes_build_modules_for_service_owned_changes(monkeypatch):
    cmd = _rebuild_gradle_cmd(
        monkeypatch, changed_files={"metadata-service/war/src/A.java"}
    )
    assert "-PbuildModules=:metadata-service:war" in cmd


def test_rebuild_omits_build_modules_for_shared_changes(monkeypatch):
    cmd = _rebuild_gradle_cmd(monkeypatch, changed_files={"metadata-io/src/C.java"})
    assert not any(arg.startswith("-PbuildModules") for arg in cmd)


def test_rebuild_module_alias_builds_all_service_modules(monkeypatch):
    cmd = _rebuild_gradle_cmd(monkeypatch, module="frontend")
    assert "-PbuildModules=:datahub-frontend" in cmd


def test_smoke_test_env_drops_inherited_profile(tmp_path, monkeypatch):
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", tmp_path / "test.env")
    monkeypatch.setattr(datahub_dev, "_gms_url", lambda: "http://localhost:9080")
    monkeypatch.setenv("DATAHUB_PROFILE", "acme")
    monkeypatch.delenv("DATAHUB_GMS_URL", raising=False)

    env = datahub_dev._smoke_test_env()

    assert "DATAHUB_PROFILE" not in env
    assert env["DATAHUB_GMS_URL"] == "http://localhost:9080"


def test_shell_env_clears_profile_before_exporting_url(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(datahub_dev, "DEV_ENV_FILE", tmp_path / "test.env")
    monkeypatch.setattr(datahub_dev, "_gms_url", lambda: "http://localhost:9080")

    assert datahub_dev.cmd_shell_env(argparse.Namespace()) == 0

    lines = capsys.readouterr().out.splitlines()
    assert lines[:2] == [
        "unset DATAHUB_PROFILE",
        "export DATAHUB_GMS_URL=http://localhost:9080",
    ]


def test_local_frontend_uses_gradle_preparation_and_assigned_port(
    tmp_path, monkeypatch
):
    import datahub_dev_local

    stack_dir = tmp_path / "stack"
    stack_dir.mkdir()
    (stack_dir / "stack.json").write_text('{"frontendPort": 10002}')
    monkeypatch.setattr(datahub_dev, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(datahub_dev, "WORKTREE_ID", "test-worktree")
    monkeypatch.setattr(
        datahub_dev_local, "local_data_dir", lambda worktree_id: stack_dir
    )
    captured = {}

    def fake_run(command, **kwargs):
        captured["command"] = command
        captured["kwargs"] = kwargs
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(datahub_dev.subprocess, "run", fake_run)
    # A real frontend on this machine may hold the port; the test is about the command.
    monkeypatch.setattr(datahub_dev, "_is_port_free", lambda port: True)

    assert datahub_dev.cmd_frontend(argparse.Namespace(local=True, preview=False)) == 0
    assert captured["command"][0:2] == ["./gradlew", ":datahub-web-react:yarnServe"]
    assert "-PfrontendPort=10002" in captured["command"]
    assert "-PfrontendMode=lite" in captured["command"]


def test_frontend_local_reuses_running_hmr_server(tmp_path, monkeypatch):
    import datahub_dev_local

    stack_dir = tmp_path / "stack"
    stack_dir.mkdir()
    (stack_dir / "stack.json").write_text('{"frontendPort": 10002}')
    monkeypatch.setattr(datahub_dev, "WORKTREE_ID", "test-worktree")
    monkeypatch.setattr(
        datahub_dev_local, "local_data_dir", lambda worktree_id: stack_dir
    )
    monkeypatch.setattr(
        datahub_dev_local, "_load_pids", lambda path: {"frontend": 12345}
    )
    monkeypatch.setattr(datahub_dev_local, "_http_ok", lambda url, timeout=3: True)
    monkeypatch.setattr(datahub_dev, "_is_port_free", lambda port: False)
    monkeypatch.setattr(
        datahub_dev.subprocess,
        "run",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("started duplicate frontend")
        ),
    )

    assert datahub_dev.cmd_frontend(argparse.Namespace(local=True, preview=False)) == 0


def test_docker_frontend_uses_gradle_preparation(tmp_path, monkeypatch):
    monkeypatch.setattr(datahub_dev, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(datahub_dev, "_frontend_url", lambda: "http://localhost:10002")
    captured = {}

    def fake_run(command, **kwargs):
        captured["command"] = command
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(datahub_dev.subprocess, "run", fake_run)

    assert datahub_dev.cmd_frontend(argparse.Namespace(local=False, preview=False)) == 0
    assert captured["command"][0:2] == ["./gradlew", ":datahub-web-react:yarnServe"]
    # Vite proxies to this worktree's mapped Play port, not yarnServe's default.
    assert "-Pproxy=http://localhost:10002" in captured["command"]


def test_preview_without_build_requires_existing_bundle(tmp_path, monkeypatch):
    monkeypatch.setattr(datahub_dev, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(
        datahub_dev.subprocess,
        "run",
        lambda *args, **kwargs: (_ for _ in ()).throw(
            AssertionError("started without dist")
        ),
    )

    assert (
        datahub_dev.cmd_frontend(
            argparse.Namespace(local=False, preview=True, build=False)
        )
        == 1
    )


def _register_docker_instance(options=None):
    instance = {"type": "local", "slot": 0, "ports": {}}
    if options:
        instance["docker_options"] = options
    datahub_dev._update_registry(
        lambda r: r["instances"].__setitem__(datahub_dev.WORKTREE_ID, instance)
    )


def test_dev_env_exports_env_mode_without_job(monkeypatch):
    monkeypatch.delenv("CI", raising=False)
    monkeypatch.delenv("DATAHUB_ENV_JOB_DIR", raising=False)
    env = datahub_dev._dev_env()
    assert env["DATAHUB_ENV_MODE"] == "local"
    assert "DATAHUB_ENV_JOB_DIR" not in env
    monkeypatch.setenv("CI", "1")
    assert datahub_dev._dev_env()["DATAHUB_ENV_MODE"] == "ci"


def test_dev_env_uses_recorded_job_as_absolute_dir(monkeypatch, tmp_path):
    monkeypatch.delenv("CI", raising=False)
    for name in ("common/gms.env", "docker/gms.env", "docker/variants/debug/gms.env"):
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).touch()
    monkeypatch.setenv("DATAHUB_ENV_EXTENSION_DIR", str(tmp_path))
    extension = os.path.relpath(tmp_path, datahub_dev.REPO_ROOT)
    _register_docker_instance({"job": "smoke-test"})
    env = datahub_dev._dev_env()
    assert env["DATAHUB_ENV_JOB_DIR"] == str(datahub_dev.REPO_ROOT / "smoke-test/env")
    assert datahub_dev._docker_layer_order(datahub_dev._get_instance()) == [
        "env/common/gms.env",
        "env/docker/shared/datastore.env",
        "env/docker/shared/search.env",
        "env/docker/shared/neo4j.env",
        "env/docker/shared/indexing.env",
        "env/docker/gms.env",
        "env/docker/variants/debug/gms.env",
        f"{extension}/common/gms.env",
        f"{extension}/docker/gms.env",
        f"{extension}/docker/variants/debug/gms.env",
        "smoke-test/env/gms.env",
        "smoke-test/env/docker/all.env",
        "smoke-test/env/docker/gms.env",
        datahub_dev.DEV_ENV_FILE.relative_to(datahub_dev.REPO_ROOT).as_posix(),
    ]


def test_shared_env_groups_agree_across_readers(monkeypatch):
    """Every hand-written list of env/docker/shared/ group files names the same groups per service."""
    import re

    monkeypatch.delenv("DATAHUB_ENV_EXTENSION_DIR", raising=False)
    # A run of group-file entries followed by the service file they belong to.
    run = re.compile(
        r"((?:^\s*- \.\./\.\./env/docker/shared/[\w-]+\.env\n)+)"
        r"^\s*- \.\./\.\./env/docker/([\w-]+)\.env$",
        re.M,
    )
    readers = [
        "docker/profiles/docker-compose.gms.yml",
        "docker/profiles/docker-compose.actions.yml",
        "docker/mysql/docker-compose.mysql.yml",
        "docker/datahub-upgrade/datahub-upgrade.sh",
    ]
    groups: dict[str, set[tuple[str, ...]]] = {}
    for reader in readers:
        matches = run.findall((datahub_dev.REPO_ROOT / reader).read_text())
        assert matches, reader
        for entries, service in matches:
            found = tuple(re.findall(r"shared/([\w-]+)\.env", entries))
            groups.setdefault(service, set()).add(found)
    assert all(len(lists) == 1 for lists in groups.values()), groups
    layers = " ".join(datahub_dev._docker_layer_order(None))
    assert {tuple(re.findall(r"shared/([\w-]+)\.env", layers))} == groups["gms"]


def test_dev_env_drops_inherited_job_dir_without_recorded_job(monkeypatch):
    monkeypatch.setenv("DATAHUB_ENV_JOB_DIR", "/stale")
    assert "DATAHUB_ENV_JOB_DIR" not in datahub_dev._dev_env()


def test_dev_env_rejects_missing_extension_dir(monkeypatch):
    monkeypatch.setenv("DATAHUB_ENV_EXTENSION_DIR", "no-such-extension")
    with pytest.raises(RuntimeError, match="DATAHUB_ENV_EXTENSION_DIR"):
        datahub_dev._dev_env()


def test_dev_env_accepts_extension_root_without_docker_folder(monkeypatch, tmp_path):
    monkeypatch.setenv("DATAHUB_ENV_EXTENSION_DIR", str(tmp_path))
    assert datahub_dev._dev_env()["DATAHUB_ENV_MODE"]


def test_dev_env_works_when_job_has_no_env_folder(monkeypatch):
    monkeypatch.delenv("DATAHUB_ENV_EXTENSION_DIR", raising=False)
    _register_docker_instance({"job": "playwright"})
    assert datahub_dev._dev_env()["DATAHUB_ENV_JOB_DIR"].endswith("/env")


def test_env_list_omits_layers_for_remote_instance(capsys):
    datahub_dev._update_registry(
        lambda r: r["instances"].__setitem__(
            datahub_dev.WORKTREE_ID, {"type": "remote", "slot": 0, "ports": {}}
        )
    )
    assert datahub_dev.cmd_env_list(argparse.Namespace()) == 0
    assert "layers" not in json.loads(capsys.readouterr().out)


def test_env_list_shows_layers_for_docker_instance_only(capsys):
    _register_docker_instance({"job": "smoke-test"})
    assert datahub_dev.cmd_env_list(argparse.Namespace()) == 0
    layers = json.loads(capsys.readouterr().out)["layers"]
    assert "smoke-test/env/gms.env" in layers


def test_remote_start_forwards_job_and_mode(monkeypatch):
    calls = []
    monkeypatch.setattr(datahub_dev, "RUNNER", "runner.sh")
    monkeypatch.setattr(
        datahub_dev,
        "_run",
        lambda cmd, **kw: calls.append(cmd) or subprocess.CompletedProcess(cmd, 0),
    )
    monkeypatch.setattr(
        datahub_dev,
        "_register_remote_instance",
        lambda runner, slot: {"ports": datahub_dev._compute_ports(slot)},
    )
    args = argparse.Namespace(job="playwright", mode="ci", timeout=1)
    assert datahub_dev._cmd_start_remote(args) == 0
    exec_cmd = next(c for c in calls if c[1:2] == ["exec"])
    assert exec_cmd[exec_cmd.index("--job") + 1] == "playwright"
    assert exec_cmd[exec_cmd.index("--mode") + 1] == "ci"


def test_docker_start_records_job_and_mode(monkeypatch):
    monkeypatch.setattr(datahub_dev, "RUNNER", None)
    monkeypatch.setattr(datahub_dev, "_find_conflicting_projects", lambda ports: [])
    monkeypatch.setattr(
        datahub_dev, "_run", lambda *a, **k: subprocess.CompletedProcess(a, 1)
    )
    _register_docker_instance()
    args = argparse.Namespace(
        job="smoke-test", mode="ci", timeout=1, ai=False, no_ai=False
    )
    assert datahub_dev.cmd_start(args) == 1  # Gradle stubbed to fail
    assert datahub_dev._get_instance()["docker_options"] == {
        "job": "smoke-test",
        "mode": "ci",
    }
    assert datahub_dev._dev_env()["DATAHUB_ENV_MODE"] == "ci"
