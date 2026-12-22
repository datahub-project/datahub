import pathlib
import shlex
from typing import Dict
from unittest.mock import MagicMock

import pytest
from pydantic import SecretStr

from datahub.ingestion.source.git.git_import import GitClone

_PLACEHOLDER_KEY = SecretStr("placeholder-not-a-real-key")


@pytest.mark.parametrize(
    "dir_name",
    # shlex.split does not run $(...), backticks or ';', so only characters that
    # change word splitting can show a missing quote here. The test below runs a
    # real shell to cover command substitution.
    ["with space", "x'quote", 'x"dquote'],
)
def test_ssh_identity_path_is_one_shell_word(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch, dir_name: str
) -> None:
    captured: Dict[str, str] = {}

    def fake_clone_from(
        url: str, to_path: str, env: Dict[str, str], **kw: object
    ) -> MagicMock:
        captured.update(env)
        return MagicMock()

    monkeypatch.setattr("git.Repo.clone_from", fake_clone_from)
    clone_root = tmp_path / dir_name
    GitClone(str(clone_root)).clone(
        ssh_key=_PLACEHOLDER_KEY, repo_url="git@example.com:org/repo.git"
    )

    argv = shlex.split(captured["GIT_SSH_COMMAND"])
    identity_file = pathlib.Path(argv[argv.index("-i") + 1])
    assert identity_file.is_file()
    assert identity_file.parent.parent.parent == clone_root


def test_shell_syntax_in_clone_dir_is_not_run(tmp_path: pathlib.Path) -> None:
    """git runs GIT_SSH_COMMAND through sh; the clone dir must not be evaluated."""
    sentinel = tmp_path / "sentinel"
    # No spaces or braces, so it also parses as a manifest.lkml block name.
    clone_root = tmp_path / f"x$(touch$IFS{sentinel})"

    with pytest.raises(RuntimeError):
        GitClone(str(clone_root)).clone(
            ssh_key=_PLACEHOLDER_KEY,
            # Port 1 on loopback refuses at once; nothing leaves the machine.
            repo_url="ssh://git@127.0.0.1:1/org/repo.git",
            timeout=10,
        )

    assert not sentinel.exists()
