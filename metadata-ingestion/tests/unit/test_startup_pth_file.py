"""Verify the built wheel installs its startup .pth file where Python runs it.

`site` only processes .pth files at the root of site-packages. The tests build a
wheel from the real setup.py and pyproject.toml, but with only the few modules the
startup hook needs, so the build takes seconds and never writes to the source tree.
"""

import os
import re
import shutil
import subprocess
import sys
import venv
import zipfile
from pathlib import Path
from typing import Dict, Optional

import pytest
import sqlglot

_METADATA_INGESTION = Path(__file__).resolve().parents[2]
_SQLGLOT_DIR = Path(sqlglot.__file__).parent

_PROJECT_FILES = [
    "setup.py",
    "setup.cfg",
    "pyproject.toml",
    "README.md",
    "LICENSE",
    "*.pth",
    "src/*.py",
    "src/datahub/_*.py",
]


def _run(*args: str, **kwargs: object) -> str:
    result = subprocess.run(args, capture_output=True, text=True, **kwargs)  # type: ignore[call-overload]
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout.strip()


def _env(disable_c: Optional[str], **extra: str) -> Dict[str, str]:
    env = {
        k: v
        for k, v in os.environ.items()
        if k not in ("DATAHUB_SQLGLOT_DISABLE_C", "PYTHONPATH")
    }
    if disable_c is not None:
        env["DATAHUB_SQLGLOT_DISABLE_C"] = disable_c
    return {**env, **extra}


@pytest.fixture(scope="module")
def wheel(tmp_path_factory: pytest.TempPathFactory) -> Path:
    project = tmp_path_factory.mktemp("project")
    for pattern in _PROJECT_FILES:
        for source in _METADATA_INGESTION.glob(pattern):
            target = project / source.relative_to(_METADATA_INGESTION)
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(source, target)

    # Without --wheel, build makes the wheel from the sdist, as scripts/release.sh
    # does. No isolation: an isolated build would download setuptools.
    _run(
        sys.executable,
        *("-m", "build", "--no-isolation", "--skip-dependency-check"),
        str(project),
        cwd=project,
    )
    (built,) = (project / "dist").glob("*.whl")
    return built


@pytest.fixture(scope="module")
def installed_python(wheel: Path, tmp_path_factory: pytest.TempPathFactory) -> str:
    """The interpreter of a fresh venv that contains only the built wheel."""
    env_dir = tmp_path_factory.mktemp("installed") / "venv"
    venv.create(env_dir, with_pip=False, symlinks=os.name != "nt")
    python = str(env_dir / ("Scripts" if os.name == "nt" else "bin") / "python")
    _run(
        sys.executable,
        *("-m", "pip", "--python", python),
        *("install", "--no-deps", "--no-index", str(wheel)),
    )
    return python


def test_wheel_installs_only_sqlglot_pth_at_site_packages_root(wheel: Path) -> None:
    with zipfile.ZipFile(wheel) as zf:
        pth_paths = [name for name in zf.namelist() if name.endswith(".pth")]

    # Every process in the environment runs these files, so no other hook may be
    # added here unnoticed.
    assert [path.rsplit("/", 1)[-1] for path in pth_paths] == [
        "datahub_force_pure_python_sqlglot.pth"
    ]

    # A wheel has two places that install to the root of site-packages: its own
    # root and the root of <name>.data/purelib.
    parent = pth_paths[0].rpartition("/")[0]
    assert re.fullmatch(r"|[^/]+\.data/purelib", parent), pth_paths


@pytest.mark.parametrize(
    ("disable_c", "finder_installed"), [(None, False), ("0", False), ("1", True)]
)
def test_startup_never_imports_datahub(
    installed_python: str, disable_c: Optional[str], finder_installed: bool
) -> None:
    # Importing datahub applies its process-wide patches, such as the macOS
    # setproctitle no-op, which must not reach processes that never use datahub.
    code = (
        "import sys\n"
        "print('datahub' in sys.modules)\n"
        "print(any(type(f).__name__ == '_PurePythonSqlglotFinder'"
        " for f in sys.meta_path))\n"
    )
    output = _run(installed_python, "-c", code, env=_env(disable_c))
    assert output.split() == ["False", str(finder_installed)]


@pytest.mark.skipif(
    not list(_SQLGLOT_DIR.glob("tokenizer_core*.so")),
    reason="sqlglot[c] compiled extensions are not installed",
)
def test_disable_c_applies_when_sqlglot_is_imported_first(
    installed_python: str, tmp_path: Path
) -> None:
    # Expose only sqlglot from this environment, so that its own datahub cannot
    # stand in for the one in the wheel.
    (tmp_path / "sqlglot").symlink_to(_SQLGLOT_DIR, target_is_directory=True)

    code = "from sqlglot import tokenizer_core; print(tokenizer_core.__file__)"
    default = _run(
        installed_python, "-c", code, env=_env(None, PYTHONPATH=str(tmp_path))
    )
    disabled = _run(
        installed_python, "-c", code, env=_env("1", PYTHONPATH=str(tmp_path))
    )

    assert not default.endswith(".py")
    assert disabled.endswith("tokenizer_core.py")
