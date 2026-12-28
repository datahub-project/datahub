"""Verify the built wheel installs its startup .pth files where Python runs them.

`site` only processes .pth files at the root of site-packages. The tests build a
wheel from the real setup.py and pyproject.toml, but with only the few modules the
startup hooks need, so the build takes seconds and never writes to the source tree.
"""

import os
import shutil
import subprocess
import sys
import venv
import zipfile
from pathlib import Path

import pytest
import sqlglot

_METADATA_INGESTION = Path(__file__).resolve().parents[2]
_SQLGLOT_DIR = Path(sqlglot.__file__).parent

_PTH_FILES = {
    "datahub_force_pure_python_sqlglot.pth",
    "datahub_setproctitle_patch.pth",
}

_PROJECT_FILES = [
    "setup.py",
    "setup.cfg",
    "pyproject.toml",
    "README.md",
    "LICENSE",
    *sorted(_PTH_FILES),
    "src/datahub/__init__.py",
    "src/datahub/_version.py",
    "src/datahub/_force_pure_python_sqlglot.py",
    "src/datahub/_pkg_resources_finder.py",
    "src/datahub/_setproctitle_patch.py",
]


def _run(*args: str, **kwargs: object) -> str:
    result = subprocess.run(args, capture_output=True, text=True, **kwargs)  # type: ignore[call-overload]
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout.strip()


@pytest.fixture(scope="module")
def wheel(tmp_path_factory: pytest.TempPathFactory) -> Path:
    project = tmp_path_factory.mktemp("project")
    for name in _PROJECT_FILES:
        target = project / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(_METADATA_INGESTION / name, target)

    # No isolation: an isolated build would download setuptools.
    _run(
        sys.executable,
        *("-m", "build", "--wheel", "--no-isolation", "--skip-dependency-check"),
        str(project),
        cwd=project,
    )
    (built,) = (project / "dist").glob("*.whl")
    return built


def test_wheel_installs_pth_files_at_site_packages_root(wheel: Path) -> None:
    with zipfile.ZipFile(wheel) as zf:
        pth_paths = [name for name in zf.namelist() if name.endswith(".pth")]

    # A wheel has two places that install to the root of site-packages: its own
    # root and the root of <name>.data/purelib.
    installed_at_root = {
        parts[-1]
        for parts in (path.split("/") for path in pth_paths)
        if len(parts) == 1
        or (len(parts) == 3 and parts[0].endswith(".data") and parts[1] == "purelib")
    }
    assert installed_at_root == _PTH_FILES, pth_paths


@pytest.mark.skipif(
    not list(_SQLGLOT_DIR.glob("tokenizer_core*.so")),
    reason="sqlglot[c] compiled extensions are not installed",
)
def test_disable_c_applies_when_sqlglot_is_imported_first(
    wheel: Path, tmp_path: Path
) -> None:
    env_dir = tmp_path / "venv"
    venv.create(env_dir, with_pip=False, symlinks=os.name != "nt")
    bin_dir = "Scripts" if os.name == "nt" else "bin"
    python = str(env_dir / bin_dir / "python")
    _run(
        sys.executable,
        *("-m", "pip", "--python", python),
        *("install", "--no-deps", "--no-index", str(wheel)),
    )

    # Borrow sqlglot from this environment. .pth files are not processed for
    # PYTHONPATH entries, so only the freshly installed wheel can apply the switch.
    env = {**os.environ, "PYTHONPATH": str(_SQLGLOT_DIR.parent)}
    env.pop("DATAHUB_SQLGLOT_DISABLE_C", None)

    code = "from sqlglot import tokenizer_core; print(tokenizer_core.__file__)"
    default = _run(python, "-c", code, env=env)
    disabled = _run(python, "-c", code, env={**env, "DATAHUB_SQLGLOT_DISABLE_C": "1"})

    assert not default.endswith(".py")
    assert disabled.endswith("tokenizer_core.py")
