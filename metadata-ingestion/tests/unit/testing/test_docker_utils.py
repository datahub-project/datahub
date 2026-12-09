import subprocess
from typing import Any, List, Optional, Tuple
from unittest.mock import patch

import pytest

from datahub.testing.docker_utils import (
    _execute_setup_command,
    _project_image_ids,
    _prune_images,
    docker_compose_runner,
)


class _FakeCompose:
    """Stands in for pytest_docker's DockerComposeExecutor.

    Only ``execute`` is ever called by the prune helpers, and it returns bytes
    (or raises) exactly as the real executor does.
    """

    def __init__(self, output: bytes = b"", error: Optional[Exception] = None) -> None:
        self.output = output
        self.error = error
        self.calls: List[str] = []

    def execute(self, subcommand: str, **kwargs: Any) -> bytes:
        self.calls.append(subcommand)
        if self.error:
            raise self.error
        return self.output


def test_project_image_ids_parses_ids() -> None:
    compose = _FakeCompose(output=b"aaa111\nbbb222\n")
    assert _project_image_ids(compose) == {"aaa111", "bbb222"}  # type: ignore[arg-type]
    assert compose.calls == ["images -q"]


def test_project_image_ids_ignores_blank_lines() -> None:
    # A project whose containers are all gone prints nothing but a newline.
    compose = _FakeCompose(output=b"\n  \naaa111\n")
    assert _project_image_ids(compose) == {"aaa111"}  # type: ignore[arg-type]


def test_project_image_ids_survives_compose_failure() -> None:
    # Bookkeeping must never fail a module whose tests passed; leaking the
    # images (the old behavior) is the acceptable degradation.
    compose = _FakeCompose(error=Exception("compose exploded"))
    assert _project_image_ids(compose) == set()  # type: ignore[arg-type]


def _run_prune(
    image_ids: set,
    *,
    ci: bool,
    returncode: int = 0,
    stderr: str = "boom",
    raises: Optional[Exception] = None,
) -> List[Tuple[Any, ...]]:
    calls: List[Tuple[Any, ...]] = []

    class _Result:
        def __init__(self) -> None:
            self.returncode = returncode
            self.stdout = ""
            self.stderr = stderr

    def fake_run(cmd: Any, **kwargs: Any) -> Any:
        calls.append(tuple(cmd))
        if raises is not None:
            raise raises
        return _Result()

    with (
        patch("datahub.testing.docker_utils.is_ci", return_value=ci),
        patch("datahub.testing.docker_utils.subprocess.run", side_effect=fake_run),
    ):
        _prune_images(image_ids)
    return calls


def test_prune_images_removes_in_ci() -> None:
    calls = _run_prune({"bbb222", "aaa111"}, ci=True)
    # Sorted so the command is deterministic and easy to read in job logs.
    assert calls == [("docker", "image", "rm", "-f", "aaa111", "bbb222")]


def test_prune_images_skipped_outside_ci() -> None:
    # Locally the images are a cache: re-pulling costs more than the disk.
    assert _run_prune({"aaa111"}, ci=False) == []


def test_prune_images_noop_without_images() -> None:
    assert _run_prune(set(), ci=True) == []


def test_prune_images_tolerates_removal_failure() -> None:
    # An image another container still holds cannot be removed; that must be a
    # warning, not an exception raised from a passing module's teardown.
    calls = _run_prune({"aaa111"}, ci=True, returncode=1)
    assert calls == [("docker", "image", "rm", "-f", "aaa111")]


def test_prune_images_survives_missing_docker_binary() -> None:
    # No docker on PATH raises FileNotFoundError from subprocess.run. Pruning
    # is an optimization, so teardown must swallow it rather than fail a module
    # whose tests all passed.
    calls = _run_prune(
        {"aaa111"}, ci=True, raises=FileNotFoundError(2, "No such file: 'docker'")
    )
    assert calls == [("docker", "image", "rm", "-f", "aaa111")]


def test_prune_images_survives_timeout() -> None:
    # A wedged daemon must not block teardown forever and stall every module
    # after this one.
    calls = _run_prune(
        {"aaa111"},
        ci=True,
        raises=subprocess.TimeoutExpired(cmd="docker image rm", timeout=300.0),
    )
    assert calls == [("docker", "image", "rm", "-f", "aaa111")]


def test_prune_images_passes_a_timeout() -> None:
    kwargs: List[Any] = []

    def fake_run(cmd: Any, **kw: Any) -> Any:
        kwargs.append(kw)

        class _R:
            returncode = 0
            stdout = ""
            stderr = ""

        return _R()

    with (
        patch("datahub.testing.docker_utils.is_ci", return_value=True),
        patch("datahub.testing.docker_utils.subprocess.run", side_effect=fake_run),
    ):
        _prune_images({"aaa111"})

    assert kwargs[0].get("timeout"), "removal must be bounded"


def test_prune_images_ignores_benign_missing_image_lines() -> None:
    # A genuine failure still reports the ids another module already pruned.
    # Those lines must not be logged alongside the real conflict.
    import logging

    with patch.object(
        logging.getLogger("datahub.testing.docker_utils"), "warning"
    ) as warn:
        _run_prune(
            {"aaa111", "bbb222"},
            ci=True,
            returncode=1,
            stderr=(
                "Error response from daemon: conflict: unable to delete aaa111 "
                "(cannot be forced) - image is being used by running container x\n"
                "Error response from daemon: No such image: sha256:bbb222\n"
            ),
        )

    assert warn.call_count == 1
    logged = warn.call_args[0][0]
    assert "conflict" in logged
    assert "No such image" not in logged


def _warnings_from_prune(**kwargs: Any) -> List[str]:
    import logging

    with patch.object(
        logging.getLogger("datahub.testing.docker_utils"), "warning"
    ) as warn:
        _run_prune({"aaa111"}, ci=True, **kwargs)
    return [call[0][0] for call in warn.call_args_list]


def test_prune_images_warns_when_failure_has_no_output() -> None:
    # A nonzero exit with empty stderr must not be silent: suppressing it would
    # make a wholly failed cleanup look identical to a clean one.
    logged = _warnings_from_prune(returncode=1, stderr="   \n")
    assert len(logged) == 1
    assert "exited 1" in logged[0]


def test_prune_images_silent_when_all_lines_are_benign() -> None:
    # Every id was already pruned by an earlier module. Nothing went wrong, so
    # this must stay quiet even if docker chose a nonzero exit status.
    logged = _warnings_from_prune(
        returncode=1, stderr="Error response from daemon: No such image: sha256:aaa111"
    )
    assert logged == []


class _FlakyUpCompose(_FakeCompose):
    """Fails the first ``up_failures`` ``up`` commands the way pytest_docker reports a
    failed command, and records every subcommand in order."""

    def __init__(
        self,
        up_failures: int,
        error: str = "Error response from daemon: received unexpected HTTP status: "
        "500 Internal Server Error",
    ) -> None:
        super().__init__()
        self.up_failures = up_failures
        self.registry_error = error

    def execute(self, subcommand: str, **kwargs: Any) -> bytes:
        self.calls.append(subcommand)
        if subcommand.startswith("up") and self.up_failures > 0:
            self.up_failures -= 1
            raise Exception(
                f'Command {subcommand} returned 1: """{self.registry_error}""".'
            )
        return b""


def _run_up(compose: _FakeCompose) -> List[float]:
    sleeps: List[float] = []
    with patch("datahub.testing.docker_utils.time.sleep", side_effect=sleeps.append):
        _execute_setup_command(compose, "up --build --wait")  # type: ignore[arg-type]
    return sleeps


def _assert_backoff(sleeps: List[float], expected: List[float]) -> None:
    # Each wait is the base backoff plus up to half again of jitter, so parallel CI
    # jobs hitting the same registry do not retry in lockstep.
    assert len(sleeps) == len(expected)
    for slept, base in zip(sleeps, expected, strict=True):
        assert base <= slept <= base * 1.5


def test_up_runs_once_when_the_registry_answers() -> None:
    compose = _FlakyUpCompose(up_failures=0)
    assert _run_up(compose) == []
    assert compose.calls == ["up --build --wait"]


def test_up_is_retried_after_a_registry_error() -> None:
    compose = _FlakyUpCompose(up_failures=1)
    _assert_backoff(_run_up(compose), [10])
    assert compose.calls == ["up --build --wait"] * 2


def test_up_raises_the_registry_error_once_retries_run_out() -> None:
    compose = _FlakyUpCompose(up_failures=10)
    sleeps: List[float] = []
    with (
        patch("datahub.testing.docker_utils.time.sleep", side_effect=sleeps.append),
        pytest.raises(Exception, match="500 Internal Server Error"),
    ):
        _execute_setup_command(compose, "up --build --wait")  # type: ignore[arg-type]
    _assert_backoff(sleeps, [10, 30])
    assert len(compose.calls) == 3


def test_retry_waits_are_jittered() -> None:
    waits = {tuple(_run_up(_FlakyUpCompose(up_failures=1))) for _ in range(20)}
    assert len(waits) > 1


# Registry-side failures seen on CI runners, as `docker compose up` prints them.
@pytest.mark.parametrize(
    "error",
    [
        "Error response from daemon: received unexpected HTTP status: 503 Service Unavailable",
        "failed to resolve reference: unexpected status from HEAD request: 502 Bad Gateway",
        "toomanyrequests: You have reached your pull rate limit",
        "Error response from daemon: too many connections",
        'Get "https://registry-1.docker.io/v2/": net/http: TLS handshake timeout',
        "dial tcp 1.2.3.4:443: i/o timeout",
        "read tcp: connection reset by peer",
        "error pulling image configuration: unexpected EOF",
        'failed to do request: Head "https://mcr.microsoft.com/v2/x/manifests/latest": EOF',
        "net/http: HTTP/1.x transport connection broken: malformed HTTP status code",
    ],
)
def test_up_is_retried_after_registry_side_errors(error: str) -> None:
    compose = _FlakyUpCompose(up_failures=1, error=error)
    _assert_backoff(_run_up(compose), [10])
    assert len(compose.calls) == 2


# Failures a retry cannot fix: waiting would only delay reporting them.
@pytest.mark.parametrize(
    "error",
    [
        "manifest for acryldata/nope:v0 not found: manifest unknown",
        "pull access denied for acryldata/private, repository does not exist",
        "unauthorized: authentication required",
        "dial tcp: lookup registry-1.docker.io: no such host",
        "container test-db is unhealthy",
        "Bind for 0.0.0.0:5432 failed: port is already allocated",
    ],
)
def test_up_is_not_retried_after_permanent_errors(error: str) -> None:
    compose = _FlakyUpCompose(up_failures=10, error=error)
    with (
        patch("datahub.testing.docker_utils.time.sleep") as sleep,
        pytest.raises(Exception, match="returned 1"),
    ):
        _execute_setup_command(compose, "up --build --wait")  # type: ignore[arg-type]
    sleep.assert_not_called()
    assert len(compose.calls) == 1


def test_runner_retries_up_without_a_separate_pull() -> None:
    compose = _FlakyUpCompose(up_failures=1)
    runner_fixture = docker_compose_runner.__wrapped__(  # type: ignore[attr-defined]
        "docker compose", "proj", ["up --build --wait"], ["down -v"]
    )
    run = next(runner_fixture)
    with (
        patch(
            "datahub.testing.docker_utils.pytest_docker.plugin.DockerComposeExecutor",
            return_value=compose,
        ),
        patch("datahub.testing.docker_utils.time.sleep"),
        patch("datahub.testing.docker_utils.subprocess.run"),
        patch("datahub.testing.docker_utils._project_image_ids", return_value=set()),
        patch("datahub.testing.docker_utils._fixed_container_names", return_value=[]),
        run("docker-compose.yml", "key"),
    ):
        pass

    # No pull of its own: `up` pulls only missing images, and a build's base image
    # pull is covered by the same retry.
    assert compose.calls == ["up --build --wait", "up --build --wait", "down -v"]
