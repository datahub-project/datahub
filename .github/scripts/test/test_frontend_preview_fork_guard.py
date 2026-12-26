"""Frontend Preview on pull requests from other repositories (forks).

A fork's pull request gets no secrets and a read-only GITHUB_TOKEN. The deploy job
still builds the frontend and checks sourcemap sizes for it, and Publish skips itself
without the Cloudflare token. Only the steps that comment on the pull request and the
boot A/B that feeds a comment must skip, on the job's ``HEAD_IN_THIS_REPO``.

These tests evaluate the job env and every ``if`` of the deploy job with GitHub's
expression rules (loose equality, so the boolean ``fork`` is never equal to the string
``'true'``) and compare the steps that run on a same-repo pull request with those on a
fork's.
"""

import math
import re
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[3]
WORKFLOW = REPO_ROOT / ".github/workflows/react-cloudflare-pages.yml"
# No longer read by the workflow: kept in the contexts so an old-style guard is evaluated.
FORK = "github.event.pull_request.head.repo.fork"
HEAD_REPO = "github.event.pull_request.head.repo.full_name"
REPOSITORY = "owner/datahub"
GUARD = " && env.HEAD_IN_THIS_REPO == 'true' }}"

# The PR comment step (it also makes the dist copies the A/B compares) and the A/B steps.
SKIPPED_ON_FORKS = {
    "Report initial JS bundle size",
    "Set up Node for web-vitals",
    "Cache Puppeteer Chrome",
    "Report boot web vitals",
    "Upload boot web vitals",
}
# Steps that call the API to write a pull request comment.
_COMMENT_WRITERS = re.compile(r"upsert_pr_comment|gh pr comment|/comments\b")

Value = str | bool | float | None

_TOKEN = re.compile(
    r"\s*(?:(?P<str>'(?:[^']|'')*')|(?P<num>\d+(?:\.\d+)?)"
    r"|(?P<op>==|!=|&&|\|\||!|\(|\)|,)|(?P<name>[A-Za-z_][\w.\-]*))"
)


def _number(value: Value) -> float:
    if value is None:
        return 0.0
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, float):
        return value
    text = value.strip()
    if text == "":
        return 0.0
    try:
        return float(text)
    except ValueError:
        return math.nan


def _equal(left: Value, right: Value) -> bool:
    """GitHub's ==: same type compares directly (strings ignore case), else both become numbers."""
    if type(left) is type(right):
        if isinstance(left, str) and isinstance(right, str):
            return left.casefold() == right.casefold()
        return left == right
    return _number(left) == _number(right)  # NaN is never equal, so true != 'true'


def _truthy(value: Value) -> bool:
    if isinstance(value, float):
        return value != 0 and not math.isnan(value)
    return bool(value)


def _starts_with(text: Value, prefix: Value) -> bool:
    return str(text or "").casefold().startswith(str(prefix or "").casefold())


_FUNCTIONS: dict[str, Callable[..., Value]] = {
    "startsWith": _starts_with,
    # Only the fork repo's release-only upload calls it; no test here writes its file.
    "hashFiles": lambda *_patterns: "",
}


class _Parser:
    """Recursive descent over the subset of GitHub expressions this workflow uses."""

    def __init__(self, expression: str, context: Mapping[str, Value]) -> None:
        body = expression.strip()
        if body.startswith("${{") and body.endswith("}}"):
            body = body[3:-2]
        self.tokens: list[tuple[str, str]] = []
        pos = 0
        body = body.strip()
        while pos < len(body):
            match = _TOKEN.match(body, pos)
            if match is None:
                raise ValueError(f"Unsupported expression at {body[pos:]!r}")
            pos = match.end()
            kind = match.lastgroup
            assert kind is not None
            self.tokens.append((kind, match.group(kind)))
        self.pos = 0
        self.context = context

    def _peek(self) -> str | None:
        return self.tokens[self.pos][1] if self.pos < len(self.tokens) else None

    def _take(self, expected: str | None = None) -> tuple[str, str]:
        token = self.tokens[self.pos]
        if expected is not None and token[1] != expected:
            raise ValueError(f"Expected {expected!r}, got {token[1]!r}")
        self.pos += 1
        return token

    def parse(self) -> Value:
        value = self._or()
        if self.pos != len(self.tokens):
            raise ValueError(f"Trailing tokens: {self.tokens[self.pos :]}")
        return value

    def _or(self) -> Value:
        value = self._and()
        while self._peek() == "||":
            self._take()
            right = self._and()
            value = value if _truthy(value) else right
        return value

    def _and(self) -> Value:
        value = self._equality()
        while self._peek() == "&&":
            self._take()
            right = self._equality()
            value = right if _truthy(value) else value
        return value

    def _equality(self) -> Value:
        value = self._unary()
        while self._peek() in ("==", "!="):
            op = self._take()[1]
            equal = _equal(value, self._unary())
            value = equal if op == "==" else not equal
        return value

    def _unary(self) -> Value:
        if self._peek() == "!":
            self._take()
            return not _truthy(self._unary())
        return self._primary()

    def _primary(self) -> Value:
        kind, text = self._take()
        if text == "(" and kind == "op":
            value = self._or()
            self._take(")")
            return value
        if kind == "str":
            return text[1:-1].replace("''", "'")
        if kind == "num":
            return float(text)
        if kind != "name":
            raise ValueError(f"Unexpected {text!r}")
        if self._peek() == "(":
            self._take()
            args: list[Value] = []
            while self._peek() != ")":
                args.append(self._or())
                if self._peek() == ",":
                    self._take()
            self._take(")")
            return _FUNCTIONS[text](*args)
        if text in ("true", "false"):
            return text == "true"
        if text == "null":
            return None
        # A name the test does not set is a typo or a new input: fail loudly.
        return self.context[text]


def _evaluate(expression: str, context: Mapping[str, Value]) -> bool:
    return _truthy(_Parser(expression, context).parse())


def _env_string(expression: str, context: Mapping[str, Value]) -> str:
    """An env value as a step sees it: the expression's result, converted to a string."""
    if not expression.strip().startswith("${{"):
        return expression
    value = _Parser(expression, context).parse()
    if isinstance(value, bool):
        return "true" if value else "false"
    if value is None:
        return ""
    if isinstance(value, float):
        return f"{value:g}"
    return value


def _deploy_job() -> dict[str, Any]:
    return yaml.safe_load(WORKFLOW.read_text())["jobs"]["deploy"]


def _context(event: str, ref: str, head: str | None = None, token: bool = True) -> dict[str, Value]:
    """head names the pull request's head repository; None when there is no pull request."""
    head_repo: dict[str | None, tuple[Value, Value]] = {
        None: (None, None),  # no pull_request in the payload
        "same": (REPOSITORY, False),
        "fork": ("someone/datahub", True),
        "deleted fork": (None, None),  # head.repo is null once the fork is deleted
        "same in a fork": (REPOSITORY, True),  # this repository is itself a GitHub fork
    }
    full_name, fork = head_repo[head]
    return {
        "github.event_name": event,
        "github.ref": ref,
        "github.repository": REPOSITORY,
        "needs.setup.outputs.frontend_change": "true",
        "needs.setup.outputs.cloudflare_token_available": "true" if token else "false",
        HEAD_REPO: full_name,
        FORK: fork,
    }


def _steps_that_run(context: Mapping[str, Value], *, without_guard: bool = False) -> set[str]:
    job = _deploy_job()
    assert _evaluate(job["if"], context), "the deploy job itself must run"
    full = dict(context)
    for name, expression in job.get("env", {}).items():
        full[f"env.{name}"] = _env_string(expression, context)
    names = set()
    for step in job["steps"]:
        condition = step.get("if")
        if condition is not None and without_guard:
            # The guard is one clause appended to the step's own condition, so dropping it
            # gives the condition as it was before. Any other use of the guard fails here.
            condition = condition.replace(GUARD, " }}")
            assert "HEAD_IN_THIS_REPO" not in condition, step["name"]
            assert "head.repo" not in condition, step["name"]
        if condition is None or _evaluate(condition, full):
            names.add(step.get("name") or step.get("uses", "?"))
    return names


PR_REF = "refs/pull/1/merge"
SAME_REPO_PR = _context("pull_request", PR_REF, head="same")


@pytest.mark.parametrize("head", ["fork", "deleted fork"])
def test_fork_pull_request_skips_exactly_the_comment_and_ab_steps(head: str) -> None:
    # Same Cloudflare token answer on both sides, so only the fork guard differs.
    same_repo = _steps_that_run(SAME_REPO_PR)
    fork = _steps_that_run(_context("pull_request", PR_REF, head=head))
    assert fork <= same_repo
    assert same_repo - fork == SKIPPED_ON_FORKS


def test_fork_pull_request_still_builds_and_checks_sourcemaps() -> None:
    # As GitHub runs it: no secrets, so setup reports no Cloudflare token and Publish skips too.
    ran = _steps_that_run(_context("pull_request", PR_REF, head="fork", token=False))
    assert {"Gradle build for frontend", "Check sourcemap sizes against Cloudflare limit"} <= ran
    assert not ran & SKIPPED_ON_FORKS
    assert not ran & {"Publish", "Record GitHub Deployment"}


@pytest.mark.parametrize("head", ["same", "same in a fork"])
def test_same_repo_pull_request_runs_the_comment_and_ab_steps(head: str) -> None:
    assert SKIPPED_ON_FORKS <= _steps_that_run(_context("pull_request", PR_REF, head=head))


def test_default_branch_push_keeps_its_boot_measurement() -> None:
    # The branch whose pushes measure the head build: master here, acryl-main in the fork repo.
    steps = {step["name"]: step for step in _deploy_job()["steps"] if "name" in step}
    match = re.search(r"refs/heads/[\w.-]+", steps["Report boot web vitals"]["if"])
    assert match is not None
    ran = _steps_that_run(_context("push", match.group(0)))
    assert SKIPPED_ON_FORKS - {"Report initial JS bundle size"} <= ran


@pytest.mark.parametrize(
    "context",
    [
        SAME_REPO_PR,
        _context("push", "refs/heads/master"),
        _context("push", "refs/heads/acryl-main"),
        _context("release", "refs/tags/v1.0.0"),
        _context("workflow_dispatch", "refs/tags/v1.0.0"),
        _context("workflow_dispatch", "refs/heads/acryl-main"),
    ],
    ids=lambda context: f"{context['github.event_name']}:{context['github.ref']}",
)
def test_guard_changes_nothing_outside_fork_pull_requests(context: Mapping[str, Value]) -> None:
    assert _steps_that_run(context) == _steps_that_run(context, without_guard=True)


def test_every_step_that_writes_a_pr_comment_skips_on_forks() -> None:
    steps = _deploy_job()["steps"]
    writers = {step["name"] for step in steps if _COMMENT_WRITERS.search(step.get("run", ""))}
    assert writers, "no comment-writing step found: update _COMMENT_WRITERS"
    assert writers <= SKIPPED_ON_FORKS


@pytest.mark.parametrize(
    ("expression", "context", "expected"),
    [
        # The old guard: boolean true is never equal to 'true' (NaN), so it held for forks.
        (f"{FORK} != 'true'", {FORK: True}, True),
        (f"!{FORK}", {FORK: True}, False),
        (f"!{FORK}", {FORK: None}, True),
        (f"{HEAD_REPO} == 'owner/datahub'", {HEAD_REPO: None}, False),
        (f"{HEAD_REPO} == 'OWNER/datahub'", {HEAD_REPO: "owner/datahub"}, True),
        ("'TRUE' == 'true'", {}, True),
        ("startsWith('refs/tags/v1', 'refs/tags/')", {}, True),
        ("hashFiles('x') != ''", {}, False),
        ("true && false || true", {}, True),
        ("!(true && false)", {}, True),
    ],
)
def test_evaluate_follows_github_expression_rules(
    expression: str, context: Mapping[str, Value], expected: bool
) -> None:
    assert _evaluate(expression, context) is expected
