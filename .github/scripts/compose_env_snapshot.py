#!/usr/bin/env python3
"""Snapshot the resolved Docker Compose model of every DataHub stack, and diff two snapshots.

For each scenario (a set of compose files, profiles and a process env, mirroring one way the
repo starts a stack) this runs `docker compose config --format json` and keeps, per service,
the fields an env or compose edit can change. No container is started.

    compose_env_snapshot.py snapshot [--root DIR] [--only PREFIX ...] -o snap.json
    compose_env_snapshot.py diff base.json head.json [--markdown]

`snapshot` exits 1 when a scenario fails to render (its error is kept in the file).
`diff` exits 1 when the snapshots differ.

Scenarios:
  bare/<profile>    every profile, clean env
  shell/<profile>   every profile, each `${KEY...}` named in compose and env files set to a sentinel
  gradle/<key>      every quickstart_configs key, with the env and args :docker:printComposeSettings
                    prints (the plugin's environment overrides the process env)
  smoke/<profile>   quickstart_compose() in smoke-test/run-quickstart.sh
  ai/<provider>     the AI smoke leg in .github/workflows/docker-unified.yml
  zdu/<profile>     the ZDU framework's compose files and env (both topologies)
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tempfile
import traceback
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

FIELDS = ("environment", "image", "ports", "volumes", "command", "entrypoint")
# Fixed so runs on different checkouts and machines compare equal.
FIXED_ENV = {
    "DATAHUB_TOKEN_SERVICE_SIGNING_KEY": "<signing-key>",
    "DATAHUB_TOKEN_SERVICE_SALT": "<salt>",
}
# Profiles that do not render alone on master, with the error they fail with; recorded, not
# failed. A different error is still a failure.
KNOWN_BROKEN = {
    "debug-frontend": 'depends on undefined service "system-update-debug"',
    "quickstartDebugSearchSplit": "docker-compose.search-split-override.yml: no such file",
}
# Keys the shell scenario leaves alone: file-path slots, and values compose validates (ports,
# volume names, image references) where a sentinel would only make the render fail.
# DATAHUB_APP_VERSION is a container env value, not an image tag, so the shell scenario sets it.
SHELL_SKIP = re.compile(
    r"^(?!DATAHUB_APP_VERSION$)(HOME|DATAHUB_LOCAL_\w+_ENV|.*_PORT|.*_VOLUME|.*_IMAGE|.*_TAG|.*_VERSION|DATAHUB_REPO|.*_DIR|.*_PATH)$"
)
# AI smoke leg of docker-unified.yml ("Write GMS AI env file" and "Start DataHub" steps).
# Keep in sync with that workflow until its settings move into a job folder.
AI_ENV = {
    "DATAHUB_VERSION": "head",
    "DATAHUB_SEARCH_IMAGE": "opensearchproject/opensearch",
    "DATAHUB_SEARCH_TAG": "3.7.0",
    "XPACK_SECURITY_ENABLED": "plugins.security.disabled=true",
    "ELASTICSEARCH_USE_SSL": "false",
    "USE_AWS_ELASTICSEARCH": "true",
    "ELASTICSEARCH_INDEX_BUILDER_REFRESH_INTERVAL_SECONDS": "1",
    "ELASTICSEARCH_INDEX_REFRESH_INTERVAL_TIMESERIES_SECONDS": "1",
    "POLICY_CACHE_REFRESH_INTERVAL_SECONDS": "10",
    "DATAHUB_TELEMETRY_ENABLED": "false",
    "DATAHUB_ACTIONS_IMAGE": "acryldata/datahub-actions",
    "LOCAL_EMBEDDING_MODEL": "<model>",
}
AI_GMS_ENV = {
    "local": [
        "EMBEDDING_PROVIDER_TYPE=local",
        "ELASTICSEARCH_SEMANTIC_SEARCH_ENABLED=true",
        "SEARCH_SERVICE_SEMANTIC_SEARCH_ENABLED=true",
        "LOCAL_EMBEDDING_ENDPOINT=http://ollama:11434/v1/embeddings",
        "LOCAL_EMBEDDING_MODEL=<model>",
    ],
    "classical": [
        "EMBEDDING_PROVIDER_TYPE=classical",
        "CLASSICAL_EMBEDDING_ACKNOWLEDGE_LEXICAL_ONLY=true",
        "ELASTICSEARCH_SEMANTIC_SEARCH_ENABLED=true",
        "SEARCH_SERVICE_SEMANTIC_SEARCH_ENABLED=true",
    ],
}
SMOKE_PROFILES = ("quickstart-consumers",)
ZDU_PROFILES = ("debug", "debug-consumers")
_QUICKSTART_FN = re.compile(r"^quickstart_compose\(\) \{\n.*?^\}\n", re.M | re.S)

ServiceModel = dict[str, object]
ScenarioResult = dict[str, ServiceModel | str]
Snapshot = dict[str, ScenarioResult]


@dataclass
class Scenario:
    name: str
    cwd: Path
    args: list[str]
    env: dict[str, str] = field(default_factory=dict)
    # Bash run in place of `docker compose`; must end by invoking compose with "$@".
    shell: str | None = None


def base_env() -> dict[str, str]:
    env = {k: os.environ[k] for k in ("PATH", "HOME", "DOCKER_CONFIG") if k in os.environ}
    return {**env, **FIXED_ENV}


def profiles(root: Path) -> list[str]:
    text = "".join(
        p.read_text() for p in sorted((root / "docker/profiles").glob("docker-compose*.yml"))
    )
    return sorted(set(re.findall(r"^\s+- ((?:quickstart|debug)[a-z0-9-]*)\s*$", text, re.M)))


def shell_keys(root: Path) -> list[str]:
    files = list((root / "docker/profiles").glob("docker-compose*.yml"))
    files += [p for p in root.glob("docker/**/*.env")] + [p for p in root.glob("env/**/*.env")]
    names = set()
    for path in files:
        if path.is_file():
            names.update(re.findall(r"\$\{([A-Za-z_][A-Za-z0-9_]*)", path.read_text()))
    return sorted(n for n in names if not SHELL_SKIP.match(n) and n not in FIXED_ENV)


def gradle_scenarios(root: Path) -> list[Scenario]:
    env = {
        **base_env(),
        "DATAHUB_VERSION": "head",
        "DATAHUB_APP_VERSION": "head",
    }
    # What Gradle itself needs (JDK, Gradle home, the CI Maven mirror); none reach a container.
    env.update(
        {k: v for k, v in os.environ.items() if k.startswith(("JAVA_", "GRADLE_", "DATAHUB_CI_"))}
    )
    result = subprocess.run(
        ["./gradlew", "-q", ":docker:printComposeSettings"],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
    )
    # The versioning script prints to stdout even with -q; the JSON starts at the first "{".
    start = result.stdout.find("\n{")
    if result.returncode != 0 or start < 0:
        return [
            Scenario(
                "gradle/<all>",
                root,
                [],
                {"GRADLE_ERROR": result.stderr[-2000:]},
                shell='printf "%s\\n" "$GRADLE_ERROR" >&2; exit 1',
            )
        ]
    settings = json.loads(result.stdout[start:])
    scenarios = []
    for key, s in sorted(settings.items()):
        args = ["-p", s["projectName"]]
        args += [a for f in s["composeFiles"] for a in ("-f", f)]
        args += s["composeAdditionalArgs"]
        scenarios.append(
            Scenario(
                f"gradle/{key}", root / s["workingDir"], args, {**base_env(), **s["environment"]}
            )
        )
    return scenarios


def smoke_scenarios(root: Path) -> list[Scenario]:
    smoke = root / "smoke-test"
    script = (smoke / "run-quickstart.sh").read_text()
    function = _QUICKSTART_FN.search(script)
    # The `export` lines and the `VAR="${VAR:=default}"` lines above the function.
    exports = "\n".join(
        line
        for line in script.splitlines()
        if line.startswith("export ") or re.match(r'^[A-Z_]+="\$\{[A-Z_]+:=', line)
    )
    if function is None:
        body = "echo 'quickstart_compose() not found in run-quickstart.sh' >&2; exit 1"
    else:
        # quickstart_compose() calls `docker compose ... "$@"`; the caller passes `config ...`.
        body = "\n".join([f'DIR="{smoke}"', exports, function[0], 'quickstart_compose "$@"'])
    env = {**base_env(), "DATAHUB_VERSION": "head"}
    return [
        Scenario(f"smoke/{p}", smoke, [], {**env, "PROFILE_NAME": p}, shell=body)
        for p in SMOKE_PROFILES
    ]


def ai_scenarios(root: Path, tmp: Path) -> list[Scenario]:
    scenarios = []
    for provider, lines in AI_GMS_ENV.items():
        gms_env = tmp / f"ai-gms-{provider}.env"
        gms_env.write_text("\n".join(lines) + "\n")
        args = [
            "-p",
            "datahub",
            "--project-directory",
            "docker/profiles",
            "--profile",
            "quickstart-consumers",
        ]
        if provider == "local":
            args += ["--profile", "quickstart-ai"]
        env = {
            **base_env(),
            **AI_ENV,
            "DATAHUB_LOCAL_ACTIONS_ENV": str(
                root / "smoke-test/test_resources/actions/actions.env"
            ),
            "DATAHUB_LOCAL_COMMON_ENV": str(gms_env),
        }
        scenarios.append(Scenario(f"ai/{provider}", root, args, env))
    return scenarios


def zdu_scenarios(root: Path) -> list[Scenario]:
    # .github/workflows/zdu-e2e-daily.yml; per-phase image tags the framework sets are left out.
    env = {**base_env(), "DATAHUB_VERSION": "quickstart"}
    # The framework's runner selects the job folder; older trees used the ad-hoc zdu-test.env.
    job_dir = root / "smoke-test/env/zdu"
    if job_dir.is_dir():
        env["DATAHUB_ENV_JOB_DIR"] = str(job_dir.resolve())
    else:
        env["DATAHUB_LOCAL_COMMON_ENV"] = "zdu-test.env"
    files = ["-f", "docker-compose.yml", "-f", "docker-compose.zdu-test-override.yml"]
    return [
        Scenario(f"zdu/{p}", root / "docker/profiles", files + ["--profile", p], env)
        for p in ZDU_PROFILES
    ]


def scenarios(root: Path, tmp: Path, only: list[str]) -> list[Scenario]:
    def wanted(prefix: str) -> bool:
        return not only or any(o == prefix or o.startswith(prefix + "/") for o in only)

    project = ["--project-directory", "docker/profiles"]
    result: list[Scenario] = []
    if wanted("bare"):
        result += [
            Scenario(f"bare/{p}", root, project + ["--profile", p], base_env())
            for p in profiles(root)
        ]
    if wanted("shell"):
        # A path-shaped sentinel stays valid where compose parses the value (volume specs).
        sentinels = {k: f"/shell/{k}" for k in shell_keys(root)}
        result += [
            Scenario(f"shell/{p}", root, project + ["--profile", p], {**base_env(), **sentinels})
            for p in profiles(root)
        ]
    if wanted("smoke"):
        result += smoke_scenarios(root)
    if wanted("ai"):
        result += ai_scenarios(root, tmp)
    if wanted("zdu"):
        result += zdu_scenarios(root)
    if wanted("gradle"):
        result += gradle_scenarios(root)
    return [
        s
        for s in result
        if not only or any(s.name == o or s.name.startswith(o + "/") for o in only)
    ]


def normalise(value: object, root: str, home: str) -> object:
    if isinstance(value, str):
        return (
            value.replace(root, "$ROOT").replace(home, "$HOME")
            if home
            else value.replace(root, "$ROOT")
        )
    if isinstance(value, list):
        return [normalise(v, root, home) for v in value]
    if isinstance(value, dict):
        return {k: normalise(v, root, home) for k, v in value.items()}
    return value


def render(scenario: Scenario, root: Path) -> ScenarioResult:
    config = ["config", "--format", "json"]
    if scenario.shell is not None:
        cmd = [
            "bash",
            "-c",
            "set -euo pipefail\n" + scenario.shell,
            "snapshot",
            *scenario.args,
            *config,
        ]
    else:
        cmd = ["docker", "compose", *scenario.args, *config]
    proc = subprocess.run(cmd, cwd=scenario.cwd, env=scenario.env, capture_output=True, text=True)
    if proc.returncode != 0:
        error = normalise(proc.stderr.strip()[-2000:], str(root), scenario.env.get("HOME", ""))
        assert isinstance(error, str)
        return {"error": error}
    services = json.loads(proc.stdout)["services"]
    model = {
        name: {f: service[f] for f in FIELDS if service.get(f) is not None}
        for name, service in services.items()
    }
    result = normalise(model, str(root), scenario.env.get("HOME", ""))
    assert isinstance(result, dict)
    return result


def snapshot(root: Path, only: list[str]) -> Snapshot:
    with tempfile.TemporaryDirectory() as tmp:
        todo = scenarios(root, Path(tmp), only)
        with ThreadPoolExecutor(max_workers=os.cpu_count() or 4) as pool:
            results = list(pool.map(lambda s: render(s, root), todo))
    return {s.name: r for s, r in zip(todo, results, strict=False)}


def flatten(snap: Snapshot) -> dict[str, str]:
    """One line per leaf value: `scenario | service | field[.key]` -> JSON value."""
    flat: dict[str, str] = {}
    for scenario, services in snap.items():
        if "error" in services:
            flat[f"{scenario} | <render error>"] = "failed"
            continue
        for service, model in services.items():
            assert isinstance(model, dict)
            for name, value in model.items():
                if name == "environment" and isinstance(value, dict):
                    for key, v in value.items():
                        flat[f"{scenario} | {service} | environment.{key}"] = json.dumps(v)
                else:
                    flat[f"{scenario} | {service} | {name}"] = json.dumps(value, sort_keys=True)
    return flat


@dataclass
class Change:
    path: str
    base: str | None
    head: str | None


def diff(base: Snapshot, head: Snapshot) -> list[Change]:
    a, b = flatten(base), flatten(head)
    return [
        Change(p, a.get(p), b.get(p)) for p in sorted(a.keys() | b.keys()) if a.get(p) != b.get(p)
    ]


def _md_value(value: str | None) -> str:
    if value is None:
        return "_absent_"
    return "`" + value[:200].replace("|", "\\|").replace("`", "'") + "`"


def unexpected_failures(result: Snapshot) -> list[str]:
    """Prints every render failure; returns those not in KNOWN_BROKEN with their recorded error."""
    failed = [name for name, r in result.items() if "error" in r]
    unexpected = []
    for name in failed:
        expected = KNOWN_BROKEN.get(name.split("/", 1)[1])
        known = expected is not None and expected in result[name]["error"]
        if not known:
            unexpected.append(name)
        print(
            f"{'KNOWN BROKEN' if known else 'FAILED'} {name}: {result[name]['error']}",
            file=sys.stderr,
        )
    print(
        f"{len(result)} scenarios, {len(failed)} failed to render ({len(unexpected)} unexpected)",
        file=sys.stderr,
    )
    return unexpected


def format_changes(changes: list[Change], markdown: bool, limit: int = 500) -> str:
    if not changes:
        return "No differences in the rendered compose model.\n"
    lines = [f"{len(changes)} differences in the rendered compose model."]
    if markdown:
        lines += [
            "",
            "| Scenario | Service | Field | Base | Head |",
            "| --- | --- | --- | --- | --- |",
        ]
        for c in changes[:limit]:
            cells = (c.path.split(" | ") + ["", ""])[:3] + [_md_value(c.base), _md_value(c.head)]
            lines.append("| " + " | ".join(cells) + " |")
    else:
        lines += [
            f"{c.path}: {c.base or '<absent>'} -> {c.head or '<absent>'}" for c in changes[:limit]
        ]
    if len(changes) > limit:
        lines.append(f"... {len(changes) - limit} more")
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="command", required=True)
    snap = sub.add_parser("snapshot")
    snap.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[2])
    snap.add_argument(
        "--only",
        nargs="*",
        default=[],
        help="scenario names or prefixes, e.g. bare gradle/quickstart",
    )
    snap.add_argument("-o", "--output", type=Path, required=True)
    dif = sub.add_parser("diff")
    dif.add_argument("base", type=Path)
    dif.add_argument("head", type=Path)
    dif.add_argument("--markdown", action="store_true")
    args = parser.parse_args(argv)

    if args.command == "diff":
        changes = diff(json.loads(args.base.read_text()), json.loads(args.head.read_text()))
        sys.stdout.write(format_changes(changes, args.markdown))
        return 1 if changes else 0

    root = args.root.resolve()
    result = snapshot(root, args.only)
    args.output.write_text(json.dumps(result, indent=1, sort_keys=True) + "\n")
    return 1 if unexpected_failures(result) else 0


if __name__ == "__main__":
    # Exit 1 means "snapshots differ" or "a stack failed to render"; any crash exits 2 (as
    # argparse errors do) so CI can tell a tool error from a difference.
    try:
        sys.exit(main())
    except Exception:
        traceback.print_exc()
        sys.exit(2)
