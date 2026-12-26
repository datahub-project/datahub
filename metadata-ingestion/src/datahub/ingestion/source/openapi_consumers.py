"""Links an application to the APIs its source code calls."""

import logging
import os
import pathlib
import re
import tempfile
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, Iterator, List, NamedTuple, Optional, Set, Tuple
from urllib.parse import urlparse

import yaml
from pydantic import Field, model_validator

from datahub.api.entities.agent.api import Api
from datahub.configuration.common import AllowDenyPattern, ConfigModel
from datahub.configuration.git import GitInfo
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.common import PipelineContext
from datahub.ingestion.api.decorators import (
    SupportStatus,
    capability,
    config_class,
    platform_name,
    support_status,
)
from datahub.ingestion.api.source import Source, SourceCapability, SourceReport
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.openapi_parser import (
    check_sw_version,
    get_swag_json,
    get_url_basepath,
)
from datahub.metadata.schema_classes import (
    ApplicationLineageClass,
    ApplicationPropertiesClass,
    EdgeClass,
)
from datahub.metadata.urns import ApiUrn, ApplicationUrn
from datahub.utilities.lossy_collections import LossyList

logger = logging.getLogger(__name__)

HTTP_METHODS = ("GET", "POST", "PUT", "PATCH", "DELETE", "HEAD")
_VERBS = "|".join(HTTP_METHODS)

# Comments and string literals, in one pass so that "https://" is not read as a
# comment and a commented-out call is not read as a literal. Every repetition is
# bounded, which keeps matching linear on minified or adversarial files.
_TOKEN = re.compile(
    r"""//[^\n]*
    |/\*.*?(?:\*/|\Z)
    |"(?P<double>(?:\\\((?:[^()\n]|\([^()\n]{0,200}\)){0,200}\)|\\[^(\n]|[^"\\\n]){0,500})"
    |`(?P<backtick>[^`]{0,500})`
    |'(?P<single>(?:\\.|[^'\\\n]){0,500})'""",
    re.DOTALL | re.VERBOSE,
)
_CONSTANT = re.compile(
    r"\b(?:val|let|const|var|String)[ \t]{1,9}(\w{1,99})[ \t]{0,9}(?::[ \t]{0,9}\w{1,99}[ \t]{0,9})?"
    r"=[ \t]{0,9}[\"'`]([\w./-]{1,99})[\"'`]"
)
# ${a.b(c)} and $a (Kotlin, JS, Dart), \(a.b(c)) (Swift)
_INTERPOLATION = re.compile(
    r"\$\{[^{}]*(?:\{[^{}]*\}[^{}]*)*\}|\$\w+|\\\((?:[^()]|\([^()]*\))*\)"
)
# @GET("/x"), client.get<T>("/x"), @GetMapping(value = "/x")
_METHOD_BEFORE = re.compile(
    rf"(?:[@.]|\b)({_VERBS})(?:Mapping)?(?:<[^()]{{0,99}}>)?\(\s*(?:\w+\s*=\s*)?$",
    re.IGNORECASE,
)
# request(url, "GET"), { method: "POST" }, method: .post
_METHOD_AFTER = re.compile(
    rf"[\"'`]({_VERBS})[\"'`]|\bmethod\s*[:=]\s*\.((?i:{_VERBS}))\b"
)
_METHOD_WINDOW = 200


class ConsumedApiConfig(ConfigModel):
    name: str = Field(
        description="Service id of the API entities, i.e. `<name>` in "
        "`urn:li:api:<name>/<METHOD>/<path>`."
    )
    spec: str = Field(
        description="OpenAPI (v2 or v3) specification of the service: a local path or "
        "an `http(s)://` URL. JSON or YAML."
    )


class OpenApiConsumersConfig(ConfigModel):
    application: str = Field(
        description="Id of the application the source code belongs to, i.e. `<id>` in "
        "`urn:li:application:<id>`."
    )
    application_name: Optional[str] = Field(
        default=None,
        description="Display name of the application. When set, the application's "
        "properties are written, replacing an existing name and description. Leave "
        "unset if the application is managed elsewhere.",
    )
    path: Optional[pathlib.Path] = Field(
        default=None,
        description="Local directory with the source code. With `git_info`, a "
        "directory relative to the root of the repository.",
    )
    git_info: Optional[GitInfo] = Field(
        default=None,
        description="Repository to clone and scan. Needs read access only.",
    )
    apis: List[ConsumedApiConfig] = Field(
        min_length=1,
        description="Services whose APIs are looked for. List all of them in one "
        "recipe: a run replaces the lineage of the application.",
    )
    file_extensions: List[str] = Field(
        default=[".java", ".js", ".jsx", ".kt", ".swift", ".ts", ".tsx"],
        description="Extensions of the files to scan. String literals must be "
        "delimited by double quotes, single quotes or backticks, and comments by "
        "`//` or `/* */`.",
    )
    file_pattern: AllowDenyPattern = Field(
        default=AllowDenyPattern(
            deny=[
                r"(.*/)?(node_modules|build|dist|Pods|\.[^/]+)/.*",
                r"(.*/)?(__tests__|__mocks__|tests?|androidTest|mocks?)/.*",
                r".*(\.(test|spec|stories|d)\.\w+|Tests?\.\w+)$",
            ]
        ),
        description="Regex patterns on file paths relative to the scanned directory. "
        "Tests and build output are denied by default. Allow only the networking code "
        "if the paths of the API are also used as routes of the application.",
    )
    max_file_size_bytes: int = Field(
        default=1_000_000, gt=0, description="Larger files are skipped."
    )

    @model_validator(mode="after")
    def _path_or_git_info(self) -> "OpenApiConsumersConfig":
        if self.path is None and self.git_info is None:
            raise ValueError("Set path, git_info, or both")
        return self


@dataclass
class OpenApiConsumersReport(SourceReport):
    files_scanned: int = 0
    files_too_large: LossyList[str] = field(default_factory=LossyList)
    apis_known: int = 0
    apis_consumed: int = 0
    calls_found: int = 0
    calls_with_unknown_method: LossyList[str] = field(default_factory=LossyList)


class Literal(NamedTuple):
    value: str
    start: int
    end: int


class Endpoint(NamedTuple):
    service: str
    path: str


def _normalize(path: str) -> str:
    return re.sub(r"\{[^{}]*\}", "{}", path).rstrip("/")


def _literals(code: str) -> Iterator[Literal]:
    for token in _TOKEN.finditer(code):
        if token.lastgroup:
            yield Literal(token[token.lastgroup], token.start(), token.end())


class ApiCatalog:
    """The operations of the configured services, looked up by path."""

    def __init__(self) -> None:
        self.methods: Dict[Endpoint, Set[str]] = {}
        self._by_path: Dict[str, Set[Endpoint]] = defaultdict(set)

    def add_spec(self, service: str, spec: Dict[str, Any]) -> None:
        check_sw_version(spec)
        base = urlparse(get_url_basepath(spec)).path.rstrip("/")
        for path, item in spec["paths"].items():
            if not isinstance(item, dict):
                continue
            methods = {str(m).upper() for m in item} & set(HTTP_METHODS)
            normalized = _normalize(path)
            # A path of parameters only, or "/", matches any literal.
            if not methods or not re.search(r"\w", normalized):
                continue
            endpoint = Endpoint(service, path)
            self.methods[endpoint] = methods
            keys = {normalized, _normalize(base + path)}
            # Clients often keep the first segment ("/api") in their base URL.
            shorter = "/" + normalized.lstrip("/").partition("/")[2]
            if len(re.findall(r"\w+", shorter)) > 1:
                keys.add(shorter)
            for key in keys:
                self._by_path[key].add(endpoint)

    def find(self, path: str) -> Optional[Endpoint]:
        # "/orders{}" is a path with a query string built by the code.
        for candidate in (path, re.sub(r"(?<=[^/]){}$", "", path)):
            endpoints = self._by_path.get(candidate, set())
            if len(endpoints) == 1:
                return next(iter(endpoints))
            exact = {e for e in endpoints if _normalize(e.path) == candidate}
            if len(exact) == 1:
                return next(iter(exact))
        return None


def _path_of(literal: str, constants: Dict[str, Set[str]]) -> Optional[str]:
    """`"${BASE}/$V1/orders/${order.id}?a=b"` -> `/v1/orders/{}`"""

    def fill(match: "re.Match[str]") -> str:
        name = re.fullmatch(r"\W*(?:\w+\.)*(\w+)\W*", match[0])
        values = constants.get(name[1], set()) if name else set()
        return next(iter(values)) if len(values) == 1 else "{}"

    if "/" not in literal:
        return None
    path = _INTERPOLATION.sub(fill, literal)
    path = re.sub(r"^https?://[^/]*", "", path).partition("?")[0].strip()
    path = _normalize("/" + path.lstrip("/"))
    # What is left of an unresolved base URL.
    while path.startswith("/{}/"):
        path = path[len("/{}") :]
    return path


def _method_of(code: str, literal: Literal, next_start: int) -> Optional[str]:
    before = _METHOD_BEFORE.search(
        code[max(0, literal.start - _METHOD_WINDOW) : literal.start]
    )
    if before:
        return before[1].upper()
    after = _METHOD_AFTER.search(
        code[literal.end : min(literal.end + _METHOD_WINDOW, next_start)]
    )
    return (after[1] or after[2]).upper() if after else None


def find_calls(
    code: str, catalog: ApiCatalog, constants: Dict[str, Set[str]]
) -> Iterator[Tuple[Endpoint, Optional[str], int]]:
    """Yield (endpoint, method, line) per literal that is a path in the catalog.

    The method is None if the path has several and the code does not say which.
    """
    matches = []
    for literal in _literals(code):
        path = _path_of(literal.value, constants)
        endpoint = catalog.find(path) if path else None
        if endpoint:
            matches.append((endpoint, literal))
    for i, (endpoint, literal) in enumerate(matches):
        next_start = matches[i + 1][1].start if i + 1 < len(matches) else len(code)
        known = catalog.methods[endpoint]
        method = (
            next(iter(known))
            if len(known) == 1
            else _method_of(code, literal, next_start)
        )
        yield (
            endpoint,
            method if method in known else None,
            code.count("\n", 0, literal.start) + 1,
        )


@platform_name("OpenAPI", id="openapi")
@config_class(OpenApiConsumersConfig)
@support_status(SupportStatus.ALPHA)
@capability(
    SourceCapability.LINEAGE_COARSE,
    "Application to API lineage, from API paths found in the source code",
)
class OpenApiConsumersSource(Source):
    """
    Scans the source code of an application for the paths of known APIs, and emits
    `applicationLineage` from the application to the APIs it consumes.
    """

    def __init__(self, config: OpenApiConsumersConfig, ctx: PipelineContext):
        super().__init__(ctx)
        self.config = config
        self.report = OpenApiConsumersReport()

    @classmethod
    def create(
        cls, config_dict: Dict[str, Any], ctx: PipelineContext
    ) -> "OpenApiConsumersSource":
        return cls(OpenApiConsumersConfig.model_validate(config_dict), ctx)

    def get_report(self) -> OpenApiConsumersReport:
        return self.report

    def get_workunits_internal(self) -> Iterable[MetadataWorkUnit]:
        # Lineage is written as a whole, so nothing is emitted from partial input:
        # it would remove edges that are still valid.
        catalog = self._load_catalog()
        if catalog is None:
            return
        with tempfile.TemporaryDirectory() as tmp_dir:
            root = self._checkout(tmp_dir)
            if root is None:
                return
            calls = self._scan(root, catalog)
        if not calls:
            self.report.warning(
                title="No API Calls Found",
                message="No path of the configured APIs was found in the source code. "
                "Existing lineage is left as is.",
                context=self.config.application,
            )
            return

        urn = str(ApplicationUrn(self.config.application))
        if self.config.application_name:
            yield MetadataChangeProposalWrapper(
                entityUrn=urn,
                aspect=ApplicationPropertiesClass(name=self.config.application_name),
            ).as_workunit()
        yield MetadataChangeProposalWrapper(
            entityUrn=urn,
            aspect=ApplicationLineageClass(
                inputEdges=[
                    EdgeClass(
                        destinationUrn=api_urn, properties={"location": locations[0]}
                    )
                    for api_urn, locations in sorted(calls.items())
                ]
            ),
        ).as_workunit()

    def _load_catalog(self) -> Optional[ApiCatalog]:
        catalog = ApiCatalog()
        for api in self.config.apis:
            try:
                if api.spec.startswith(("http://", "https://")):
                    spec = get_swag_json(api.spec)
                else:
                    # YAML is a superset of JSON.
                    spec = yaml.safe_load(pathlib.Path(api.spec).read_text("utf-8"))
                catalog.add_spec(api.name, spec)
            except Exception as e:
                self.report.failure(
                    title="Failed to Load OpenAPI Spec",
                    message="Unable to read or interpret the OpenAPI specification.",
                    context=api.name,
                    exc=e,
                )
                return None
        self.report.apis_known = sum(map(len, catalog.methods.values()))
        return catalog

    def _checkout(self, tmp_dir: str) -> Optional[pathlib.Path]:
        root = self.config.path or pathlib.Path()
        if self.config.git_info:
            try:
                checkout = self.config.git_info.clone(tmp_path=tmp_dir).resolve()
            except Exception as e:
                self.report.failure(
                    title="Failed to Clone Repository",
                    message="Unable to clone the repository in git_info.",
                    context=self.config.application,
                    exc=e,
                )
                return None
            root = (checkout / root).resolve()
            if not root.is_relative_to(checkout):
                root = checkout / "path-outside-of-the-repository"
        if not root.is_dir():
            self.report.failure(
                title="Source Code Not Found",
                message="The configured path is not a directory.",
                context=str(self.config.path),
            )
            return None
        return root

    def _files(self, root: pathlib.Path) -> Iterator[Tuple[str, pathlib.Path]]:
        for directory, subdirectories, names in os.walk(root):
            relative = pathlib.Path(directory).relative_to(root)
            # Prune, so that node_modules is not walked.
            subdirectories[:] = sorted(
                d
                for d in subdirectories
                if not self.config.file_pattern.denied(f"{(relative / d).as_posix()}/")
            )
            for name in sorted(names):
                path = pathlib.Path(directory, name)
                key = (relative / name).as_posix()
                if (
                    path.suffix not in self.config.file_extensions
                    # A link can point outside of the repository.
                    or path.is_symlink()
                    or not self.config.file_pattern.allowed(key)
                ):
                    continue
                if path.stat().st_size > self.config.max_file_size_bytes:
                    self.report.files_too_large.append(key)
                    continue
                yield key, path

    def _scan(self, root: pathlib.Path, catalog: ApiCatalog) -> Dict[str, List[str]]:
        constants: Dict[str, Set[str]] = defaultdict(set)
        for _, path in self._files(root):
            for name, value in _CONSTANT.findall(path.read_text("utf-8", "ignore")):
                constants[name].add(value)

        # Files are read again rather than kept, as a repository may not fit in memory.
        self.report.files_too_large = LossyList()
        calls: Dict[str, List[str]] = defaultdict(list)
        for key, path in self._files(root):
            self.report.files_scanned += 1
            code = path.read_text("utf-8", "ignore")
            for endpoint, method, line in find_calls(code, catalog, constants):
                location = f"{key}:{line}"
                self.report.calls_found += 1
                if method is None:
                    self.report.calls_with_unknown_method.append(
                        f"{endpoint.path} at {location}"
                    )
                    continue
                api_id = Api.rest_id(endpoint.service, method, endpoint.path)
                calls[str(ApiUrn(api_id))].append(location)
        self.report.apis_consumed = len(calls)
        return calls
