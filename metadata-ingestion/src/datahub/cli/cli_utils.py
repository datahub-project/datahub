import json
import logging
import os
import time
import typing
from datetime import datetime
from functools import wraps
from typing import Any, Dict, List, Optional, Tuple, Type, TypeVar, Union

import click
import requests
from requests.sessions import Session, SessionRedirectMixin

import datahub._version as datahub_version
from datahub.cli import config_utils

# Re-exported: the helper moved to datahub.configuration.gms_url so that
# DatahubClientConfig can apply it without an import cycle; callers that
# import it from here keep working.
from datahub.configuration.gms_url import (
    _ensure_valid_gms_url_acryl_cloud as _ensure_valid_gms_url_acryl_cloud,
    fixup_gms_url as fixup_gms_url,
)
from datahub.emitter.aspect import ASPECT_MAP, TIMESERIES_ASPECT_MAP
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.request_helper import make_curl_command
from datahub.emitter.serialization_helper import post_json_transform, pre_json_transform
from datahub.ingestion.auth.env import build_auth_config_from_env
from datahub.ingestion.auth.registry import AuthConfig
from datahub.metadata.com.linkedin.pegasus2avro.mxe import (
    MetadataChangeEvent,
    MetadataChangeProposal,
)
from datahub.metadata.schema_classes import SystemMetadataClass, _Aspect
from datahub.utilities.urns.urn import Urn, guess_entity_type

log = logging.getLogger(__name__)

# TODO: Many of the methods in this file duplicate logic that already lives
# in the DataHubGraph client. We should refactor this to use the client instead.
# For the methods that aren't duplicates, that logic should be moved to the client.


def first_non_null(ls: List[Optional[str]]) -> Optional[str]:
    return next((el for el in ls if el is not None and el.strip() != ""), None)


_T = TypeVar("_T")


def get_or_else(value: Optional[_T], default: _T) -> _T:
    # Normally we'd use `value or default`. However, that runs into issues
    # when value is falsey but not None.
    return value if value is not None else default


def get_init_config_value(
    arg_value: Optional[str],
    env_var: str,
    prompt_text: str,
    default: Optional[str] = None,
    hide_input: bool = False,
) -> str:
    """Get config value from CLI arg, env var, or interactive prompt.

    Precedence: CLI arg > Environment variable > Interactive prompt

    Args:
        arg_value: Value from CLI argument (if provided)
        env_var: Environment variable name to check
        prompt_text: Text to show in interactive prompt
        default: Default value for prompt
        hide_input: Whether to hide input (for passwords)

    Returns:
        The resolved configuration value
    """
    # Priority 1: CLI argument
    if arg_value is not None:
        return arg_value

    # Priority 2: Environment variable
    env_value = os.environ.get(env_var)
    if env_value:
        return env_value

    # Priority 3: Interactive prompt (fallback)
    return click.prompt(
        text=prompt_text,
        type=str,
        default=default or "",
        hide_input=hide_input,
    )


def parse_run_restli_response(response: requests.Response) -> dict:
    response_json = response.json()
    if response.status_code != 200:
        if isinstance(response_json, dict):
            if "message" in response_json:
                click.secho("Failed to execute operation", fg="red")
                click.secho(f"{response_json['message']}", fg="red")
            else:
                click.secho(f"Failed with \n{response_json}", fg="red")
        else:
            response.raise_for_status()
        exit()

    if not isinstance(response_json, dict):
        click.echo(
            f"Received error, please check your {config_utils.resolve_profile().path}"
        )
        click.echo()
        click.echo(response_json)
        exit()

    summary = response_json.get("value")
    if not isinstance(summary, dict):
        click.echo(
            f"Received error, please check your {config_utils.resolve_profile().path}"
        )
        click.echo()
        click.echo(response_json)
        exit()

    return summary


def format_aspect_summaries(summaries: list) -> typing.List[typing.List[str]]:
    local_timezone = datetime.now().astimezone().tzinfo
    return [
        [
            row.get("urn"),
            row.get("aspectName"),
            datetime.fromtimestamp(row.get("timestamp") / 1000).strftime(
                "%Y-%m-%d %H:%M:%S"
            )
            + f" ({local_timezone})",
        ]
        for row in summaries
    ]


def post_rollback_endpoint(
    session: Session,
    gms_host: str,
    payload_obj: dict,
    path: str,
) -> typing.Tuple[typing.List[typing.List[str]], int, int, int, int, typing.List[dict]]:
    url = gms_host + path

    payload = json.dumps(payload_obj)
    response = session.post(url, payload)

    summary = parse_run_restli_response(response)
    rows = summary.get("aspectRowSummaries", [])
    entities_affected = summary.get("entitiesAffected", 0)
    aspects_reverted = summary.get("aspectsReverted", 0)
    aspects_affected = summary.get("aspectsAffected", 0)
    unsafe_entity_count = summary.get("unsafeEntitiesCount", 0)
    unsafe_entities = summary.get("unsafeEntities", [])
    rolled_back_aspects = list(
        filter(lambda row: row["runId"] == payload_obj["runId"], rows)
    )

    if len(rows) == 0:
        click.secho(f"No entities found. Payload used: {payload}", fg="yellow")

    structured_rolled_back_results = format_aspect_summaries(rolled_back_aspects)
    return (
        structured_rolled_back_results,
        entities_affected,
        aspects_reverted,
        aspects_affected,
        unsafe_entity_count,
        unsafe_entities,
    )


def get_entity(
    session: Session,
    gms_host: str,
    urn: str,
    aspect: Optional[List] = None,
    cached_session_host: Optional[Tuple[Session, str]] = None,
) -> Dict:
    if urn.startswith("urn%3A"):
        # we assume the urn is already encoded
        encoded_urn: str = urn
    elif urn.startswith("urn:"):
        encoded_urn = Urn.url_encode(urn)
    else:
        raise Exception(
            f"urn {urn} does not seem to be a valid raw (starts with urn:) or encoded urn (starts with urn%3A)"
        )

    # TODO: Replace with DataHubGraph.get_entity_raw.
    endpoint: str = f"/entitiesV2/{encoded_urn}"

    if aspect and len(aspect):
        endpoint = f"{endpoint}?aspects=List(" + ",".join(aspect) + ")"

    response = session.get(gms_host + endpoint)
    response.raise_for_status()
    return response.json()


def post_entity(
    session: Session,
    gms_host: str,
    urn: str,
    entity_type: str,
    aspect_name: str,
    aspect_value: Dict,
    cached_session_host: Optional[Tuple[Session, str]] = None,
    is_async: Optional[str] = "false",
    system_metadata: Union[None, SystemMetadataClass] = None,
) -> int:
    endpoint: str = "/aspects/?action=ingestProposal"

    proposal: Dict[str, Any] = {
        "proposal": {
            "entityType": entity_type,
            "entityUrn": urn,
            "aspectName": aspect_name,
            "changeType": "UPSERT",
            "aspect": {
                "contentType": "application/json",
                "value": json.dumps(aspect_value),
            },
        },
        "async": is_async,
    }

    if system_metadata is not None:
        proposal["proposal"]["systemMetadata"] = json.dumps(
            pre_json_transform(system_metadata.to_obj())
        )

    payload = json.dumps(proposal)
    url = gms_host + endpoint
    curl_command = make_curl_command(session, "POST", url, payload)
    log.debug(
        "Attempting to emit to DataHub GMS; using curl equivalent to:\n%s",
        curl_command,
    )
    response = session.post(url, payload)
    if not response.ok:
        try:
            log.info(response.json()["message"].strip())
        except Exception:
            log.info(f"post_entity failed: {response.text}")
    response.raise_for_status()
    return response.status_code


def _get_pydantic_class_from_aspect_name(aspect_name: str) -> Optional[Type[_Aspect]]:
    return ASPECT_MAP.get(aspect_name)


def get_latest_timeseries_aspect_values(
    session: Session,
    gms_host: str,
    entity_urn: str,
    timeseries_aspect_name: str,
    cached_session_host: Optional[Tuple[Session, str]],
) -> Dict:
    query_body = {
        "urn": entity_urn,
        "entity": guess_entity_type(entity_urn),
        "aspect": timeseries_aspect_name,
        "latestValue": True,
    }
    end_point = "/aspects?action=getTimeseriesAspectValues"
    try:
        response = session.post(url=gms_host + end_point, data=json.dumps(query_body))
        response.raise_for_status()
        return response.json()
    except Exception:
        # Ignore exceptions
        return {}


def get_aspects_for_entity(
    session: Session,
    gms_host: str,
    entity_urn: str,
    aspects: List[str],
    typed: bool = False,
    cached_session_host: Optional[Tuple[Session, str]] = None,
    details: bool = False,
) -> Dict[str, Union[dict, _Aspect]]:
    # Process non-timeseries aspects
    non_timeseries_aspects = [a for a in aspects if a not in TIMESERIES_ASPECT_MAP]
    entity_response = get_entity(
        session, gms_host, entity_urn, non_timeseries_aspects, cached_session_host
    )
    aspect_list: Dict[str, dict] = entity_response["aspects"]

    # Process timeseries aspects & append to aspect_list
    timeseries_aspects: List[str] = [a for a in aspects if a in TIMESERIES_ASPECT_MAP]
    for timeseries_aspect in timeseries_aspects:
        timeseries_response: Dict = get_latest_timeseries_aspect_values(
            session, gms_host, entity_urn, timeseries_aspect, cached_session_host
        )
        values: List[Dict] = timeseries_response.get("value", {}).get("values", [])
        if values:
            aspect_cls: Optional[Type] = _get_pydantic_class_from_aspect_name(
                timeseries_aspect
            )
            if aspect_cls is not None:
                ts_aspect = values[0]["aspect"]
                # Decode the json-encoded generic aspect value.
                ts_aspect["value"] = json.loads(ts_aspect["value"])
                aspect_list[timeseries_aspect] = ts_aspect

    aspect_map: Dict[str, Union[dict, _Aspect]] = {}
    for aspect_name, a in aspect_list.items():
        aspect_py_class: Optional[Type[Any]] = _get_pydantic_class_from_aspect_name(
            aspect_name
        )

        if details:
            aspect_dict = a
            for k in ["name", "version", "type"]:
                del aspect_dict[k]
        else:
            aspect_dict = a["value"]
        if not typed:
            aspect_map[aspect_name] = aspect_dict
        elif aspect_py_class:
            try:
                post_json_obj = post_json_transform(aspect_dict)
                aspect_map[aspect_name] = aspect_py_class.from_obj(post_json_obj)
            except Exception as e:
                log.error(f"Error on {json.dumps(aspect_dict)}", e)
        else:
            log.debug(f"Failed to find class for aspect {aspect_name}")

    if aspects:
        return {k: v for (k, v) in aspect_map.items() if k in aspects}
    else:
        return dict(aspect_map)


def make_shim_command(name: str, suggestion: str) -> click.Command:
    @click.command(
        name=name,
        context_settings=dict(
            ignore_unknown_options=True,
            allow_extra_args=True,
        ),
    )
    @click.pass_context
    def command(ctx: click.Context) -> None:
        """<disabled due to missing dependencies>"""

        click.secho(
            "This command is disabled due to missing dependencies. "
            f"Please {suggestion} to enable it.",
            fg="red",
        )
        ctx.exit(1)

    return command


def get_frontend_session_login_as(
    username: str, password: str, frontend_url: str
) -> requests.Session:
    session = requests.Session()
    headers = {
        "Content-Type": "application/json",
    }
    data = '{"username":"' + username + '", "password":"' + password + '"}'
    response = session.post(f"{frontend_url}/logIn", headers=headers, data=data)
    response.raise_for_status()
    return session


def is_same_gms_origin(configured_url: str, server: str) -> bool:
    """Whether credentials meant for ``configured_url`` may be sent to ``server``.

    Uses requests' redirect rule: the same origin, or an http->https upgrade on default
    ports, matches; any other scheme, host or port does not. The path is ignored.

    A URL without a scheme (the legacy DATAHUB_GMS_HOST-as-URL form) parses with no host,
    so two such URLs compare equal whatever their port. requests cannot connect to a
    scheme-less URL, so no request carrying the credentials is made in that case.
    """
    return not SessionRedirectMixin().should_strip_auth(
        fixup_gms_url(configured_url), fixup_gms_url(server)
    )


def resolve_env_auth_config(server: str, *, origin_guard: bool) -> Optional[AuthConfig]:
    """Resolve env-based OAuth (``DATAHUB_AUTH_TYPE``) for a client whose caller
    supplied no explicit credentials. Returns None when ``DATAHUB_AUTH_TYPE`` is
    unset. This is the single place emitter- and sink-side clients read OAuth
    credentials from the environment, so the rule is not reimplemented per layer.
    It lives here rather than in ``auth.env`` because the origin guard needs the
    URL helpers (``get_url_from_env``/``is_same_gms_origin``) that sit above the
    lower-level env parser, which would otherwise require importing up the stack.

    ``origin_guard`` decides whether the credential is restricted to the
    ``DATAHUB_GMS_URL`` origin:

    - ``False`` — trust ``server``. Its callers (the REST emitter, and through it
      the Airflow hook and lineage listener, GX, Prefect, ``DataHubGraph``) pass a
      server from code, and the minted token is audience-scoped to DataHub. They
      routinely run where ``DATAHUB_GMS_URL`` is unset or spelled differently,
      where a guard would wrongly decline.
    - ``True`` — attach the credential only when ``server`` matches
      ``DATAHUB_GMS_URL`` (via ``is_same_gms_origin``, which permits the
      benign http->https upgrade). A recipe-configured ``datahub-rest`` sink can
      point at an arbitrary host, so env OAuth must not mint tokens for a server
      the operator never set in the environment.
    """
    env_auth = build_auth_config_from_env()
    if env_auth is None or not origin_guard:
        return env_auth

    env_url = config_utils.get_url_from_env()
    if env_url is None:
        log.warning(
            "DATAHUB_AUTH_TYPE is set but DATAHUB_GMS_URL is not; not applying "
            "env OAuth to %s. Set DATAHUB_GMS_URL to inherit env auth.",
            server,
        )
        return None
    if not is_same_gms_origin(env_url, server):
        log.warning(
            "Not applying env OAuth (DATAHUB_AUTH_TYPE) to %s — it does not match "
            "the env-configured server %s.",
            server,
            env_url,
        )
        return None
    return env_auth


def guess_frontend_url_from_gms_url(gms_url: str) -> str:
    gms_url = fixup_gms_url(gms_url)
    url = gms_url
    if url.endswith("/gms"):
        url = gms_url.rstrip("/gms")
    if url.endswith("8080"):
        url = url[:-4] + "9002"
    return url


def generate_access_token(
    username: str,
    password: str,
    gms_url: str,
    token_name: Optional[str] = None,
    validity: str = "ONE_HOUR",
) -> Tuple[str, str]:
    frontend_url = guess_frontend_url_from_gms_url(gms_url)
    session = get_frontend_session_login_as(
        username=username,
        password=password,
        frontend_url=frontend_url,
    )
    now = datetime.now()
    timestamp = now.astimezone().isoformat()
    if token_name is None:
        token_name = f"cli token {timestamp}"
    json = {
        "query": """mutation createAccessToken($input: CreateAccessTokenInput!) {
            createAccessToken(input: $input) {
              accessToken
              metadata {
                id
                actorUrn
                ownerUrn
                name
                description
              }
            }
        }""",
        "variables": {
            "input": {
                "type": "PERSONAL",
                "actorUrn": f"urn:li:corpuser:{username}",
                "duration": validity,
                "name": token_name,
            }
        },
    }
    response = session.post(f"{frontend_url}/api/v2/graphql", json=json)
    response.raise_for_status()
    payload = response.json()
    errors = payload.get("errors") or []
    if errors:
        messages = "; ".join(str(error.get("message") or error) for error in errors)
        raise ValueError(f"Failed to create access token: {messages}")
    access_token = (payload.get("data", {}).get("createAccessToken", {}) or {}).get(
        "accessToken"
    )
    if not access_token:
        raise ValueError("Failed to create access token: empty response from server")
    return token_name, access_token


def ensure_has_system_metadata(
    event: Union[
        MetadataChangeProposal, MetadataChangeProposalWrapper, MetadataChangeEvent
    ],
) -> None:
    if event.systemMetadata is None:
        event.systemMetadata = SystemMetadataClass()
    metadata = event.systemMetadata
    if metadata.lastObserved == 0:
        metadata.lastObserved = int(time.time() * 1000)
    if metadata.properties is None:
        metadata.properties = {}
    props = metadata.properties
    props["clientId"] = datahub_version.__package_name__
    props["clientVersion"] = datahub_version.__version__


def enable_auto_decorators(main_group: click.Group) -> None:
    """
    Enable automatic decorators for all click commands.
    This wraps existing command callback functions to add upgrade and telemetry decorators.
    """

    def has_telemetry_decorator(func: Any) -> bool:
        # Asks the telemetry module, which marks its own wrappers.
        #
        # This replaced a heuristic that looked for "telemetry" in __module__ and
        # "with_telemetry" in __name__ along the __wrapped__ chain. It could
        # never match: with_telemetry's wrapper carries @wraps(func) and so
        # reports the *wrapped* function's identity. So every explicitly
        # decorated command got a second wrapper here and fired every
        # function-call event twice -- once with the arg_* dimensions the
        # explicit decorator captured, once with them as None, and with an
        # identical `function` on both so they could not be told apart.
        from datahub.telemetry import telemetry

        return telemetry.is_telemetry_wrapped(func)

    def wrap_command_callback(command_obj):
        """Wrap a command's callback function to add decorators"""
        if hasattr(command_obj, "callback") and command_obj.callback:
            from datahub.cli.profile_cli import announce_profile_target

            announce_profile_target(command_obj)
            original_callback = command_obj.callback

            # Import here to avoid circular imports
            from datahub.telemetry import telemetry

            decorated_callback = original_callback

            if has_telemetry_decorator(decorated_callback):
                # Nothing to add, and nothing to do: wraps() below would be
                # wraps(f)(f), setting f.__wrapped__ = f. That cycle makes
                # inspect.unwrap and inspect.signature raise "wrapper loop" on
                # exactly the commands that instrument themselves. It was
                # unreachable while the detection above never fired; making the
                # detection work is what made it live.
                return

            log.debug(
                f"Applying telemetry decorator to {original_callback.__module__}.{original_callback.__name__}"
            )
            decorated_callback = telemetry.with_telemetry()(decorated_callback)

            # Preserve the original function's metadata
            decorated_callback = wraps(original_callback)(decorated_callback)

            command_obj.callback = decorated_callback

    def wrap_group_commands(group_obj):
        """Recursively wrap all commands in a group"""
        if hasattr(group_obj, "commands"):
            for _, command_obj in group_obj.commands.items():
                if isinstance(command_obj, click.Group):
                    # Recursively wrap sub-groups
                    wrap_group_commands(command_obj)
                else:
                    # Wrap individual commands
                    wrap_command_callback(command_obj)

    wrap_group_commands(main_group)

    log.debug("Auto-decorators enabled successfully")
