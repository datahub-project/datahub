import contextlib
import contextvars
import json
import os
import re
import threading
from typing import (
    Any,
    Callable,
    Dict,
    Hashable,
    Iterator,
    List,
    Optional,
    Set,
    Tuple,
)
from urllib.parse import quote, quote_plus

from datahub.masking.constants import (
    CAPACITY_EXCEEDED_MESSAGE,
    CIRCUIT_OPEN_MESSAGE,
    REDACTED_PREFIX,
    REDACTED_SUFFIX,
    SENTINEL_MESSAGES,
)
from datahub.masking.logging_utils import get_masking_safe_logger

logger = get_masking_safe_logger(__name__)

MIN_SECRET_LENGTH = 3
MIN_FRAGMENT_LENGTH = 8
MAX_SECRET_VERSIONS = 3
LARGE_SECRET_RENDERING_COUNT = 200

_UNMASKABLE_LITERALS = frozenset({"true", "false", "yes", "no", "none", "null"})
_PERCENT_ESCAPE = re.compile(r"%[0-9A-F]{2}")

# Identifies a registry's pattern content. An int for a registry with no
# parent, a nested tuple once a scope combines with one -- so it stays
# comparable however deep the chain is.
_VersionToken = Hashable


def is_masking_enabled() -> bool:
    return os.getenv("DATAHUB_DISABLE_SECRET_MASKING", "").lower() not in (  # noqa: TID251  # not yet behind an EnvVar
        "true",
        "1",
    )


def _is_maskable_type(value: Any) -> bool:
    return bool(value) and isinstance(value, str) and len(value) >= MIN_SECRET_LENGTH


def _unprotectable_reason(value: str) -> Optional[str]:
    if value.strip().lower() in _UNMASKABLE_LITERALS:
        return "a common literal; masking it would redact ordinary log text"
    if REDACTED_PREFIX in value:
        return "shaped like a redaction marker; masking it would corrupt masked output"
    return None


_ESCAPES: Tuple[Callable[[str], str], ...] = (
    lambda text: repr(text)[1:-1],
    # The repr of a string that also holds a double quote escapes ' as \'.
    lambda text: repr(text + '"')[1:-2],
    lambda text: json.dumps(text)[1:-1],
    lambda text: json.dumps(text, ensure_ascii=False)[1:-1],
)


def _escaped_renderings(value: str) -> List[str]:
    """The value as written inside a Python repr or a JSON string, up to two
    levels deep (e.g. a list's repr inside a JSON log line)."""
    once = [escape(value) for escape in _ESCAPES]
    twice = [escape(form) for form in once for escape in _ESCAPES]
    return [form for form in dict.fromkeys(once + twice) if form != value]


def _url_encoded_renderings(value: str) -> List[str]:
    """Percent-encoded forms a secret takes inside a URL: SQLAlchemy 2.x
    userinfo encoding (`quote(safe=" +")`), strict encoding (`quote(safe="")`),
    form/query encoding (`quote_plus`) and the `: @ /`-only form of SQLAlchemy
    1.x, each with upper- and lowercase hex digits (RFC 3986 treats `%2F` and
    `%2f` as equivalent, and some encoders emit the latter). May repeat forms
    and include the value itself; callers deduplicate."""
    encoded_forms = (
        quote(value, safe=" +"),
        quote(value, safe=""),
        quote_plus(value, safe=""),
        _legacy_url_encoded(value),
    )
    return [
        variant
        for encoded in encoded_forms
        for variant in (encoded, _PERCENT_ESCAPE.sub(_lowercase_escape, encoded))
    ]


def _legacy_url_encoded(value: str) -> str:
    return value.replace(":", "%3A").replace("@", "%40").replace("/", "%2F")


def _lowercase_escape(match: "re.Match[str]") -> str:
    return match.group(0).lower()


def _line_fragments(value: str) -> List[str]:
    lines = value.splitlines()
    if lines == [value]:
        return []
    fragments = []
    for line in lines:
        fragment = line.strip()
        if (
            len(fragment) >= MIN_FRAGMENT_LENGTH
            and _unprotectable_reason(fragment) is None
        ):
            fragments.append(fragment)
    return fragments


def maskable_renderings(value: str) -> List[str]:
    """All forms of a secret worth matching: the value itself, each substantial
    line of a multi-line value, and the escaped and URL-encoded variants of each.

    Only a single-line value gets the full set of URL encodings. A URL can't
    carry a newline, so a multi-line value (a PEM key) or one of its lines is
    never embedded in one whole; they keep just the `: @ /` form, as before,
    which bounds the registry size of large keys."""
    renderings: List[str] = []

    def add(*candidates: Optional[str]) -> None:
        for rendering in candidates:
            if rendering is not None and rendering not in renderings:
                renderings.append(rendering)

    fragments = _line_fragments(value)
    if fragments:
        for text in (value, *fragments):
            add(text, *_escaped_renderings(text), _legacy_url_encoded(text))
    else:
        add(value, *_escaped_renderings(value), *_url_encoded_renderings(value))
    return renderings


def _evict_renderings(
    secrets: Dict[str, str],
    history: Dict[str, List[str]],
    evicted_values: List[str],
) -> int:
    """Remove renderings of evicted values, sparing any rendering still
    produced by a value retained under some name."""
    if not evicted_values:
        return 0
    retained: Set[str] = set()
    for values in history.values():
        for value in values:
            retained.update(maskable_renderings(value))
    removed = 0
    for value in evicted_values:
        for rendering in maskable_renderings(value):
            if rendering not in retained and rendering in secrets:
                del secrets[rendering]
                removed += 1
    return removed


def _compiles(pattern_str: str) -> bool:
    try:
        re.compile(pattern_str)
        return True
    except Exception:
        return False


def _longest_first(secrets: Dict[str, str]) -> List[Tuple[str, str]]:
    """(value, name) pairs, longest value first: two registered secrets can
    overlap, and masking the shorter first strands the longer one's tail."""
    return sorted(secrets.items(), key=lambda x: len(x[0]), reverse=True)


def _compile_masking_pattern(sorted_secrets: List[Tuple[str, str]]) -> re.Pattern:
    """The masking pattern for these (value, name) pairs, longest first.

    re.escape() ensures secrets with regex metacharacters (e.g. ".*", "a+b",
    "test|prod") are matched literally. The marker alternative comes first so
    that already-masked spans are consumed whole and never re-matched -- this
    is what makes masking idempotent even when a secret value collides with
    marker text. Only markers bearing a name the filters could have produced
    are consumed; a wildcard would let marker-shaped delimiters arriving in
    untrusted text smuggle a secret through unmasked.
    """
    names = sorted(
        {name for _, name in sorted_secrets} | {"UNKNOWN"},
        key=len,
        reverse=True,
    )
    marker_regex = (
        re.escape(REDACTED_PREFIX)
        + "(?:"
        + "|".join(re.escape(name) for name in names)
        + ")"
        + re.escape(REDACTED_SUFFIX)
    )
    return re.compile(
        "|".join(
            [
                marker_regex,
                *(re.escape(message) for message in SENTINEL_MESSAGES),
                *(re.escape(value) for value, _ in sorted_secrets),
            ]
        )
    )


class SecretRegistry:
    """Thread-safe store of secret values to mask.

    Keyed by value: re-registering a name with a new value keeps the last
    MAX_SECRET_VERSIONS values maskable, so recently rotated secrets stay
    covered while the registry stays bounded. Exceeding MAX_SECRETS total
    renderings fails closed: filters suppress all output instead of letting
    an unregistered secret through.
    """

    _instance: Optional["SecretRegistry"] = None
    _lock = threading.RLock()

    MAX_SECRETS = 10000

    def __init__(self, _parent: Optional["SecretRegistry"] = None) -> None:
        # Set only for a task-scoped registry (see task_secret_scope), and
        # READ-ONLY: this registry masks against its own secrets plus the
        # parent's, and never writes into it.
        #
        # The first version of the scope had this the other way round -- a
        # write mirror into the global. That put every task's secrets in one
        # shared place, which is precisely why the global could not then be
        # read as a floor: doing so would have shown task B everything task
        # A registered. Reading up and writing down are not interchangeable.
        self._parent = _parent
        self._secrets: Dict[str, str] = {}
        self._name_history: Dict[str, List[str]] = {}
        self._version = 0
        self._capacity_exceeded = False
        self._compile_failed = False
        self._pattern: Optional[re.Pattern] = None
        self._pattern_replacements: Dict[str, str] = {}
        self._pattern_version = -1
        # Combined-with-parent cache; see _combined_with_parent.
        self._combined: Optional[re.Pattern] = None
        self._combined_replacements: Dict[str, str] = {}
        self._combined_key: Optional[_VersionToken] = None
        self._registry_lock = threading.RLock()

    @classmethod
    def get_instance(cls) -> "SecretRegistry":
        """The registry this caller should read and write.

        A task-scoped registry when one is active on this context, otherwise
        the process-global one. See task_secret_scope for why both exist.
        """
        scoped = _active_registry.get()
        if scoped is not None:
            return scoped
        return cls.global_instance()

    @classmethod
    def global_instance(cls) -> "SecretRegistry":
        """The process-global registry, ignoring any active task scope.

        The floor every task scope masks on top of: secrets registered outside
        any scope (envelope secrets, a ConfigModel's SecretStr fields, the
        executor's own config). A task's secrets are NOT written here -- see
        task_secret_scope -- so a caller resolving to this registry from
        inside a task's raw thread masks only process-level secrets.
        """
        with cls._lock:
            if cls._instance is None:
                cls._instance = cls()
            return cls._instance

    @classmethod
    def reset_instance(cls) -> None:
        """Drop the process-global registry, and any active task scope with it.

        The scope has to go too: a scoped registry holds a reference to the
        OLD global as its parent, so leaving it active after a reset means
        masking against a registry nothing can reach any more.
        """
        with cls._lock:
            cls._instance = None
        _active_registry.set(None)

    def register_secret(self, variable_name: str, raw_value: str) -> None:
        self.register_secrets_batch({variable_name: raw_value})

    def register_secrets_batch(self, secrets: Dict[str, str]) -> None:
        if not is_masking_enabled():
            return

        accepted: Dict[str, str] = {}
        for name, value in secrets.items():
            if not _is_maskable_type(value):
                continue
            reason = _unprotectable_reason(value)
            if reason is not None:
                logger.warning(f"Secret '{name}' is {reason}; it will NOT be masked")
                continue
            accepted[name] = value

        if not accepted:
            return

        if all(self._is_current(name, value) for name, value in accepted.items()):
            return

        with self._registry_lock:
            new_secrets = self._secrets.copy()
            new_history = {
                name: list(values) for name, values in self._name_history.items()
            }

            new_values: List[Tuple[str, str]] = []
            evicted_values: List[str] = []
            for name, value in accepted.items():
                history = new_history.setdefault(name, [])
                if value in history:
                    if history[-1] != value:
                        history.remove(value)
                        history.append(value)
                    continue
                history.append(value)
                evicted_values.extend(history[:-MAX_SECRET_VERSIONS])
                del history[:-MAX_SECRET_VERSIONS]
                new_values.append((name, value))

            removed_count = _evict_renderings(new_secrets, new_history, evicted_values)
            added_count = self._add_renderings(new_secrets, new_values)

            if added_count or removed_count:
                self._secrets = new_secrets
                self._version += 1
                logger.debug(
                    f"Registered {added_count} and evicted {removed_count} "
                    f"maskable value(s) (version {self._version})"
                )
            if new_history != self._name_history:
                self._name_history = new_history

    def _is_current(self, name: str, value: str) -> bool:
        history = self._name_history.get(name)
        return history is not None and history[-1] == value and value in self._secrets

    def _add_renderings(
        self, secrets: Dict[str, str], new_values: List[Tuple[str, str]]
    ) -> int:
        added = 0
        for name, value in new_values:
            renderings = maskable_renderings(value)
            if len(renderings) >= LARGE_SECRET_RENDERING_COUNT:
                logger.warning(
                    f"Secret '{name}' is unusually large: {len(value)} characters "
                    f"producing {len(renderings)} maskable renderings "
                    f"(registry at {len(secrets)}/{self.MAX_SECRETS})"
                )
            for rendering in renderings:
                if rendering in secrets:
                    continue
                if len(secrets) >= self.MAX_SECRETS:
                    self._declare_capacity_exceeded(name)
                    return added
                secrets[rendering] = name
                added += 1
        return added

    def _declare_capacity_exceeded(self, name: str) -> None:
        if self._capacity_exceeded:
            return
        self._capacity_exceeded = True
        logger.critical(
            f"CRITICAL: Secret registry capacity ({self.MAX_SECRETS}) exceeded "
            f"while registering '{name}'. All maskable output will be suppressed "
            f"to avoid leaking unprotected secrets; reduce the number or size of "
            f"configured secrets and restart the process to recover."
        )

    def is_capacity_exceeded(self) -> bool:
        if self._capacity_exceeded:
            return True
        return self._parent is not None and self._parent.is_capacity_exceeded()

    def suppression_message(self) -> Optional[str]:
        """Non-None when masking must fail closed: the fixed message that
        replaces all output.

        A scope inherits the parent's state. The parent's secrets are half of
        what a scope masks against, so a parent that can no longer mask them
        (over capacity, or its pattern would not compile) leaves the scope
        unable to as well -- and must suppress it, not let it mask with only
        its own half.
        """
        if self._capacity_exceeded:
            return CAPACITY_EXCEEDED_MESSAGE
        if self._compile_failed:
            return CIRCUIT_OPEN_MESSAGE
        if self._parent is not None:
            return self._parent.suppression_message()
        return None

    def get_pattern_and_replacements(
        self,
    ) -> Tuple[Optional[re.Pattern], Dict[str, str]]:
        """Compiled masking pattern and rendering-to-name map, rebuilt when
        the registry has changed since the last build. (None, {}) when the
        registry is empty or the pattern is uncompilable."""
        pattern, replacements, _version = self._snapshot()
        return pattern, replacements

    def _snapshot(self) -> Tuple[Optional[re.Pattern], Dict[str, str], _VersionToken]:
        """Pattern, replacements, and a token identifying exactly this content.

        The token is read under the SAME lock that read the content, and that
        is the whole point of this method existing. The first version of the
        combined cache snapshotted `own` under the lock, released it, and only
        then read `self._version` for the cache key -- so a register() landing
        in that window got the OLD pattern stored under the NEW version's key.
        Every later call at that version hit the cache and masked without the
        secret whose registration caused the bump, until some further
        registration moved the version again. A fail-open inside the code
        added to close one.

        `self._pattern_version` is what `own` was built from, so it is the
        token; `self._version` is where the registry has got to, which is not
        the same thing the moment another thread is registering.
        """
        with self._registry_lock:
            if self._pattern_version != self._version:
                self._rebuild_pattern()
            own, replacements, own_version = (
                self._pattern,
                self._pattern_replacements,
                self._pattern_version,
            )

        if self._parent is None:
            return own, replacements, own_version
        return self._combined_with_parent(own, replacements, own_version)

    def _combined_with_parent(
        self,
        own: Optional[re.Pattern],
        replacements: Dict[str, str],
        own_version: _VersionToken,
    ) -> Tuple[Optional[re.Pattern], Dict[str, str], _VersionToken]:
        """This task's secrets plus the process-level ones.

        A task masks against what it was given AND what was registered
        before any task existed -- the envelope secrets load_config_file
        registers, a ConfigModel's own SecretStr fields, the executor's
        startup config. Without the parent those were invisible the moment a
        scope opened, which is a leak rather than an inconvenience.

        Cached on (own version, parent version) -- both taken from the
        snapshot that produced the content, never re-read afterwards; see
        _snapshot. A change on either side rebuilds, and neither is rebuilt on
        an unchanged call. Measured at 1.0-1.1x a single registry for
        realistic secret counts.
        """
        parent = self._parent
        assert parent is not None
        parent_pattern, parent_replacements, parent_version = parent._snapshot()
        key: _VersionToken = (own_version, parent_version)
        if parent_pattern is None:
            return own, replacements, key
        if own is None:
            return parent_pattern, parent_replacements, key

        with self._registry_lock:
            if self._combined_key != key:
                # Longest-first across BOTH, for the reason _rebuild_pattern
                # sorts: two registered secrets can overlap, and masking the
                # shorter first strands the longer one's tail in the output.
                merged = dict(parent_replacements)
                merged.update(replacements)
                # Built by the same routine as a single registry's pattern, so
                # it keeps the marker and sentinel alternatives: executor output
                # is masked more than once, and without them a second pass
                # re-matched inside existing markers and sentinels.
                sorted_merged = _longest_first(merged)
                try:
                    self._combined = _compile_masking_pattern(sorted_merged)
                except Exception as e:
                    # Fail closed the way _rebuild_pattern does. Masking with
                    # this scope's pattern alone would ship the parent's
                    # secrets in the clear; the flag makes suppression_message
                    # withhold the output instead.
                    self._declare_compile_failed(type(e).__name__, sorted_merged)
                    self._combined = own
                    merged = replacements
                self._combined_replacements = merged
                self._combined_key = key
            return self._combined, self._combined_replacements, key

    def _rebuild_pattern(self) -> None:
        self._pattern_version = self._version
        self._pattern = None
        self._pattern_replacements = {}
        if not self._secrets or self._compile_failed:
            return

        sorted_secrets = _longest_first(self._secrets)
        try:
            self._pattern = _compile_masking_pattern(sorted_secrets)
        except Exception as e:
            self._declare_compile_failed(type(e).__name__, sorted_secrets)
            return

        self._pattern_replacements = dict(sorted_secrets)
        if len(sorted_secrets) >= 100:
            logger.warning(
                f"Large number of secrets registered ({len(sorted_secrets)}). "
                f"This may impact masking performance."
            )
        logger.debug(
            f"Rebuilt masking pattern with {len(sorted_secrets)} secrets "
            f"(version {self._version})"
        )

    def _declare_compile_failed(
        self, exception_type: str, sorted_secrets: List[Tuple[str, str]]
    ) -> None:
        self._compile_failed = True
        offending = sorted(
            {name for value, name in sorted_secrets if not _compiles(re.escape(value))}
        )
        if offending:
            detail = f"offending secret(s): {', '.join(offending)}"
        else:
            total_length = sum(len(value) for value, _ in sorted_secrets)
            detail = (
                f"no single secret at fault; combined pattern too large "
                f"({len(sorted_secrets)} renderings, {total_length} characters)"
            )
        logger.error(
            f"Masking pattern failed to compile ({exception_type}); {detail}. "
            f"All output will be suppressed; restart the process to recover."
        )

    def get_all_secrets(self) -> Dict[str, str]:
        with self._registry_lock:
            return self._secrets.copy()

    def get_registered_secrets(self) -> Dict[str, str]:
        with self._registry_lock:
            return {name: values[-1] for name, values in self._name_history.items()}

    def get_version(self) -> int:
        with self._registry_lock:
            return self._version

    def get_count(self) -> int:
        """Renderings this registry masks against, the parent's included.

        mask_text reads zero as "nothing to mask", so a scope with no secrets
        of its own under a parent that has some must not report zero.
        """
        own = len(self._secrets)
        if self._parent is None:
            return own
        return own + self._parent.get_count()

    def clear(self) -> None:
        with self._registry_lock:
            self._secrets = {}
            self._name_history = {}
            self._capacity_exceeded = False
            self._compile_failed = False
            self._version += 1
            self._pattern = None
            self._pattern_replacements = {}
            self._pattern_version = self._version
            logger.debug("Cleared all secrets from registry")

    def has_secret(self, variable_name: str) -> bool:
        with self._registry_lock:
            return variable_name in self._name_history

    def get_secret_value(self, variable_name: str) -> Optional[str]:
        history = self._name_history.get(variable_name)
        return history[-1] if history else None


# The registry the current context should use. A ContextVar rather than a
# thread-local because it is the same mechanism asyncio uses, and because a
# new thread starting from the default is exactly the behaviour the floor
# above is written for.
_active_registry: contextvars.ContextVar[Optional["SecretRegistry"]] = (
    contextvars.ContextVar("datahub_active_secret_registry", default=None)
)


@contextlib.contextmanager
def task_secret_scope() -> Iterator["SecretRegistry"]:
    """Give this task its own view of the registry.

    The executor runs tasks in concurrent threads and registers every task's
    secrets into one process-global registry that is never cleared, so each
    task inherited every earlier task's secrets. The visible harm is a later
    task's own output being redacted against an unrelated task's password --
    and the marker names that other task's variable, which on a shared
    executor is one tenant's recipe leaking into another's output.

    Clearing between tasks is not the fix: tasks overlap, so a clear during
    one disarms masking for another running beside it. Scoping is, because
    it needs no coordination between tasks.

    A task's secrets stay in its scope and never reach the global, which is
    what lets the global be read as a floor: a scope masks against its own
    secrets PLUS the process-level ones, and never against another task's.

    Residual, measured rather than assumed: a RAW thread started inside a
    task does not inherit this ContextVar, so it masks process-level secrets
    only. asyncio.create_task and asyncio.to_thread do inherit, which covers
    what the executor actually uses for subprocess output and progress; a
    raw thread that needs the scope can carry it with
    contextvars.copy_context().
    """
    scoped = SecretRegistry(_parent=SecretRegistry.global_instance())
    token = _active_registry.set(scoped)
    try:
        yield scoped
    finally:
        _active_registry.reset(token)
