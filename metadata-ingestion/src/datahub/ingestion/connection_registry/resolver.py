"""Resolve the platform instance of a connection from the registry snapshot.

Consumers walk a two-rung ladder: their own instance config first, then the registry.
The registry is only consulted for connections the consumer configured nothing for, so
the URN it replaces is the instance-less one. A configured instance that disagrees with
the registry is reported as drift and changes nothing, unless the operator opted in.
"""

import logging
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    AbstractSet,
    Dict,
    FrozenSet,
    List,
    Optional,
    Sequence,
    Set,
    Tuple,
    TypeVar,
    Union,
)

from datahub.configuration.source_common import is_env_name
from datahub.ingestion.api.report import Report
from datahub.ingestion.connection_registry.address_grammar import SPACE, ascii_lower
from datahub.ingestion.connection_registry.config import (
    PlatformInstanceRegistryConsumerConfigMixin,
)
from datahub.ingestion.connection_registry.namespace import (
    NORMALIZER_VERSION,
    ConnectionKey,
    is_keyed_platform,
    make_connection_key,
)
from datahub.utilities.lossy_collections import LossyList, LossySet

if TYPE_CHECKING:
    from datahub.ingestion.api.source import SourceReport
    from datahub.ingestion.graph.client import (
        DataHubGraph,
        PlatformInstanceSnapshot,
    )

logger = logging.getLogger(__name__)

_Env = TypeVar("_Env", str, Optional[str])


# Platforms a consumer of database servers only (Tableau, LookML) never looks up. It
# passes them to for_consumer, so a registry holding only these does not make it run
# the queries resolution needs. A list to leave out, not to keep: a database platform
# missing from a list to keep would silently never resolve.
NOT_DATABASE_SERVERS: FrozenSet[str] = frozenset(
    {"kafka", "glue", "s3", "gcs", "abs", "hdfs"}
)


@dataclass(frozen=True)
class RegistryEntry:
    instance: Optional[str]
    env: Optional[str]
    # Set when recipes disagree on this claim's instance but it still resolves: the
    # server's words for who uses which instance, reported as they are.
    disputed: Optional[str] = None


@dataclass(frozen=True)
class Resolution:
    """The outcome of a lookup. ``resolved`` with ``instance=None`` is a hit: the
    connection is claimed with no instance, so the URN carries none."""

    resolved: bool
    instance: Optional[str] = None
    env: Optional[str] = None
    from_registry: bool = False
    # Set when the claim resolved although recipes disagree on its instance: the
    # tables of the disagreeing recipes may resolve to this instance by mistake.
    disputed: Optional[str] = None

    def env_or(self, env: _Env, env_is_default: bool) -> Union[_Env, str]:
        """The env to build the URN with. Every consumer takes the claim's env through
        here: it replaces the consumer's only when the instance came from a claim and
        the consumer's env came from a default, so a job that sets DEV on purpose
        keeps DEV. A claimed env that is not an env name, even upper-cased, is
        ignored, as in the Java resolver."""
        if self.from_registry and env_is_default and self.env:
            claimed = self.env.strip(SPACE).upper()
            if is_env_name(claimed):
                return claimed
        return env


UNRESOLVED = Resolution(resolved=False)


@dataclass
class PlatformInstanceRegistryReport(Report):
    snapshot_loaded: bool = False
    snapshot_entries: int = 0
    snapshot_error: Optional[str] = None
    # False when this token may not read every claim: claims it cannot read are left
    # out of the snapshot, and their connections do not resolve.
    snapshot_complete: bool = True
    # Set when the server builds connection keys differently from this client. Keys
    # the two disagree on do not resolve, and nothing else says why.
    normalizer_version_mismatch: Optional[str] = None
    # Claims whose producer built the key with another normalizer version. A rule that
    # changed in between makes this client hash a different key for the same server,
    # and the lookup misses with nothing else to say why.
    claims_from_other_normalizer: int = 0
    resolved_from_registry: int = 0
    unresolved: int = 0
    # Connections that resolved to no claim, named by the caller's own label: the
    # address itself is never reported, since it was read from text that can carry
    # credentials.
    unresolved_connections: LossySet[str] = field(default_factory=LossySet)
    # Connections whose claim does not resolve because recipes disagree on its
    # instance, with who uses which. Counted apart from unresolved: the cause is known
    # and the platform instances guide says how to fix it.
    conflicted: int = 0
    conflicted_connections: LossySet[str] = field(default_factory=LossySet)
    # Connections that resolved through a claim recipes disagree on. It keeps the
    # instance it resolved to before they disagreed, so working lineage stays; the
    # other recipes' tables may resolve to it by mistake.
    resolved_disputed: int = 0
    disputed_connections: LossySet[str] = field(default_factory=LossySet)
    drift: LossyList[str] = field(default_factory=LossyList)
    # Connections the recipe maps itself whose server could not be read, so they were
    # not compared with the registry. The recipe's mapping is used as it is.
    not_checked: LossySet[str] = field(default_factory=LossySet)


class PlatformInstanceResolver:
    """Looks connections up in a snapshot loaded once, in memory.

    Every failure fails open: a resolver that could not load its snapshot resolves
    nothing, and the consumer emits exactly what it emits today.
    """

    def __init__(
        self,
        entries: Dict[Tuple[str, str], RegistryEntry],
        report: PlatformInstanceRegistryReport,
        registry_overrides_config: bool = False,
        source_report: Optional["SourceReport"] = None,
        conflicted: Optional[Dict[Tuple[str, str], str]] = None,
    ) -> None:
        self._entries = entries
        # (platform, key) -> who uses which instance, for claims recipes disagree on.
        self._conflicted = conflicted or {}
        self.report = report
        self.registry_overrides_config = registry_overrides_config
        # Where drift is raised as a warning, so it shows with the run's other
        # warnings rather than only in the registry counters.
        self.source_report = source_report
        # Drift is reported once per server, whichever consumer path saw it first.
        self._warned_drift: Set[Tuple[str, str, Optional[str]]] = set()
        # So are servers that do not resolve because their recipes disagree.
        self._warned_conflicts: Set[str] = set()
        self._noted_disputes: Set[str] = set()

    @classmethod
    def empty(
        cls, report: Optional[PlatformInstanceRegistryReport] = None
    ) -> "PlatformInstanceResolver":
        return cls({}, report or PlatformInstanceRegistryReport())

    @classmethod
    def from_graph(
        cls,
        graph: Optional["DataHubGraph"],
        report: Optional[PlatformInstanceRegistryReport] = None,
        platforms: Optional[Sequence[str]] = None,
        registry_overrides_config: bool = False,
        source_report: Optional["SourceReport"] = None,
    ) -> "PlatformInstanceResolver":
        report = report or PlatformInstanceRegistryReport()
        if graph is None:
            report.snapshot_error = "no DataHub connection; registry not consulted"
            return cls({}, report, registry_overrides_config, source_report)
        try:
            snapshot = graph.get_platform_instance_snapshot(platforms)
        except Exception as e:
            logger.warning(
                f"Could not load the platform instance registry; continuing without it: {e}"
            )
            report.snapshot_error = str(e)
            if source_report is not None:
                source_report.warning(
                    title="Platform instance registry unavailable",
                    message="DataHub's platform instance registry could not be read, so "
                    "upstream URNs carry only the platform instances the recipe "
                    "configures.",
                    context=str(e),
                )
            return cls({}, report, registry_overrides_config, source_report)
        if not isinstance(snapshot, dict):
            report.snapshot_error = (
                "server does not serve the platform instance registry"
            )
            return cls({}, report, registry_overrides_config, source_report)
        return cls.from_snapshot(
            snapshot, report, registry_overrides_config, source_report
        )

    @classmethod
    def for_consumer(
        cls,
        graph: Optional["DataHubGraph"],
        config: PlatformInstanceRegistryConsumerConfigMixin,
        report: PlatformInstanceRegistryReport,
        source_report: Optional["SourceReport"] = None,
        ignore_platforms: AbstractSet[str] = frozenset(),
    ) -> Optional["PlatformInstanceResolver"]:
        """The resolver a consumer looks upstream instances up with, or None when the
        recipe turns the registry off or no connector has claimed anything the consumer
        looks up, so it can skip the lookups and any query they would need.

        ``ignore_platforms`` are platforms the consumer never looks up."""
        if not config.resolve_platform_instances_from_registry:
            return None
        resolver = cls.from_graph(
            graph,
            report=report,
            registry_overrides_config=config.registry_overrides_config,
            source_report=source_report,
        )
        resolver._drop_platforms(ignore_platforms)
        return resolver if resolver.has_claims else None

    def _drop_platforms(self, platforms: AbstractSet[str]) -> None:
        self._entries = {
            k: v for k, v in self._entries.items() if k[0] not in platforms
        }
        self._conflicted = {
            k: v for k, v in self._conflicted.items() if k[0] not in platforms
        }

    @classmethod
    def from_snapshot(
        cls,
        snapshot: "PlatformInstanceSnapshot",
        report: Optional[PlatformInstanceRegistryReport] = None,
        registry_overrides_config: bool = False,
        source_report: Optional["SourceReport"] = None,
    ) -> "PlatformInstanceResolver":
        report = report or PlatformInstanceRegistryReport()
        server_version = snapshot.get("normalizerVersion")
        if server_version is not None and server_version != NORMALIZER_VERSION:
            report.normalizer_version_mismatch = (
                f"server {server_version}, client {NORMALIZER_VERSION}: some "
                "connections may not resolve. Upgrade the older side."
            )
            logger.warning(
                "Platform instance registry normalizer version mismatch: "
                f"{report.normalizer_version_mismatch}"
            )
        entries: Dict[Tuple[str, str], RegistryEntry] = {}
        other_versions: Set[int] = set()
        for raw in snapshot.get("entries") or []:
            platform, key = raw.get("platform"), raw.get("key")
            if platform and key:
                entries[(platform, key)] = RegistryEntry(
                    instance=raw.get("instance"),
                    env=raw.get("env"),
                    disputed=raw.get("dispute"),
                )
                claim_version = raw.get("normalizerVersion")
                if claim_version is not None and claim_version != NORMALIZER_VERSION:
                    report.claims_from_other_normalizer += 1
                    other_versions.add(claim_version)
        if other_versions:
            logger.warning(
                f"{report.claims_from_other_normalizer} platform instance claims were "
                f"keyed by normalizer version {sorted(other_versions)}, this client by "
                f"{NORMALIZER_VERSION}: some of their connections may not resolve. Run "
                "the producing pipelines with the same CLI version as this one."
            )
        conflicted: Dict[Tuple[str, str], str] = {}
        for raw_conflict in snapshot.get("conflicted") or []:
            platform, key = raw_conflict.get("platform"), raw_conflict.get("key")
            if platform and key:
                conflicted[(platform, key)] = raw_conflict.get("dispute", "")
        report.snapshot_loaded = True
        report.snapshot_entries = len(entries)
        report.snapshot_complete = bool(snapshot.get("complete", True))
        return cls(
            entries, report, registry_overrides_config, source_report, conflicted
        )

    @property
    def has_claims(self) -> bool:
        """Whether any lookup can hit or explain a miss. Consumers skip extra work (e.g.
        fetching server hostnames) when it cannot. A claim that is off counts: the
        consumer still has to look it up to warn that recipes disagree."""
        return bool(self._entries) or bool(self._conflicted)

    def lookup(self, key: ConnectionKey) -> Resolution:
        entry = self._entry_for(key)
        if entry is None:
            return UNRESOLVED
        return Resolution(
            resolved=True,
            instance=entry.instance,
            env=entry.env,
            from_registry=True,
            disputed=entry.disputed,
        )

    def _entry_for(self, key: ConnectionKey) -> Optional[RegistryEntry]:
        """The claim that decides a connection. A server list names one cluster, but its
        connector may have claimed each server on its own (a Kafka source claims every
        broker it bootstraps from), so a list without a claim of its own takes the one
        its claimed servers agree on; servers nobody claimed say nothing. Servers on
        different instances or envs resolve nothing, and neither does a list with a
        server whose claim is off, even when the list has a claim of its own. Nor does a
        list with a server this token may not be allowed to see: its claim could be off,
        or on another instance. The Java
        client's PlatformInstanceRegistry.claimFor does the same: the serverLists block
        of namespace_test_vectors.json pins both."""
        own = self._entries.get((key.platform, key.id))
        servers = self._server_keys(key)
        if not servers:
            return own
        if self._conflict_for(key) is not None:
            return None
        if not self.report.snapshot_complete and any(
            (server.platform, server.id) not in self._entries for server in servers
        ):
            return None
        if own is not None:
            return own
        agreed: Optional[RegistryEntry] = None
        for server in servers:
            entry = self._entries.get((server.platform, server.id))
            if entry is None:
                continue
            if agreed is None:
                agreed = entry
            elif (entry.instance, entry.env) != (agreed.instance, agreed.env):
                return None
            elif agreed.disputed is None:
                # Any one dispute is worth a note; which recipes disagree does not
                # change the answer.
                agreed = entry
        return agreed

    def _conflict_for(self, key: ConnectionKey) -> Optional[str]:
        """Why a connection does not resolve when recipes disagree: on it, or on a
        server it lists."""
        for candidate in [key, *self._server_keys(key)]:
            reason = self._conflicted.get((candidate.platform, candidate.id))
            if reason is not None:
                return reason
        return None

    @staticmethod
    def _server_keys(key: ConnectionKey) -> List[ConnectionKey]:
        """The keys of the servers a list names; empty for a single server."""
        prefix = f"{key.platform}://"
        authority = key.namespace[len(prefix) :]
        if "," not in authority:
            return []
        return [
            ConnectionKey(key.platform, prefix + server)
            for server in authority.split(",")
        ]

    def resolve(
        self,
        platform: str,
        connection: Optional[str],
        configured_instance: Optional[str] = None,
        *,
        label: str,
    ) -> Resolution:
        """Rungs 1 and 2 of the ladder for one connection.

        ``configured_instance`` is what the consumer's own config gave (None when it
        configured nothing for this connection). It wins, and a disagreeing claim is
        reported as drift, unless ``registry_overrides_config`` is set.

        ``label`` is how the caller names the connection in its own terms, such as a
        Tableau database id or a Looker connection name. Reports name the connection
        by it alone: ``connection`` was read from text that can carry credentials, and
        no reading tells a password from a host in every address.
        """
        key = make_connection_key(connection, platform) if connection else None
        # A claim covers datasets on its own platform. A consumer that builds its URNs
        # on an alias such as postgresql would get an instance that moves the URN
        # without making it meet the tables the postgres source ingested.
        if key is not None and key.platform != ascii_lower(platform.strip(SPACE)):
            key = None
        found = self.lookup(key) if key is not None else UNRESOLVED

        if configured_instance is not None:
            if found.resolved and found.instance != configured_instance:
                assert key is not None
                self._report_drift(key, label, configured_instance, found)
                if self.registry_overrides_config:
                    self.report.resolved_from_registry += 1
                    self._note_disputed(key, label, found)
                    return found
            return Resolution(resolved=True, instance=configured_instance)

        if found.resolved:
            self.report.resolved_from_registry += 1
            self._note_disputed(key, label, found)
            return found
        reason = self._conflict_for(key) if key else None
        if reason is not None:
            assert key is not None
            self._report_conflict(key, label, reason)
            return UNRESOLVED
        if is_keyed_platform(platform):
            self.report.unresolved += 1
            self.report.unresolved_connections.add(label)
        return UNRESOLVED

    def _note_disputed(
        self, key: Optional[ConnectionKey], label: str, found: Resolution
    ) -> None:
        if found.disputed is not None and key is not None:
            self._report_disputed(key, label, found.disputed)

    def _report_disputed(self, key: ConnectionKey, label: str, reason: str) -> None:
        self.report.resolved_disputed += 1
        self.report.disputed_connections.add(f"{label}: {reason}")
        if self.source_report is None or key.id in self._noted_disputes:
            return
        self._noted_disputes.add(key.id)
        # Info, not a warning: the connection resolved, and lineage that worked before
        # still does. Whoever owns it can still see that it follows the first recipe.
        self.source_report.info(
            title="Platform instance resolved while recipes disagree",
            message=(
                "This connection resolved through a claim that the recipes ingesting "
                "its server disagree on. The claim keeps the instance it resolved to "
                "before they disagreed, so tables the other recipes ingest may not "
                "match. Give those recipes the same platform_instance, or pin the "
                "server with a manual claim. See "
                "https://docs.datahub.com/docs/platform-instances/"
            ),
            context=f"{label}: {reason}",
            log=False,
        )

    def _report_conflict(self, key: ConnectionKey, label: str, reason: str) -> None:
        self.report.conflicted += 1
        self.report.conflicted_connections.add(f"{label}: {reason}")
        if self.source_report is None or key.id in self._warned_conflicts:
            return
        self._warned_conflicts.add(key.id)
        self.source_report.warning(
            title="Platform instance not resolved: recipes disagree",
            message=(
                "The recipes that ingest this connection's server use different "
                "platform instances, so its claim does not resolve and lineage is built "
                "without one. Give those recipes the same platform_instance, or pin "
                "the server with a manual claim. See "
                "https://docs.datahub.com/docs/platform-instances/"
            ),
            context=f"{label}: {reason}",
        )

    def _report_drift(
        self, key: ConnectionKey, label: str, configured: str, found: Resolution
    ) -> None:
        seen = (key.id, configured, found.instance)
        if seen in self._warned_drift:
            return
        self._warned_drift.add(seen)
        message = (
            f"{label}: configured instance {configured!r}, "
            f"registry claim {found.instance!r}"
        )
        self.report.drift.append(message)
        if self.source_report is not None:
            self.source_report.warning(
                title="Platform instance drift",
                message=(
                    "A connection this recipe maps to a platform instance is claimed "
                    "for a different one in DataHub's platform instance registry. "
                    + (
                        "The registry claim is used (registry_overrides_config)."
                        if self.registry_overrides_config
                        else "The recipe's mapping is used."
                    )
                ),
                context=message,
            )
