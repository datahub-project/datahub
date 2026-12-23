import subprocess
from datetime import datetime

from .base import Phase, PhaseResult
from ..docker_compose import DockerComposeClient
from ..mysql_client import MySQLClient


def migration_env(token_env: dict[str, str], revision: str) -> dict[str, str]:
    return {
        **token_env,
        "ELASTICSEARCH_BUILD_INDICES_INCREMENTAL_REINDEX_ENABLED": "true",
        "SYSTEM_UPDATE_MIGRATE_ASPECTS_ENABLED": "true",
        # Give this sweep its own upgrade id so its state/cursor assertions
        # describe its own job. MigrateAspects ids are
        # "migrate-aspects-<gitVersion>-<revision>" and the framework controls
        # only the revision, so a private one separates this sweep from the
        # boot-time run (revision 0), the upgrade phases (1) and the other
        # sweeps. Without it MigrateAspectsStep short-circuits on whichever
        # sweep finished first and left a SUCCEEDED result.
        "DATAHUB_REVISION": revision,
        # The upgrade container starts with this false by default; passing
        # it explicitly registers the AspectMigrationMutator Spring beans
        # so MigrateAspects doesn't short-circuit with "no mutators
        # registered". Verified runtime requirement from existing phases.
        "ASPECT_MIGRATION_MUTATOR_ENABLED": "true",
        # ZDU test-framework switch — loads ZduTestMutatorConfiguration,
        # which contributes the 4 fake aspect-migration mutator beans
        # to the chain. Independent flag from ASPECT_MIGRATION_MUTATOR_ENABLED
        # above (defence in depth: production never sets this).
        "ZDU_TEST_FRAMEWORK_ENABLED": "true",
    }


def launch_sweep(
    docker: DockerComposeClient,
    service: str,
    env_overrides: dict[str, str],
    compose_env: dict[str, str],
    container_name: str,
) -> subprocess.Popen[str]:
    return docker.run_upgrade_job(
        env_overrides=env_overrides,
        service=service,
        extra_args=["-u", "SystemUpdateNonBlocking"],
        compose_env=compose_env,
        container_name=container_name,
    )


class MigrationSweepPhase(Phase):
    revision: str
    _mysql: MySQLClient

    def _find_migrate_result(self) -> tuple[str | None, dict | None]:
        """Locate this phase's own ``migrate-aspects-*`` upgrade result.

        Matched by the private ``DATAHUB_REVISION`` this phase runs its sweep
        under. MigrateAspects derives its upgrade id as
        ``migrate-aspects-<gitVersion>-<revision>``
        (``NonBlockingConfigs.java``), and the framework knows only the
        revision half — so the revision is the suffix we match on. Note
        ``SYSTEM_UPDATE_MIGRATE_ASPECTS_UPGRADE_VERSION`` is NOT a way to do
        this: no such property exists in application.yaml, so setting it has no
        effect at all.
        """
        return self._mysql.find_upgrade_result_by_urn_prefix_suffix(
            "migrate-aspects-", f"-{self.revision}"
        )

    def _fail(self, started_at: datetime, duration_s: float, error: str) -> PhaseResult:
        return PhaseResult(
            phase_name=self.name,
            status="failed",
            started_at=started_at,
            duration_s=duration_s,
            error=error,
        )
