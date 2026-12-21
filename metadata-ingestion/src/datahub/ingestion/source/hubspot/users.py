from typing import Dict, Iterable, List, Optional

from datahub.emitter.mce_builder import make_user_urn
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.ingestion.api.workunit import MetadataWorkUnit
from datahub.ingestion.source.hubspot.constants import (
    OWNERS_NOT_RESOLVED,
    TEAM_DESCRIPTION,
    TEAMS_NOT_READ,
    USERS_NOT_READ,
    ReportSeverity,
)
from datahub.ingestion.source.hubspot.context import HubSpotRunContext
from datahub.ingestion.source.hubspot.models import HubSpotUser, Team
from datahub.ingestion.source.hubspot.utils import normalise_email
from datahub.metadata.schema_classes import (
    CorpGroupInfoClass,
    CorpUserInfoClass,
    GroupMembershipClass,
)


class UserExtractor:
    def __init__(self, ctx: HubSpotRunContext) -> None:
        self.ctx = ctx

    def workunits(self) -> Iterable[MetadataWorkUnit]:
        ctx = self.ctx
        emit_users = ctx.config.include_users_and_teams
        # Without user entities the users only resolve owners, so losing them is a
        # warning rather than a partial listing.
        users = ctx.read_or_report(
            ctx.client.get_users,
            USERS_NOT_READ if emit_users else OWNERS_NOT_RESOLVED,
            ReportSeverity.FAILURE if emit_users else ReportSeverity.WARNING,
        )
        if users is None:
            return
        ctx.report.num_users_scanned = len(users)
        ctx.user_emails_by_id = {
            user.id: normalise_email(user.email)
            for user in users
            if user.email and user.email.strip()
        }
        ctx.report.num_users_without_email = len(users) - len(ctx.user_emails_by_id)
        if not emit_users:
            return

        teams: Optional[List[Team]] = ctx.read_or_report(
            ctx.client.get_teams, TEAMS_NOT_READ, ReportSeverity.FAILURE
        )
        team_urns = {team.id: ctx.urns.team(team.id) for team in teams or []}
        for team in teams or []:
            ctx.report.num_teams_scanned += 1
            yield MetadataChangeProposalWrapper(
                entityUrn=team_urns[team.id],
                aspect=CorpGroupInfoClass(
                    displayName=team.name,
                    admins=[],
                    members=[],
                    groups=[],
                    description=TEAM_DESCRIPTION,
                ),
            ).as_workunit()
        for user in users:
            email = ctx.user_emails_by_id.get(user.id)
            if email is not None:
                yield from self._user_workunits(
                    user, email, team_urns if teams is not None else None
                )

    def _user_workunits(
        self, user: HubSpotUser, email: str, team_urns: Optional[Dict[str, str]]
    ) -> Iterable[MetadataWorkUnit]:
        # Users are often owned by an identity provider too, so this source never
        # tracks them for stale-entity removal: switching users off must not
        # soft-delete people another source still manages.
        urn = make_user_urn(email)
        yield MetadataChangeProposalWrapper(
            entityUrn=urn,
            aspect=CorpUserInfoClass(
                active=True,
                displayName=user.display_name(),
                email=email,
                firstName=user.first_name,
                lastName=user.last_name,
                fullName=user.display_name(),
            ),
        ).as_workunit(is_primary_source=False)
        if team_urns is None:
            # Without the team list an empty membership would wipe the stored one.
            return
        groups = sorted(
            {team_urns[team_id] for team_id in user.team_ids() if team_id in team_urns}
        )
        yield MetadataChangeProposalWrapper(
            entityUrn=urn, aspect=GroupMembershipClass(groups=groups)
        ).as_workunit(is_primary_source=False)
