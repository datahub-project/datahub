## Overview

Slack is a documentation or collaboration platform. Learn more in the [official Slack documentation](https://slack.com/).

The DataHub integration for Slack covers document/workspace entities and hierarchy context for knowledge assets. It also captures stateful deletion detection.

## Concept Mapping

| Slack Concept                | DataHub Entity (Subtype)        | Notes                                                                                                                                                                                                                                                       |
| ---------------------------- | ------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Workspace (team)             | Platform Instance               | Name, URL and enterprise details are written to the `slack` platform instance keyed by the team ID. No Container is created.                                                                                                                                |
| Public channel               | Dataset (Slack Channel)         | Only when `ingest_public_channels: true` (off by default). Channels with fewer than `channel_min_members` members are skipped; archived channels are only ingested with `should_ingest_archived_channels: true` (off by default) and are marked deprecated. |
| Workspace user               | Platform Resource (`user-info`) | Raw Slack profile stored as a platform resource when `ingest_users: true` (default). Not a CorpUser.                                                                                                                                                        |
| User matching a DataHub user | CorpUser (enrichment only)      | When `enrich_user_metadata: true` (default), existing CorpUsers matched by email get Slack details (title, photo, phone, display name, Slack handle). No CorpUsers or CorpGroups are created.                                                               |
