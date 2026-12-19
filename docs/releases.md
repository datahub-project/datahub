
# DataHub Releases

## Summary

| Version | Release Date | Links |
| ------- | ------------ | ----- |
| **v1.10.0** | 2026-12-10 |[Release Notes](#v1-10-0), [View on GitHub](https://github.com/datahub-project/datahub/releases/tag/v1.10.0) |
| **v1.9.1** | 2026-11-19 |[Release Notes](#v1-9-1), [View on GitHub](https://github.com/datahub-project/datahub/releases/tag/v1.9.1) |
| **v1.9.0** | 2026-11-16 |[Release Notes](#v1-9-0), [View on GitHub](https://github.com/datahub-project/datahub/releases/tag/v1.9.0) |
| **v1.6.0.5** | 2026-11-12 |[Release Notes](#v1-6-0-5), [View on GitHub](https://github.com/datahub-project/datahub/releases/tag/v1.6.0.5) |
| **v1.6.0.4** | 2026-10-29 |[Release Notes](#v1-6-0-4), [View on GitHub](https://github.com/datahub-project/datahub/releases/tag/v1.6.0.4) |
| **v1.8.0** | 2026-10-12 |[Release Notes](#v1-8-0), [View on GitHub](https://github.com/datahub-project/datahub/releases/tag/v1.8.0) |
| **v1.6.0.3** | 2026-09-25 |[Release Notes](#v1-6-0-3), [View on GitHub](https://github.com/datahub-project/datahub/releases/tag/v1.6.0.3) |


## [v1.10.0](https://github.com/datahub-project/datahub/releases/tag/v1.10.0) {#v1-10-0}

Released on 2026-12-10 by [@datahub-release-bot[bot]](https://github.com/apps/datahub-release-bot).

### v1.10.0

#### Release Availability Date

11 Dec 2026

#### Requirements

- **CLI / Python SDK:** 1.9.0.3
- **Helm chart:** 1.1.16

Upgrade actions are in [Breaking Changes for v1.10.0](https://docs.datahub.com/docs/how/breaking-changes#v1100).

#### Highlights

- **DataHub ships its own MCP server, on by default.** AI tools such as Claude, ChatGPT and Cursor connect to `/mcp` on the UI's address (`http://localhost:9002/mcp` on a quickstart). A new `datahub-ai-service` container runs the read, write, ingestion, assertion and lifecycle tools, and each client signs in with its own personal access token. Admins manage the server in **Settings**, and a **Connect AI Tools** home page module shows how to connect. Set `MCP_SERVER_ENABLED=false` on GMS to turn it off. The standalone `mcp-server-datahub` is deprecated. ([[#21332](https://github.com/datahub-project/datahub/pull/21332)](https://github.com/datahub-project/datahub/pull/21332), [[#21990](https://github.com/datahub-project/datahub/pull/21990)](https://github.com/datahub-project/datahub/pull/21990), [[#22053](https://github.com/datahub-project/datahub/pull/22053)](https://github.com/datahub-project/datahub/pull/22053))
- **Search V3 is the default entity index.** New installs read and write Search V3 only. An upgrade with existing Search V2 indices keeps serving V2 until each V3 index is complete, then needs one planned restart of GMS and both consumers together. ([[#21030](https://github.com/datahub-project/datahub/pull/21030)](https://github.com/datahub-project/datahub/pull/21030))
- **Glossary term versions and lifecycle stages.** Glossary terms can be moved between lifecycle stages (Published, Draft, In Review, Rejected, Deprecated, Archived) and versioned from the UI, with the latest visible version kept current. ([[#20631](https://github.com/datahub-project/datahub/pull/20631)](https://github.com/datahub-project/datahub/pull/20631), [[#20632](https://github.com/datahub-project/datahub/pull/20632)](https://github.com/datahub-project/datahub/pull/20632))
- **New sources:** Amazon SQS ([[#20761](https://github.com/datahub-project/datahub/pull/20761)](https://github.com/datahub-project/datahub/pull/20761)) and Amazon SNS ([[#20762](https://github.com/datahub-project/datahub/pull/20762)](https://github.com/datahub-project/datahub/pull/20762)) with lineage to dead-letter queues, subscriptions, Lambda, EventBridge and Firehose; Hightouch ([[#15427](https://github.com/datahub-project/datahub/pull/15427)](https://github.com/datahub-project/datahub/pull/15427)); Langfuse ([[#19923](https://github.com/datahub-project/datahub/pull/19923)](https://github.com/datahub-project/datahub/pull/19923)); and GitLab documents ([[#21225](https://github.com/datahub-project/datahub/pull/21225)](https://github.com/datahub-project/datahub/pull/21225)).
- **Python 3.13** is supported for ingestion. ([[#20665](https://github.com/datahub-project/datahub/pull/20665)](https://github.com/datahub-project/datahub/pull/20665))
- **Named CLI connection profiles.** `datahub init --profile &lt;name>` saves a connection under a name, and the `datahub profile` commands list and select them. ([[#21214](https://github.com/datahub-project/datahub/pull/21214)](https://github.com/datahub-project/datahub/pull/21214))

#### Product

- Change History covers pipelines, tasks, charts, dashboards, ML assets, glossary entities, deprecation and documentation. ([[#20475](https://github.com/datahub-project/datahub/pull/20475)](https://github.com/datahub-project/datahub/pull/20475), [[#20722](https://github.com/datahub-project/datahub/pull/20722)](https://github.com/datahub-project/datahub/pull/20722))
- Data Products can be created without a Domain, behind a new **Manage All Data Products** privilege. A Data Product with child Data Products can no longer be deleted, and a parent that does not exist or is one of the product's descendants is rejected on every API. ([[#21223](https://github.com/datahub-project/datahub/pull/21223)](https://github.com/datahub-project/datahub/pull/21223), [[#21367](https://github.com/datahub-project/datahub/pull/21367)](https://github.com/datahub-project/datahub/pull/21367), [[#21485](https://github.com/datahub-project/datahub/pull/21485)](https://github.com/datahub-project/datahub/pull/21485))
- Repositories are a UI entity, and DataJobs and DataFlows can link to them in lineage. ([[#20622](https://github.com/datahub-project/datahub/pull/20622)](https://github.com/datahub-project/datahub/pull/20622), [[#20080](https://github.com/datahub-project/datahub/pull/20080)](https://github.com/datahub-project/datahub/pull/20080))
- Datasets without source key constraints can have editable primary keys. ([[#20526](https://github.com/datahub-project/datahub/pull/20526)](https://github.com/datahub-project/datahub/pull/20526))
- Pinned links are removed from **Settings > Home Page**; use a Quick Link module instead. ([[#21466](https://github.com/datahub-project/datahub/pull/21466)](https://github.com/datahub-project/datahub/pull/21466))
- The ingestion UI has a tile for every connector, YAML-only sources show **Test Connection**, and the redesigned ingestion pages are the only ones. ([[#21312](https://github.com/datahub-project/datahub/pull/21312)](https://github.com/datahub-project/datahub/pull/21312), [[#21357](https://github.com/datahub-project/datahub/pull/21357)](https://github.com/datahub-project/datahub/pull/21357), [[#20918](https://github.com/datahub-project/datahub/pull/20918)](https://github.com/datahub-project/datahub/pull/20918))
- The document page shows OKF frontmatter in a card. ([[#21878](https://github.com/datahub-project/datahub/pull/21878)](https://github.com/datahub-project/datahub/pull/21878))
- User profiles show department and manager, and the group hover card shows the real member count. ([[#21310](https://github.com/datahub-project/datahub/pull/21310)](https://github.com/datahub-project/datahub/pull/21310), [[#21196](https://github.com/datahub-project/datahub/pull/21196)](https://github.com/datahub-project/datahub/pull/21196))
- The policy domain picker includes subdomains. ([[#21194](https://github.com/datahub-project/datahub/pull/21194)](https://github.com/datahub-project/datahub/pull/21194), [[#21578](https://github.com/datahub-project/datahub/pull/21578)](https://github.com/datahub-project/datahub/pull/21578))
- Entity sidebars and side panels can be resized. ([[#20938](https://github.com/datahub-project/datahub/pull/20938)](https://github.com/datahub-project/datahub/pull/20938))
- The **Show Applications** setting is hidden by default. ([[#21432](https://github.com/datahub-project/datahub/pull/21432)](https://github.com/datahub-project/datahub/pull/21432))

#### Platform

- Graph, timeseries, system-metadata and usage-event indices can be moved to another search cluster without downtime. Off by default; see `docs/deploy/environment-vars.md`.
- After a zero-downtime upgrade is rolled back, the earlier version tolerates entity types, aspects and references the newer one wrote. ([[#20280](https://github.com/datahub-project/datahub/pull/20280)](https://github.com/datahub-project/datahub/pull/20280))
- Search V3 long queries try a no-fuzzy rung first, search templates can set `minimum_should_match`, and matched-field source is fetched for the final page only. ([[#21931](https://github.com/datahub-project/datahub/pull/21931)](https://github.com/datahub-project/datahub/pull/21931), [[#21665](https://github.com/datahub-project/datahub/pull/21665)](https://github.com/datahub-project/datahub/pull/21665), [[#21728](https://github.com/datahub-project/datahub/pull/21728)](https://github.com/datahub-project/datahub/pull/21728))
- Search V2 entity indices no longer store embeddings, which fixes Elasticsearch 8 write failures for documents split into several chunks. The V2 indices are rebuilt once. ([[#22058](https://github.com/datahub-project/datahub/pull/22058)](https://github.com/datahub-project/datahub/pull/22058))
- Semantic search can run through search templates, including similarity search from an entity URN. Vector templates need OpenSearch 3.5 or later. ([[#21473](https://github.com/datahub-project/datahub/pull/21473)](https://github.com/datahub-project/datahub/pull/21473), [[#21474](https://github.com/datahub-project/datahub/pull/21474)](https://github.com/datahub-project/datahub/pull/21474), [[#21596](https://github.com/datahub-project/datahub/pull/21596)](https://github.com/datahub-project/datahub/pull/21596))
- Hard deletes from the UI and GraphQL remove graph references before the entity. ([[#21481](https://github.com/datahub-project/datahub/pull/21481)](https://github.com/datahub-project/datahub/pull/21481))
- Domain and glossary child listings are paged. ([[#21617](https://github.com/datahub-project/datahub/pull/21617)](https://github.com/datahub-project/datahub/pull/21617))
- OpenAPI accepts an `If-Entity-Exists` header to skip writes to missing entities. ([[#21420](https://github.com/datahub-project/datahub/pull/21420)](https://github.com/datahub-project/datahub/pull/21420))
- The lineage scroll API returns column-level lineage, and lineage walks stop at their hop deadline with partial results. ([[#21413](https://github.com/datahub-project/datahub/pull/21413)](https://github.com/datahub-project/datahub/pull/21413), [[#21491](https://github.com/datahub-project/datahub/pull/21491)](https://github.com/datahub-project/datahub/pull/21491))
- `getGrantedPrivileges` counts only active policies. ([[#21664](https://github.com/datahub-project/datahub/pull/21664)](https://github.com/datahub-project/datahub/pull/21664))
- GMS logs why refused credentials were rejected. ([[#21987](https://github.com/datahub-project/datahub/pull/21987)](https://github.com/datahub-project/datahub/pull/21987))
- An in-memory queue store can be selected through configuration. ([[#21259](https://github.com/datahub-project/datahub/pull/21259)](https://github.com/datahub-project/datahub/pull/21259))

#### Ingestion

- **Airflow:** DAGs get a `schedule` property, and DAG links work on Airflow 3. ([[#20101](https://github.com/datahub-project/datahub/pull/20101)](https://github.com/datahub-project/datahub/pull/20101), [[#20354](https://github.com/datahub-project/datahub/pull/20354)](https://github.com/datahub-project/datahub/pull/20354))
- **Azure AD:** disabled users are ingested as suspended, with department, company and more profile properties. ([[#21311](https://github.com/datahub-project/datahub/pull/21311)](https://github.com/datahub-project/datahub/pull/21311), [[#21315](https://github.com/datahub-project/datahub/pull/21315)](https://github.com/datahub-project/datahub/pull/21315))
- **BigQuery:** profiling supports partitioned and external tables. ([[#19486](https://github.com/datahub-project/datahub/pull/19486)](https://github.com/datahub-project/datahub/pull/19486), [[#20348](https://github.com/datahub-project/datahub/pull/20348)](https://github.com/datahub-project/datahub/pull/20348))
- **Confluence:** pages keep mentions, link targets and macro text. ([[#21308](https://github.com/datahub-project/datahub/pull/21308)](https://github.com/datahub-project/datahub/pull/21308))
- **CSV Enricher:** structured properties on columns, and files on S3 and other remote paths. ([[#21530](https://github.com/datahub-project/datahub/pull/21530)](https://github.com/datahub-project/datahub/pull/21530), [[#21531](https://github.com/datahub-project/datahub/pull/21531)](https://github.com/datahub-project/datahub/pull/21531))
- **Cube:** lineage through private cubes in Cube Cloud. ([[#20588](https://github.com/datahub-project/datahub/pull/20588)](https://github.com/datahub-project/datahub/pull/20588))
- **Databricks (Unity Catalog):** Genie spaces and volumes, and lineage through streaming tables and materialized views. ([[#20662](https://github.com/datahub-project/datahub/pull/20662)](https://github.com/datahub-project/datahub/pull/20662), [[#20193](https://github.com/datahub-project/datahub/pull/20193)](https://github.com/datahub-project/datahub/pull/20193), [[#19569](https://github.com/datahub-project/datahub/pull/19569)](https://github.com/datahub-project/datahub/pull/19569))
- **dbt:** opt-in `ingest_contracts` ingests model contracts as Data Contracts, and Dremio is supported as a target platform. ([[#19441](https://github.com/datahub-project/datahub/pull/19441)](https://github.com/datahub-project/datahub/pull/19441), [[#20821](https://github.com/datahub-project/datahub/pull/20821)](https://github.com/datahub-project/datahub/pull/20821))
- **Doris:** table and column comments become descriptions. ([[#20117](https://github.com/datahub-project/datahub/pull/20117)](https://github.com/datahub-project/datahub/pull/20117))
- **Elasticsearch:** AWS IAM (SigV4) authentication for Amazon OpenSearch Service. ([[#20654](https://github.com/datahub-project/datahub/pull/20654)](https://github.com/datahub-project/datahub/pull/20654))
- **Glue:** column lineage through Lake Formation resource links. ([[#20638](https://github.com/datahub-project/datahub/pull/20638)](https://github.com/datahub-project/datahub/pull/20638))
- **Hive Metastore:** Presto views get typed columns. ([[#20830](https://github.com/datahub-project/datahub/pull/20830)](https://github.com/datahub-project/datahub/pull/20830))
- **Kafka:** mirror, Flink and Connect lineage. Kafka Connect supports Debezium's `ByLogicalTableRouter` with column lineage. ([[#19434](https://github.com/datahub-project/datahub/pull/19434)](https://github.com/datahub-project/datahub/pull/19434), [[#20898](https://github.com/datahub-project/datahub/pull/20898)](https://github.com/datahub-project/datahub/pull/20898))
- **Looker / LookML:** LookML projects map to platform instances, and explores get a `looker.explore.hidden` property. ([[#21107](https://github.com/datahub-project/datahub/pull/21107)](https://github.com/datahub-project/datahub/pull/21107), [[#21475](https://github.com/datahub-project/datahub/pull/21475)](https://github.com/datahub-project/datahub/pull/21475))
- **ODCS:** the contract's domain can be set on its datasets, and more of the contract's text shows in descriptions. ([[#20917](https://github.com/datahub-project/datahub/pull/20917)](https://github.com/datahub-project/datahub/pull/20917), [[#20697](https://github.com/datahub-project/datahub/pull/20697)](https://github.com/datahub-project/datahub/pull/20697), [[#20699](https://github.com/datahub-project/datahub/pull/20699)](https://github.com/datahub-project/datahub/pull/20699))
- **PostgreSQL:** one unreachable database no longer stops a multi-database run. ([[#21180](https://github.com/datahub-project/datahub/pull/21180)](https://github.com/datahub-project/datahub/pull/21180))
- **Power BI:** `metadata_api_mode: workspace_apis` ingests without tenant admin access. ([[#20842](https://github.com/datahub-project/datahub/pull/20842)](https://github.com/datahub-project/datahub/pull/20842))
- **Qlik Sense:** Qlik Cloud table and column lineage, Qlik Sense Enterprise on Windows with load-script and QVD lineage, apps shown in lineage like Tableau workbooks, and a recipe form in the UI. ([[#21186](https://github.com/datahub-project/datahub/pull/21186)](https://github.com/datahub-project/datahub/pull/21186), [[#20369](https://github.com/datahub-project/datahub/pull/20369)](https://github.com/datahub-project/datahub/pull/20369), [[#21192](https://github.com/datahub-project/datahub/pull/21192)](https://github.com/datahub-project/datahub/pull/21192), [[#21100](https://github.com/datahub-project/datahub/pull/21100)](https://github.com/datahub-project/datahub/pull/21100))
- **S3, GCS and Azure Blob Storage:** `.zip` archives are read, and one S3 recipe can ingest several AWS accounts. ([[#17006](https://github.com/datahub-project/datahub/pull/17006)](https://github.com/datahub-project/datahub/pull/17006), [[#21157](https://github.com/datahub-project/datahub/pull/21157)](https://github.com/datahub-project/datahub/pull/21157))
- **SAP Analytics Cloud:** S/4HANA live models get lineage to CDS views, and `system_type_mapping` covers other connection types. ([[#21320](https://github.com/datahub-project/datahub/pull/21320)](https://github.com/datahub-project/datahub/pull/21320), [[#21322](https://github.com/datahub-project/datahub/pull/21322)](https://github.com/datahub-project/datahub/pull/21322))
- **Sigma:** more column lineage through Data Models. ([[#20182](https://github.com/datahub-project/datahub/pull/20182)](https://github.com/datahub-project/datahub/pull/20182), [[#20247](https://github.com/datahub-project/datahub/pull/20247)](https://github.com/datahub-project/datahub/pull/20247), [[#20466](https://github.com/datahub-project/datahub/pull/20466)](https://github.com/datahub-project/datahub/pull/20466))
- **Snowflake:** interactive tables are ingested by default. ([[#21476](https://github.com/datahub-project/datahub/pull/21476)](https://github.com/datahub-project/datahub/pull/21476))
- **Spark:** OpenLineage 1.55.0. ([[#20404](https://github.com/datahub-project/datahub/pull/20404)](https://github.com/datahub-project/datahub/pull/20404))
- **Tableau:** opt-in `ingest_inherited_field_descriptions`. ([[#20770](https://github.com/datahub-project/datahub/pull/20770)](https://github.com/datahub-project/datahub/pull/20770))
- **Vertex AI:** the source never writes to your GCP project, and a read failure skips only what it affects. ([[#21480](https://github.com/datahub-project/datahub/pull/21480)](https://github.com/datahub-project/datahub/pull/21480), [[#21239](https://github.com/datahub-project/datahub/pull/21239)](https://github.com/datahub-project/datahub/pull/21239))
- **Kafka sink:** `connection.auto_register_schemas: false` writes through a read-only Schema Registry. ([[#15396](https://github.com/datahub-project/datahub/pull/15396)](https://github.com/datahub-project/datahub/pull/15396))
- **Executor:** run output is echoed to the container log, and `--dry-run` and `--preview` pass through to runs. ([[#21529](https://github.com/datahub-project/datahub/pull/21529)](https://github.com/datahub-project/datahub/pull/21529), [[#20893](https://github.com/datahub-project/datahub/pull/20893)](https://github.com/datahub-project/datahub/pull/20893))

#### Security

- **Java:** Apache Shiro 3.0.2, PostgreSQL JDBC 42.7.15, OpenTelemetry 1.67.0, Apache Kerby 2.1.2 and json-smart 2.6.1. ([[#21597](https://github.com/datahub-project/datahub/pull/21597)](https://github.com/datahub-project/datahub/pull/21597))
- **Python floors:** `sqlparse` 0.6.1, `pypdf` 7, `lxml` 6.1.1 and `filelock` 4.3.0 ([[#22056](https://github.com/datahub-project/datahub/pull/22056)](https://github.com/datahub-project/datahub/pull/22056)); `wcmatch` 12.0.4 ([[#21597](https://github.com/datahub-project/datahub/pull/21597)](https://github.com/datahub-project/datahub/pull/21597)); `opentelemetry-api` 1.45.2 and `soupsieve` 4.1 ([[#21280](https://github.com/datahub-project/datahub/pull/21280)](https://github.com/datahub-project/datahub/pull/21280)).
- **Audit events search** requires **Get Analytics**. ([[#21734](https://github.com/datahub-project/datahub/pull/21734)](https://github.com/datahub-project/datahub/pull/21734))
- **Kafka source:** Protobuf schema reference names are validated against path traversal. ([[#21722](https://github.com/datahub-project/datahub/pull/21722)](https://github.com/datahub-project/datahub/pull/21722))
- **Credentials in logs:** URL-encoded and `sqlalchemy_uri` passwords, header credentials and dbt artifact URL credentials are masked, and logged exceptions are masked without being rebuilt. ([[#21248](https://github.com/datahub-project/datahub/pull/21248)](https://github.com/datahub-project/datahub/pull/21248), [[#21533](https://github.com/datahub-project/datahub/pull/21533)](https://github.com/datahub-project/datahub/pull/21533), [[#21585](https://github.com/datahub-project/datahub/pull/21585)](https://github.com/datahub-project/datahub/pull/21585), [[#21406](https://github.com/datahub-project/datahub/pull/21406)](https://github.com/datahub-project/datahub/pull/21406))

#### Deprecations

- The standalone `mcp-server-datahub` is deprecated. Use `uvx --from datahub-core-mcp-tools datahub-mcp-stdio`, or DataHub's own `/mcp` endpoint.
- The `minScore` search flag is deprecated in favor of template similarity floors. It keeps working. ([[#21359](https://github.com/datahub-project/datahub/pull/21359)](https://github.com/datahub-project/datahub/pull/21359))
- Passing a `MetadataChangeEvent` to the Airflow `DatahubEmitterOperator`, a DataHub hook or `DatahubKafkaEmitter` is deprecated. Send `MetadataChangeProposalWrapper` objects instead. ([[#20825](https://github.com/datahub-project/datahub/pull/20825)](https://github.com/datahub-project/datahub/pull/20825), [[#20962](https://github.com/datahub-project/datahub/pull/20962)](https://github.com/datahub-project/datahub/pull/20962))
- The `showIngestionPageRedesign` and `ingestionOnboardingRedesignV1` feature flags always return `true`. ([[#20918](https://github.com/datahub-project/datahub/pull/20918)](https://github.com/datahub-project/datahub/pull/20918))

#### Breaking Changes

The full list, with actions, is in [Breaking Changes for v1.10.0](https://docs.datahub.com/docs/how/breaking-changes#v1100). The main changes are:

- **Search.** Search V3 is the default, with one planned restart of GMS and both consumers on upgrades that have V2 indices. Quickstart `head` runs OpenSearch 3.7 on a new volume. Vector search templates need OpenSearch 3.5 or later.
- **MCP.** `MCP_SERVER_ENABLED` defaults to `true`. If you deploy GMS without `datahub-ai-service`, run it or set the flag to `false`.
- **Authorization.** Deletes from the UI and GraphQL check the item's type and need **Delete Entity**. Structured property and tag writes follow the same policies as other updates, and Rest.li returns **403** for these failures. Audit events search needs **Get Analytics**. `listPolicies` treats each `orFilters` entry as an alternative.
- **Status codes.** Rest.li writes rejected by a validator return 422, 403 or 412 instead of 500. A skipped conditional OpenAPI v3 POST returns 204 instead of 404.
- **Data Products.** A Data Product with children cannot be deleted, and invalid parents are rejected on every API.
- **Home page.** Pinned links are removed from **Settings > Home Page**.
- **GraphQL.** Domain and glossary child listings return at most 100 children by default. `applications` on Metric and SemanticModel changed, and operations that were declared but never implemented are removed.
- **CLI.** `datahub init` without a terminal stops if an existing connection points to a different server. Use `--profile` or `--force`.
- **Ingestion.** Snowflake ingests interactive tables by default. Unity Catalog recipes without `schema_pattern` skip `information_schema`. Dremio `schema_pattern` matches from the start of the path, case-insensitively. Vertex AI fails on an invalid `env`. Recipes for `datahub`, `datahub-documents`, `feast`, `file`, `okta`, `redash` and `slack` fail on unknown keys. Azure Data Factory copy activities with many sources and sinks get one job per pair. GitHub documents OKF import is off by default.
- **Java.** `EntityClient.deleteEntityThenReferences` is renamed to `deleteReferencesThenEntity`.

**Full Changelog**: https://github.com/datahub-project/datahub/compare/v1.9.1...v1.10.0


## [v1.9.1](https://github.com/datahub-project/datahub/releases/tag/v1.9.1) {#v1-9-1}

Released on 2026-11-19 by [@datahub-release-bot[bot]](https://github.com/apps/datahub-release-bot).

### v1.9.1

#### Release Availability Date

19 Nov 2026

#### Fixes

- **OpenSearch semantic search with multiple OR groups.** On OpenSearch 2.x, semantic search returned no results when its filter had two or more OR groups. Views built from "any of" rules send those filters, so semantic search scoped by such a view came back empty. The kNN filter now keeps OR groups at parent-document scope. Elasticsearch 8 is unchanged. ([[#21283](https://github.com/datahub-project/datahub/pull/21283)](https://github.com/datahub-project/datahub/pull/21283))
- **OpenJDK 25.0.5.1 in the service images.** The DataHub service images (GMS, frontend, MAE consumer, MCE consumer, upgrade, and actions) pick up OpenJDK 25.0.5.1 to address CVE-2026-114938. Cached Wolfi package layers no longer keep the previous JDK. ([[#21379](https://github.com/datahub-project/datahub/pull/21379)](https://github.com/datahub-project/datahub/pull/21379))

Both fixes are cherry-picked onto `hotfixes/v1.9.0` in [[#21393](https://github.com/datahub-project/datahub/pull/21393)](https://github.com/datahub-project/datahub/pull/21393).

**Full Changelog**: https://github.com/datahub-project/datahub/compare/v1.9.0...v1.9.1


## [v1.9.0](https://github.com/datahub-project/datahub/releases/tag/v1.9.0) {#v1-9-0}

Released on 2026-11-16 by [@datahub-release-bot[bot]](https://github.com/apps/datahub-release-bot).

### v1.9.0

#### Release Availability Date

16 Nov 2026

#### Requirements

- **CLI / Python SDK:** 1.7.0.19
- **Helm chart:** 1.1.10

Upgrade actions are in [Breaking Changes for v1.9.0](https://docs.datahub.com/docs/how/breaking-changes#v190).

#### Highlights

- **Metrics are on by default.** `METRICS_ENABLED` now defaults to `true`, which turns on the Metrics page, the `/metrics` route, and the backend wiring for Metric and Semantic Model. v1.8.0 defaulted to `false`. Set `METRICS_ENABLED=false` to turn it off.
- **Google Drive source (Alpha).** Ingests Google Docs from chosen folders and shared drives as Document entities, so they are searchable, including with semantic search.
- **`datahub recipe probe`.** Checks what a recipe would ingest before a run. `probe`, `test-connection`, and `validate` now use exit code 2 for bad input, 3 for a source failure, and 1 for DataHub, the connector, or a missing package.
- **Elasticsearch 7.x is no longer supported.** Use Elasticsearch 8.x, or OpenSearch 2.x or 3.x.
- **System client credentials go only to the configured server.** A client created without a token sends `DATAHUB_SYSTEM_CLIENT_ID` and `DATAHUB_SYSTEM_CLIENT_SECRET` only to the server in `DATAHUB_GMS_URL`. UI-managed ingestion refuses recipes that would send them elsewhere.

#### Product

- Child Applications appear in the parent Application's Assets tab. ([[#20420](https://github.com/datahub-project/datahub/pull/20420)](https://github.com/datahub-project/datahub/pull/20420))
- Group search ranks results by relevance instead of creation time. ([[#21073](https://github.com/datahub-project/datahub/pull/21073)](https://github.com/datahub-project/datahub/pull/21073))
- The schema filter menu and the default Navigate sidebar were fixed. ([[#21150](https://github.com/datahub-project/datahub/pull/21150)](https://github.com/datahub-project/datahub/pull/21150))
- A button label stays visible in Firefox after loading ends. ([[#21073](https://github.com/datahub-project/datahub/pull/21073)](https://github.com/datahub-project/datahub/pull/21073))

#### Platform

- Assertion status comes from the latest run across results. ([[#20954](https://github.com/datahub-project/datahub/pull/20954)](https://github.com/datahub-project/datahub/pull/20954))
- A race condition in reindexing is fixed. ([[#21073](https://github.com/datahub-project/datahub/pull/21073)](https://github.com/datahub-project/datahub/pull/21073))
- Concurrent sign-up or password reset no longer shares one hash digest across threads, so a corrupt password hash cannot be stored. ([[#21256](https://github.com/datahub-project/datahub/pull/21256)](https://github.com/datahub-project/datahub/pull/21256))
- Batch tag and glossary term writes keep every column's change, not just the last one. ([[#21256](https://github.com/datahub-project/datahub/pull/21256)](https://github.com/datahub-project/datahub/pull/21256))
- An aspect left unchanged by a write hook keeps its stored version and does not add a history row. ([[#21256](https://github.com/datahub-project/datahub/pull/21256)](https://github.com/datahub-project/datahub/pull/21256))
- `datahub-upgrade -u Cleanup` and `-u LoadIndices` start again. ([[#21256](https://github.com/datahub-project/datahub/pull/21256)](https://github.com/datahub-project/datahub/pull/21256))
- When the token store cannot be read, GMS returns **503** with `Retry-After` instead of **401**. The delay is set by `AUTH_UNAVAILABLE_RETRY_AFTER_SECONDS` (default 3) plus up to `AUTH_UNAVAILABLE_RETRY_AFTER_JITTER_PERCENT` (default 50) percent. ([[#21256](https://github.com/datahub-project/datahub/pull/21256)](https://github.com/datahub-project/datahub/pull/21256))
- With separate producer and consumer Kafka settings, the admin client uses the producer security protocol and applies the MSK IAM configuration. ([[#21256](https://github.com/datahub-project/datahub/pull/21256)](https://github.com/datahub-project/datahub/pull/21256))
- Sliced scroll reuses the point-in-time across pages, and cached search handlers are isolated by field metadata. ([[#21256](https://github.com/datahub-project/datahub/pull/21256)](https://github.com/datahub-project/datahub/pull/21256))

#### Ingestion

- The UI-managed ingestion executor validates `extra_pip_requirements` before it installs them. ([[#21203](https://github.com/datahub-project/datahub/pull/21203)](https://github.com/datahub-project/datahub/pull/21203))
- The ingestion framework runs on SQLAlchemy 2.0. `acryl-datahub` requires `click>=8.3.3` and `anyio>=4.14.2`.
- DataHub Lite uses SQLite for new instances. DuckDB is a separate extra.
- The `hive` and `presto` sources no longer use PyHive.

#### Security

- **Apache ZooKeeper 3.8.8.** Fixes CVE-2026-100252, CVE-2026-100300, CVE-2026-100302, CVE-2026-115448, and CVE-2026-100235. It is a patch release on the 3.8 line, so the API is unchanged. ([[#21258](https://github.com/datahub-project/datahub/pull/21258)](https://github.com/datahub-project/datahub/pull/21258))
- **Apache Thrift (libthrift) 0.24.0** for CVE-2026-48586. ([[#19932](https://github.com/datahub-project/datahub/pull/19932)](https://github.com/datahub-project/datahub/pull/19932))
- **lz4-java 1.11.4** for CVE-2026-106451. ([[#20298](https://github.com/datahub-project/datahub/pull/20298)](https://github.com/datahub-project/datahub/pull/20298))
- **Node.js 22.23.4.** ([[#20605](https://github.com/datahub-project/datahub/pull/20605)](https://github.com/datahub-project/datahub/pull/20605))
- **org.json 20260814** for CVE-2026-59171. ([[#21201](https://github.com/datahub-project/datahub/pull/21201)](https://github.com/datahub-project/datahub/pull/21201), via [[#21203](https://github.com/datahub-project/datahub/pull/21203)](https://github.com/datahub-project/datahub/pull/21203))
- **netty-tcnative 2.0.84** and **filelock 4.2.1**. ([[#21174](https://github.com/datahub-project/datahub/pull/21174)](https://github.com/datahub-project/datahub/pull/21174), via [[#21203](https://github.com/datahub-project/datahub/pull/21203)](https://github.com/datahub-project/datahub/pull/21203))
- **Bouncy Castle (jdk18on) 1.86.** ([[#19924](https://github.com/datahub-project/datahub/pull/19924)](https://github.com/datahub-project/datahub/pull/19924))
- **JLine 4.3.1.**
- **Python floors:** `deepdiff` and `click` ([[#19928](https://github.com/datahub-project/datahub/pull/19928)](https://github.com/datahub-project/datahub/pull/19928)), `anyio>=4.14.2` and `soupsieve>=2.9.0` ([[#19925](https://github.com/datahub-project/datahub/pull/19925)](https://github.com/datahub-project/datahub/pull/19925)), `pyasn1` 0.6.5 ([[#20845](https://github.com/datahub-project/datahub/pull/20845)](https://github.com/datahub-project/datahub/pull/20845)), and `setuptools` 84.1.0.
- **Java dependencies:** netty, Vert.x, reactor-netty, Guava, snappy-java, and protobuf were bumped. ([[#20954](https://github.com/datahub-project/datahub/pull/20954)](https://github.com/datahub-project/datahub/pull/20954))
- **Hazelcast** deserializes only allow-listed classes from its peers. See Breaking Changes.
- **DataHub Documents** no longer parses Markdown link and image syntax, which closes a denial-of-service path in Python-Markdown (CVE-2019-25781). See Breaking Changes.

#### Deprecations

- Audit stamps that only repeat the DataHub write are deprecated in favor of `systemMetadata.aspectCreated` and `systemMetadata.aspectModified`. The old fields remain and are still indexed.
- `GET /admin` and `GET /health` on the Play port (9002) are deprecated as health checks. They still return `200 GOOD`, or `503` during graceful shutdown.

#### Breaking Changes

The full list, with actions, is in [Breaking Changes for v1.9.0](https://docs.datahub.com/docs/how/breaking-changes#v190). The main changes are:

- **Authorization.** Changing an entity's platform instance or domain is checked against both the old and the new value. Assertion APIs apply the same asset-level permissions as the UI. Scheduling an ingestion source requires permission. Invite tokens that assign a role require **Manage User Credentials** and **Manage Policies**. Privilege-constraint denials on tags and structured properties return **403** instead of **400**.
- **Search.** Elasticsearch 7.x is removed. Search V3 keyword scoring, default query fields, indexed fields, and the lineage and browse templates changed. Timeseries indices refresh every 60 seconds by default.
- **Hard rollback.** The UI Rollback button and `datahub ingest rollback --nuke` no longer delete an entity once another run or a user has written to it.
- **Conditional writes.** `If-Version-Match` and `If-Modified-Since` apply to generic JSON patches.
- **Ingestion.** Airflow plugin datasets use the same URNs as the S3, GCS, and Azure Blob sources, so lineage recorded under old URNs stays on the old datasets. dbt `manifest_path` treats `*`, `?`, `[`, and `]` as glob characters, and semantic models are no longer modeled as warehouse tables. Sigma runs fail when an entity listing fails. The profiling config classes lost their `GE` prefix.
- **CLI.** `datahub recipe` commands return the exit codes above. The `cloud` pip extra was removed from `acryl-datahub`.
- **Logging and startup.** GMS no longer writes DEBUG logs to `gms.debug.log` by default. GMS, MAE, and MCE no longer wait on the `DataHubUpgradeHistory_v1` marker.

**Full Changelog**: https://github.com/datahub-project/datahub/compare/v1.8.0...v1.9.0


## [v1.6.0.5](https://github.com/datahub-project/datahub/releases/tag/v1.6.0.5) {#v1-6-0-5}

Released on 2026-11-12 by [@supersingh05](https://github.com/supersingh05).

### DataHub v1.6.0.5

Patch release for the **v1.6.0 LTS** line. Focus is security: November CVE dependency bumps, Jackson 2.22.4, and hardening of the `datahub-documents` source, which now also works without outbound network access.

**Full diff:** https://github.com/datahub-project/datahub/compare/v1.6.0.4...v1.6.0.5

---

#### Operator notes

- **`datahub-documents` no longer parses Markdown links or images, and partitioning has a CPU-time limit.** Link and image syntax is kept as literal text, which removes the quadratic parsing path behind CVE-2019-25781. Partitioning one document stops after `partition_timeout_seconds` (default 30 s) ([#21204](https://github.com/datahub-project/datahub/pull/21204), from [#21125](https://github.com/datahub-project/datahub/pull/21125)).
  - A document that hits the limit is skipped with a warning and counted in `num_documents_partition_timeout`. Its hash is still recorded, so it is not retried until its content changes. Embeddings written by an earlier version are left in place.
- **The spaCy model `en_core_web_sm` is now bundled in the images.** `unstructured` loads this model the first time it partitions text. Earlier v1.6.0 images did not include it, so `datahub-documents` (and other `unstructured`-based sources) downloaded it from github.com on first use. Without outbound access, each document failed after a 120 s timeout with `Failed to download spaCy model`, and the run still reported success with 0 chunks. The model is now installed in the bundled ingestion venvs of the `datahub-actions` images and in the full `datahub-ingestion` image ([#21210](https://github.com/datahub-project/datahub/pull/21210), from [#19554](https://github.com/datahub-project/datahub/pull/19554)).
  - **Documents that failed this way on v1.6.0.4 or earlier are not re-processed automatically.** Their hashes were recorded, so they are skipped as unchanged until their content changes. Edit those documents, or reset the source's state, to have them chunked.
  - Loading the model raises the memory used by `datahub-documents` runs. The Helm chart's default `acryl-datahub-actions` memory limit (512Mi) leaves little headroom, so consider raising it if you use Documents, especially if runs can overlap.
- **Fresh installs of `acryl-datahub` work again.** `sqlglot[c]` is pinned to **30.11.0**. PyPI no longer serves `sqlglotc` wheels for 30.7.0–30.10.0, so with the previous 30.8.0 pin every fresh install of this line tried to build `sqlglotc` from source and failed ([#21204](https://github.com/datahub-project/datahub/pull/21204)).

---

#### Security

| Area | Fix |
| --- | --- |
| Jackson | **2.22.4**: jackson-dataformat-smile CVE-2026-104895 (GHSA-h3c2-2m49-r49w, unbounded allocation in the async parser) and jackson-dataformat-cbor CVE-2026-106554 (GHSA-cjg7-h3pr-p927) ([#21208](https://github.com/datahub-project/datahub/pull/21208)) |
| Java runtime libraries | org.json **20260814** (CVE-2026-59171), netty-tcnative **2.0.84.Final** (CVE-2026-116541), json-smart / accessors-smart **2.6.1** (CVE-2026-113602) ([#21204](https://github.com/datahub-project/datahub/pull/21204)) |
| unstructured / filelock | unstructured **0.27.37** lifts the `filelock&lt;4` cap; filelock **4.2.10** (CVE-2026-112940); snowflake-connector-python resolves to 4.8.1 ([#21204](https://github.com/datahub-project/datahub/pull/21204)) |
| Other Python | pyasn1 **≥0.6.5** (CVE-2026-119194 / 119195 / 119196 / 119197), markdown **≥3.11.3** ([#21204](https://github.com/datahub-project/datahub/pull/21204)) |

**markdown 3.11.3 does not fix CVE-2019-25781 by itself.** Advisories list 3.0–3.11.2 as affected, so the floor clears scanners, but 3.11.3 still parses unclosed brackets in quadratic time. The `datahub-documents` change in the operator notes is the actual fix.

**Not included:**
- Jackson 2.21.2 / 3.1.2 and org.json 20250107 shaded inside `hazelcast-5.7.0.jar`. 5.7.0 is the latest Hazelcast OSS release.
- Guava CVE-2026-102554 in the copies shaded into graphql-java and Iceberg. The standalone guava is 33.7.2. Since v1.6.0.4, the embedded Hazelcast rejects Guava classes during deserialization.
- json-smart 1.3.2 and older Hadoop / Hive jars in the `datahub-actions` full image. They come from the bundled PySpark venv; the slim and locked images do not include it.

---

**Full Changelog:** https://github.com/datahub-project/datahub/compare/v1.6.0.4...v1.6.0.5


## [v1.6.0.4](https://github.com/datahub-project/datahub/releases/tag/v1.6.0.4) {#v1-6-0-4}

Released on 2026-10-29 by [@supersingh05](https://github.com/supersingh05).

### DataHub v1.6.0.4

Patch release for the **v1.6.0 LTS** line. Focus is security: October CVE dependency bumps, an allow-list for Java deserialization in GMS's embedded Hazelcast, and tighter handling of system client credentials in the Python client.

**Full diff:** https://github.com/datahub-project/datahub/compare/v1.6.0.3...v1.6.0.4

---

#### Operator notes

- **Embedded Hazelcast only deserializes allow-listed classes from its peers.** Allowed: JDK types, `com.hazelcast.*`, `com.linkedin.metadata.*` and `org.javatuples.*` (search cache keys). Guava classes, including the copies bundled in graphql-java and Iceberg, are always rejected. Before, any process that could reach the cluster port (5701 by default) could trigger `readObject` on any `Serializable` class on the GMS classpath ([#20783](https://github.com/datahub-project/datahub/pull/20783), from [#20776](https://github.com/datahub-project/datahub/pull/20776)).
  - **No action needed for a standard deployment.** During a rolling upgrade from an older version, an upgraded GMS may not be able to read search cache keys that older pods wrote. Eviction skips those keys with a warning, and they expire with the cache TTL (`CACHE_TTL_SECONDS`, 10 minutes by default).
  - If an extension stores its own `Serializable` types in Hazelcast, allow them with `SEARCH_SERVICE_HAZELCAST_SERIALIZATION_ALLOWED_CLASSES` or `SEARCH_SERVICE_HAZELCAST_SERIALIZATION_ALLOWED_PACKAGE_PREFIXES` (comma-separated), or register a `HazelcastSerializationAllowListContributor` bean. Rejected types fail with `HazelcastSerializationException` ("Resolving class ... is not allowed").
- **Breaking (Python client): system client credentials are only sent to the configured GMS.** A client created without a token (REST emitter, `DataHubGraph`, `datahub-rest` sink) now attaches `DATAHUB_SYSTEM_CLIENT_ID` / `DATAHUB_SYSTEM_CLIENT_SECRET` only when its server matches `DATAHUB_GMS_URL` (or `DATAHUB_GMS_HOST` / `DATAHUB_GMS_PORT` / `DATAHUB_GMS_PROTOCOL`). Otherwise it connects without credentials and logs a warning. Hosts are compared as written, so `http://localhost:8080` and `http://127.0.0.1:8080` do not match ([#20783](https://github.com/datahub-project/datahub/pull/20783), from [#20717](https://github.com/datahub-project/datahub/pull/20717)).
- **Breaking (Python SDK): the `cloud` pip extra is removed.** `pip install 'acryl-datahub[cloud]'` no longer installs the cloud package; pip only warns about the missing extra. Install `acryl-datahub-cloud` directly; it pins the matching `acryl-datahub` ([#20676](https://github.com/datahub-project/datahub/pull/20676), from [#20325](https://github.com/datahub-project/datahub/pull/20325)).
- **Default managed-ingestion CLI version is now 1.7.0.17**, so UI-triggered ingestion installs a CLI that includes the dependency fixes below ([#20676](https://github.com/datahub-project/datahub/pull/20676)).

---

#### Security

| Area | Fix |
| --- | --- |
| Frontend SSO | pac4j **6.5.8**, play-pac4j **13.0.3** (CVE-2026-82461 / 82462 / 82463 / 82464 / 82465); brings nimbus-jose-jwt 10.9.1, oauth2-oidc-sdk 11.38.2, json-smart 2.6.0 |
| Java runtime libraries | netty **4.2.19**, vert.x **4.5.35**, reactor-netty **1.3.8**, guava **33.7.2**, snappy-java **1.1.10.12**, protobuf **4.36.2**, hadoop **3.4.2** (brings avro 1.11.4), google-api-client **2.9.2**, lz4-java **1.11.4** (CVE-2026-106451) |
| starlette / fastapi | starlette **≥1.3.1** (CVE-2026-48710 / 48817 / 48818 / 54282 / 54283), fastapi **≥0.133** |
| aiohttp and friends | aiohttp **≥3.14.4** (CVE-2026-111064), multidict **≥6.9.1** (CVE-2026-104874), mako **≥1.4.2** (CVE-2026-102991), fsspec **≥2026.6.0** (CVE-2026-104851) |
| Auth libraries | authlib **≥1.9.0** (CVE-2026-96760), joserfc **≥1.7.4** (CVE-2026-102946), PyJWT **≥2.15.0** |
| pip / certifi / setuptools | pip **≥26.2.2** and certifi **≥2026.10.19** (GHSA-6q48-6c7w-9gw2), setuptools **≥84.1.0** (GHSA-xmj3-9gf7-h52w) |
| Other Python | pypdf **≥6.19.0** (CVE-2026-103000), snowflake-sqlalchemy **≥1.11.0** (CVE-2026-15736), opentelemetry-api **≥1.45.1** (CVE-2026-114603), urllib3 **≥2.8.0** |
| Node.js | **22.23.4** (October 2026 security release) |
| Images | CA trust store refresh and Python floors in the Docker ingestion constraints |

**Not included:** oauthlib 4.0.0 (CVE-2026-49264 / 49265). This line uses databricks-sql-connector 2.9.6, which caps oauthlib below 4; oauthlib stays at 3.3.1.

---

#### Fixes and CI

- The backported `semanticText` document tests now match the v1.6.0 source, so `ci (3.11/3.12, testQuick)` passes on this branch again ([#20676](https://github.com/datahub-project/datahub/pull/20676)).
- pytest capped below 10 in the Airflow and Prefect plugin setups; Grafana and Prometheus images pinned in the Grafana integration test ([#20783](https://github.com/datahub-project/datahub/pull/20783)).

---

**Full Changelog:** https://github.com/datahub-project/datahub/compare/v1.6.0.3...v1.6.0.4


## [v1.8.0](https://github.com/datahub-project/datahub/releases/tag/v1.8.0) {#v1-8-0}

Released on 2026-10-12 by [@datahub-release-bot[bot]](https://github.com/apps/datahub-release-bot).

### v1.8.0

#### Release Availability Date

22 Oct 2026

#### Requirements

- **CLI / Python SDK:** 1.7.0.14
- **Helm chart:** 1.1.8

Upgrade actions are in [Updating DataHub](https://docs.datahub.com/docs/how/updating-datahub#v180).

#### Highlights

- **OpenSearch 3.x.** Supported next to OpenSearch 2.x and Elasticsearch 8.x. The engine version is detected automatically. OpenSearch 3.x will not create new indexes with the `nmslib` kNN engine, and it enforces the 512-byte document-id limit on bulk writes.
- **Metrics and Semantic Models.** Charts, dashboards, and datasets can take a Metric as an upstream, with column-level lineage through metric upstreams. Metrics and Semantic Models are included in global search. The feature ships **off**. Set `METRICS_ENABLED=true` on GMS to show it.
- **Dark mode.** A dark theme is in this release and stays **off** until `THEME_DARK_MODE_ENABLED=true`. With that set, the toggle is under **Settings → Appearance**.
- **Structured Properties.** Creating, editing, and viewing a structured property is a page rather than a side drawer. Allowed values can be reordered, each with an optional description. Leaving the page with unsaved edits prompts before discarding them. The properties table adds **Type** and **Platforms** columns.
- **Data Products.** Data Products can nest under a parent Data Product. Data Products are filterable in global search. On upgrade, a one-time system update fills the asset-side `dataProducts` search field from stored membership so that filter matches existing members. It is on by default (`BOOTSTRAP_SYSTEM_UPDATE_DATA_PRODUCT_ASSETS_ENABLED=true`).
- **New ingestion sources.** [IBM/HCL Informix](https://docs.datahub.com/docs/generated/ingestion/sources/informix), [Monte Carlo](https://docs.datahub.com/docs/generated/ingestion/sources/montecarlo), and SQLMesh.

#### Product

- **Compliance forms** can be assigned to owners of a specific ownership type.
- **Deprecation date** input is editable.
- **Languages in public beta:** Japanese, Simplified Chinese, Traditional Chinese, and Russian.
- **Sidebars.** Domains, glossary, metrics, and documents sidebars can sort and filter. The home page Domains module lists up to 25 domains.
- **Views** can filter on structured properties.
- **Incidents** can be raised on ML models, ML features, ML feature tables, and schema fields.

#### Platform

- **Search document ids (Search V3).** Search V3 documents use a SHA-256 of the entity URN as `_id`. V2 indexes are unchanged. If an environment already wrote V3 documents under URL-encoded ids, hashed ids are not an in-place rewrite. Run RestoreIndices with `-a clean`, or reindex into a fresh index. A fill without clean leaves the old `_id` in place and the next update creates a duplicate.
- **GraphQL worker pool.** When `GRAPHQL_CONCURRENCY_SEPARATE_THREAD_POOL=true`, pool sizes no longer follow the node’s CPU count. Defaults are the 8-core sizes: core 40, max 800. The separate pool stays off by default.
- **AWS IRSA.** GMS keeps one process-wide default credentials provider, built once and closed on shutdown.
- **Timeseries reads.** Dataset profile, usage, and operations, and dashboard usage statistics, require the matching View privileges on Rest.li and OpenAPI as well as GraphQL.
- **Access tokens.** Creating a token with no expiry is disabled. Allowed durations default to 1 hour, 1 day, 7 days, 30 days, 90 days, 180 days, and 365 days. Tokens that already exist, including never-expiring ones, keep working.
- **Query SQL.** Reading a query, a view definition, or `topSqlQueries` requires **View Entity Queries** on a subject dataset, or the platform privilege **View All Queries**. On upgrade, policies that already grant View Entity Page are backfilled with both. A policy created after the upgrade that only grants View Entity Page does not reveal query SQL.

#### Ingestion

**New sources:** IBM/HCL Informix, Monte Carlo, SQLMesh.

**Connectors:**

- **Snowflake.** Logical tables in semantic views keep their stored casing. `preserve_column_case` keeps Snowflake’s column casing in field paths and column-level lineage. It is off by default. Turning it on changes every column’s `schemaField` URN.
- **BigQuery.** Sharing linked datasets, multi-column partition info, and dataset profiles for materialized views. The profiler lives in its own package.
- **Cube.** Cube views are ingested as Semantic Models. `emit_semantic_model_entities: true` emits first-class semantic model, metric, and semantic-model dataset entities. That path needs `METRICS_ENABLED=true`.
- **Dataplex.** Metadata Export API extraction.
- **Metabase.** Column-level lineage, model ingestion, and collection tags and containers.
- **MicroStrategy.** Project schema can be ingested as a Semantic Model.
- **Power BI.** Lineage for BigQuery `EXTERNAL_QUERY`.
- **SAP Analytics Cloud.** Column-level lineage to SAP Datasphere for DWC live models, and SAC to SAP Datasphere live-model lineage.
- **SAP Datasphere.** Calculated column formulas are written into the column description.
- **Sigma.** Dataset lineage is recovered from Sigma’s connection metadata. See Breaking Changes.
- **Kafka Connect.** SQL Server is a three-level platform. See Breaking Changes.
- **Looker.** Per-field explore usage from System Activity.
- **Airbyte.** Inactive connections can be ingested by opting in. Doris can ingest Iceberg tables in non-default catalogs.

**Ingestion infrastructure:**

- Connector support tiers are **Alpha**, **Beta**, and **GA**. The old names Certified, Incubating, and Testing are removed.
- SQL lineage timeout is configurable.
- Structured property settings can be ingested from the Python SDK.
- Stdin envelope secrets are registered for masking when they arrive.
- `confluent-kafka` is 2.15.1. A custom `oauth_cb` must return an absolute expiry time, not a lifetime in seconds.

#### Breaking Changes

Full actions are in [Updating DataHub](https://docs.datahub.com/docs/how/updating-datahub#v180).

- **Sigma ingestion.** Sigma Dataset lineage URNs are built from `connection_to_platform_map` rather than `chart_sources_platform_mapping`. Add the Sigma `connectionId` to that map with the `env` and `platform_instance` your warehouse connector used. Set `convert_urns_to_lowercase: true` if you want the previous spelling for those table names.
- **Structured property hard-delete.** An active structured property cannot be hard-deleted, and its `propertyDefinition` aspect cannot be deleted directly, until the property is soft-deleted. The UI does both steps. Automation that issued one hard delete must soft-delete, then hard-delete.
- **Timeseries read authorization.** API clients that read dataset profile, usage, or operations with only entity GET need **View Dataset Profile**, **View Dataset Usage**, or **View Dataset Operations**. Dedicated timeseries APIs also require **Get Timeseries Aspect API** when REST API authorization is enabled.
- **Role and group membership.** Adding a role (`roleMembership`) requires **Manage Policies**. Adding a group member requires **Edit Group Members**. Adding a group owner requires **Edit Owners**. When the acting user is the one being added, both require **Manage Users & Groups**. **Edit Entity** on a user is no longer enough to grant that user Admin.
- **Analytics API.** `POST /openapi/v2/analytics/datahub_usage_events/_search` requires **Analytics API access** or **Manage System Operations**. The in-app analytics dashboard still uses **View Analytics**.
- **Compliance form assignment.** `batchAssignForm`, `batchRemoveForm`, `createDynamicFormAssignment`, and writes that change which forms are on an asset, require **Manage Compliance Forms**. Completing an assigned form is unchanged.
- **Asset summary settings.** `updateAssetSettings` and writes to `assetSettings` require **Edit Entity** or **Manage Asset Summary** on the asset. OpenAPI and Rest.li still treat the write as a generic entity update, so **Manage Asset Summary** alone is not enough there.
- **Never-expiring access tokens.** Disabled unless `ACCESS_TOKEN_ALLOW_NO_EXPIRY=true`. Set `ACCESS_TOKEN_ALLOWED_DURATIONS` to change the allowed TTLs.
- **OpenAPI create is per URN.** A principal with only **Create Entity** cannot overwrite an existing entity through create or UPSERT. Grant **Edit Entity** to callers that update existing entities.
- **Domain-scoped create.** Domain-scoped Create and Edit policies are evaluated against the domains proposed on a new entity. A `domains` PATCH requires **Edit Entity**, and domain-scoped Edit must allow both the previous and the new domain membership.
- **Group member removal.** `removeGroupMembers` removes members who only have the legacy `groupMembership` aspect.
- **Documents.** The default Editor role no longer has **Manage Documents**. Editors can create, edit, and move documents, and can delete documents they own.
- **Password hashes.** Reading `corpUserCredentials` requires **Manage User Credentials**.
- **Kafka Connect.** SQL Server sink URNs gain a `dbo` schema when `schema.name` is unset (`database.table` becomes `database.dbo.table`). A SQL Server source dataset with no resolvable schema is dropped with a warning. Oracle JDBC sinks emit `schema.table`.
- **Elasticsearch ingestion.** `acryl-datahub[elasticsearch]` requires `opensearch-py` 3.x. The 3.x client still talks to OpenSearch 2 clusters.
- **Great Expectations SQL profiler.** Removed. The SQLAlchemy profiler is the only SQL profiler. `profiling.method` and the `acryl-datahub[profiling-ge]` extra are gone. This does not affect the Great Expectations integration that ingests GX validation results.
- **MySQL, MariaDB, Doris, and TiDB profiling limits.** `profiling.profile_table_row_limit` and `profiling.profile_table_size_limit` are enforced. They were previously accepted and ignored. Both still default to unset on these sources.
- **`sql-queries`.** A run where every input line is unparseable, or every query fails, exits non-zero. `enable_lazy_schema_loading` is removed. Report fields `num_queries_processed_sequential` and `num_temp_tables_detected` are renamed.
- **Python SDK circuit breakers.** `Assertion` and `Operation` clients take `graph=` instead of `transport=`. GraphQL errors raise `GraphError`.
- **Connector support status names.** `SupportStatus.CERTIFIED`, `INCUBATING`, and `TESTING` are removed. Use `GA`, `BETA`, and `ALPHA`.
- **Python extras.** `notion`, `confluence`, `unstructured`, and `datahub-documents` require Python 3.11+ and are no longer installed by `acryl-datahub[all]`.
- **Kafka OAuth callbacks.** Since `confluent-kafka` 2.13, the second value returned by `oauth_cb` is an absolute expiry in epoch seconds. A callback that returns a lifetime such as `3600` now looks already expired.
- **Search indexing startup.** GMS refuses to start when it consumes MCLs and both UI indexing paths are off (`PRE_PROCESS_HOOKS_UI_ENABLED=false` and `PRE_PROCESS_HOOKS_REPROCESS_ENABLED` unset or false).
- **pgQueue idle sleep.** `DATAHUB_PGQUEUE_EMPTY_POLL_SLEEP_MS` and `DATAHUB_PGQUEUE_MCL_EMPTY_POLL_SLEEP_MS` are removed. Use the new min and per-topic max settings. pgQueue maintenance intervals must divide the clock (for example 15 minutes, not 7).
- **OpenAPI token recipes.** `get_token` is a typed object and cannot be combined with `token` or `bearer_token`.
- **Actions Kafka.** A pipeline whose Kafka source cannot connect stops, and the actions process exits, instead of staying up while consuming nothing.
- **Log line format.** `datahub-frontend`, `datahub-upgrade`, and GMS log lines no longer include the source line number.

#### Deprecations

- **OpenAPI v2 entity and relationship APIs** (`/openapi/v2/entity`, `/openapi/v2/relationship`) are deprecated in favor of `/openapi/v3/entity` and `/openapi/v3/relationship`. Timeseries, platform entity ingest, and timeline under v2 are not deprecated by this.
- **`semanticModelInfo.datasets`.** Membership is stored on the member. Datasets use `semanticModelProperties.semanticModel`. Metrics use `metricInfo.semanticModel`. Re-ingest Semantic Models after upgrade so metric-to-dataset lineage is populated. It is missing between the upgrade and that ingest.

#### Security

- Spring Framework 7.0.9, Spring Boot 4.0.8, Spring Security 7.0.7.
- Apache Parquet 1.18.1 (CVE-2026-73334).
- Apache Log4j 2.25.5 (CVE-2026-49844).
- Logback 1.5.38 (CVE-2026-9828, CVE-2026-10532).
- Apache Thrift `libthrift` 0.24.0 (CVE-2026-48586).
- pac4j 6.5.8 and play-pac4j 13.0.3 (CVE-2026-82461 through CVE-2026-82465).
- `acryl-datahub` no longer caps `setuptools`, so it installs alongside `setuptools>=83` (CVE-2026-59890).

#### Known Issues

None recorded in the v1.8.0 upgrade notes.


## [v1.6.0.3](https://github.com/datahub-project/datahub/releases/tag/v1.6.0.3) {#v1-6-0-3}

Released on 2026-09-25 by [@david-leifker](https://github.com/david-leifker).

### DataHub v1.6.0.3

Patch release for the **v1.6.0 LTS** line. Focus is security and authorization hardening, plus a few ingestion and platform fixes.

**Full diff:** https://github.com/datahub-project/datahub/compare/v1.6.0.2...v1.6.0.3

---

#### Operator notes

- **Python 3.11 is required** on this hotfix line (ingestion CLI/images and related packages). Python 3.10 is no longer supported for v1.6.0.x ([#19703](https://github.com/datahub-project/datahub/pull/19703)).
- **SecretService caller guard** defaults to `ENFORCE`. Secret encrypt/decrypt now requires an `OperationContext`; misconfigured callers fail closed instead of silently succeeding ([#17995](https://github.com/datahub-project/datahub/pull/17995)).
- **Opt-in frontend security headers.** Set `DATAHUB_SECURITY_HEADERS_FRAME_OPTIONS`, `DATAHUB_SECURITY_HEADERS_CONTENT_TYPE_OPTIONS`, and/or `DATAHUB_SECURITY_HEADERS_REFERRER_POLICY` to emit `X-Frame-Options`, `X-Content-Type-Options`, and `Referrer-Policy`. Unset vars omit those headers ([#19848](https://github.com/datahub-project/datahub/pull/19848)).

---

#### Security

Dependency floors and library bumps, including:

| Area | Fix |
| --- | --- |
| Snowflake connector | Floor raised to **4.7.3** (CVE-2026-15925, plus 4.7.1/4.7.2 TLS SAN regression for account locators with `_`) |
| aiohttp | **3.14.3** (CVE-2026-69244 / 59881 / 69243) |
| pip | **26.2+** (CVE-2026-13346) |
| click | **≥8.3.3** (CVE-2026-7246) |
| deepdiff | **≥8.6.2** (CVE-2026-33155) |
| unstructured | **0.24.1** (CVE-2026-71428) |
| libthrift | **0.24.0** (CVE-2026-48586) |
| MariaDB Connector/J | **2.7.14+** (CVE-2026-55856/557/558) |
| Bouncy Castle | **1.86** |
| Wolfi actions image | `WOLFI_PKG_REFRESH` bump (CVE-2026-85091 / zlib) |
| Java stack | Spring Framework **7.0.9**, Boot **4.0.8**, Security **7.0.7**; Jackson **2.22.x**; Parquet **1.18.1**; JJWT **0.13.0**; httpclient5, OTel, GitPython, cryptography / pyOpenSSL, anyio, soupsieve |

Also: setuptools **≥83** is allowed so consumers can take CVE-2026-59890 ([#19601](https://github.com/datahub-project/datahub/pull/19601)).

---

#### Authorization and secrets

- `patchEntity` / `patchEntities` authorize against the **URN’s entity type**, not the client-supplied `entityType` argument ([#19872](https://github.com/datahub-project/datahub/pull/19872)).
- **Manage User Credentials** is required to write `corpUserCredentials` (GraphQL, OpenAPI, Rest.li) ([#19967](https://github.com/datahub-project/datahub/pull/19967)).
- Asset settings, compliance form assignment, and raw analytics search require the intended privileges ([#19750](https://github.com/datahub-project/datahub/pull/19750)).
- `getSecretValues` no longer fails the whole batch when one secret cannot be decrypted ([#19539](https://github.com/datahub-project/datahub/pull/19539)).

---

#### Features

- **`semanticText` aspect** — optional curated text used as the embedding source for semantic search, instead of the entity’s full body ([#18654](https://github.com/datahub-project/datahub/pull/18654)).

---

#### Ingestion

- **confluent-kafka** raised to **2.15.1**.
- urllib3 2.x (needed by unstructured 0.24.1); vcrpy **≥8.2.0** for aiohttp 3.14 compatibility.

---

**Full Changelog:** https://github.com/datahub-project/datahub/compare/v1.6.0.2...v1.6.0.3

