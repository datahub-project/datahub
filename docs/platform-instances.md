# Working With Platform Instances

DataHub's metadata model for Datasets supports a three-part key currently:

- Data Platform (e.g. urn:li:dataPlatform:mysql)
- Name (e.g. db.schema.name)
- Env or Fabric (e.g. DEV, PROD, etc.)

This naming scheme unfortunately does not allow for easy representation of the multiplicity of platforms (or technologies) that might be deployed at an organization within the same environment or fabric. For example, an organization might have multiple Redshift instances in Production and would want to see all the data assets located in those instances inside the DataHub metadata repository.

**Note**: While platform instances provide one solution to this problem it comes with trade-offs with respect to immutability. DataHub also offers alternative approaches for organizing and managing multiple platform instances. See the [Alternative Approaches](#alternative-approaches) section below for more information.

As part of the `v0.8.24+` releases, we are unlocking the first phase of supporting Platform Instances in the metadata model. This is done via two main additions:

- The `dataPlatformInstance` aspect that has been added to Datasets which allows datasets to be associated to an instance of a platform
- Enhancements to all ingestion sources that allow them to attach a platform instance to the recipe that changes the generated urns to go from `urn:li:dataset:(urn:li:dataPlatform:<platform>,<name>,ENV)` format to `urn:li:dataset:(urn:li:dataPlatform:<platform>,<instance.name>,ENV)` format. Sources that produce lineage to datasets in other platforms (e.g. Looker, Superset etc) also have specific configuration additions that allow the recipe author to specify the mapping between a platform and the instance name that it should be mapped to.

## ⚠️ Critical: URN Immutability

**DataHub URNs are immutable identifiers that must remain unchanged once assigned to an entity.** This immutability is fundamental to maintaining data integrity, lineage tracking, and consistent references throughout the system. Once a URN is created, it should never be modified, even if the underlying data asset's attributes change.

### The URN Immutability Challenge

Many organizations face a critical challenge: **URNs serve dual purposes** - they are both internal system identifiers AND visible user-facing identifiers in the DataHub UI. This creates a conflict when organizational taxonomy changes (domains, products, systems) because:

1. **Orphaned Assets**: When URNs change, all metadata added outside of ingestion (descriptions, tags, lineage, ownership) associated with the old asset
2. **Integration Disruption**: Downstream applications and integrations that rely on specific URNs break
3. **User Confusion**: URNs visible in the UI become outdated and misleading
4. **Operational Overhead**: Teams must migrate all references to new URNs

### Solution: Separate Technical Identifiers from Business Context

When establishing platform instance naming conventions, it is crucial to choose names that are:

- **Intrinsic to the data**: Based on stable, inherent properties of the data asset
- **Not subject to change**: Avoid names that might change due to organizational restructuring, technology migrations, or operational changes
- **Consistent across all ingestion sources**: The same platform instance name must be used consistently across all recipes to ensure URN alignment

<p align="center">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/platform-instances-for-ingestion.png"/>
</p>

## Naming Platform Instances

When configuring a platform instance, choose an instance name that is understandable and will be stable for the foreseeable future. e.g. `core_warehouse` or `finance_redshift` are allowed names, as are pure guids like `a37dc708-c512-4fe4-9829-401cd60ed789`. Remember that whatever instance name you choose, you will need to specify it in more than one recipe to ensure that the identifiers produced by different sources will line up.

### Best Practices for Platform Instance Naming

To ensure URN immutability and long-term stability, platform instance names should be **technical identifiers** that are intrinsic to the infrastructure, not business concepts. Use DataHub's built-in features for domains, ownership, and business context.

**✅ Good Examples:**

- **Infrastructure identifiers**: `us-east-1-cluster-1`, `eu-west-2-cluster-2`
- **Technical naming**: `primary-redshift`, `secondary-mysql`, `analytics-snowflake`
- **GUIDs/UUIDs**: `a37dc708-c512-4fe4-9829-401cd60ed789`
- **Infrastructure codes**: `rds-prod-001`, `redshift-analytics-01`

**❌ Avoid These Patterns:**

- **Organizational taxonomy**: `company.domain.product.system` (domains, products, systems change)
- **Business domain names**: `customer_data_warehouse`, `finance_redshift` (use DataHub domains instead)
- **Ownership references**: `john_warehouse`, `sarah_analytics` (use DataHub ownership features)
- **Version numbers**: `redshift_v2`, `mysql_8_0` (use DataHub's versioning capabilities)
- **Temporary indicators**: `temp_warehouse`, `migration_db`
- **Technology migration names**: `legacy_mysql`, `old_redshift` (use DataHub tags instead)

**Key Principles:**

1. **Technical focus**: Use infrastructure-level identifiers, not business concepts
2. **Stability**: Choose names that reflect permanent technical characteristics
3. **Consistency**: Use the same naming pattern across all platform instances
4. **Uniqueness**: Ensure each platform instance has a unique identifier
5. **Separation of concerns**: Use DataHub's domain and ownership features for business context

**Note**: Business context like domains, ownership, data classification, and technology migration status should be managed through DataHub's dedicated features (domains, ownership, tags, etc.) rather than embedded in the platform instance name. Environment information is best handled by tags instead of fabric type which allows for promotion over time, and versioning should use DataHub's versioning capabilities.

## Enabling Platform Instances

Read the Ingestion source specific guides for how to enable platform instances in each of them.
The general pattern is to add an additional optional configuration parameter called `platform_instance`.

e.g. here is how you would configure a recipe to ingest a mysql instance that you want to call `primary-mysql`

```yaml
source:
  type: mysql
  config:
    # Coordinates
    host_port: localhost:3306
    platform_instance: primary-mysql
    database: dbname

    # Credentials
    username: root
    password: example

sink:
  # sink configs
```

## Automatic Platform Instance Resolution

A platform instance only lines up when every recipe that refers to a server uses the same instance
name. Sources that only see a server from the outside, such as a BI tool or a Spark job, have
needed their own mapping from connection to instance, repeated in each recipe. Automatic
resolution removes that mapping: the connector that ingests a server records which instance its
connection belongs to, and the other sources look it up.

### How it works

When a producer connector runs, it **claims** its connection. A claim says "this server belongs to
platform instance `X` in env `Y`". A recipe without a `platform_instance` claims no instance;
DataHub only records that it reaches the server. Claims are stored in DataHub as `dataPlatformConnection` entities. When a consumer meets a connection that its own recipe maps
to no instance, it looks the connection up in the claims and builds dataset URNs with the claimed
instance.

A claim is keyed on the platform and the server's address, written as a connection namespace such
as `postgres://pg.internal:5432`. The address is normalized the same way on both sides: the host
is lowercased, a trailing dot is dropped, an IPv6 address is written in its short form, the
platform's default port is filled in, the hosts of a multi-host address are sorted, and
credentials, the database name and URL parameters are dropped. So these forms all resolve to the
same claim:

```text
pg.internal
PG.internal:5432
jdbc:postgresql://pg.internal:5432/app?user=etl
postgres://pg.internal:5432/billing
```

A platform instance is the whole server, so one claim covers every database on it. Dataset names
already tell the databases apart.

A Redshift cluster is keyed on its full endpoint, which includes the AWS account, so two accounts
with a cluster of the same name in the same region do not collide. Redshift also claims the shorter
`redshift://<cluster>.<region>:<port>` form that OpenLineage uses.

Athena is keyed on its AWS account and region, `athena://<region>:<account>`, the key a consumer
builds from an Athena ARN. Athena also claims its region endpoint, `athena.<region>.amazonaws.com`,
which is all a JDBC URL or an OpenLineage namespace carries. Every account in a region shares that
endpoint, so when two accounts in one region use different platform instances, the endpoint is
treated as a disagreement and does not resolve; the account keys still do. Athena reads its account with `sts:GetCallerIdentity`, through the same AWS session its queries
use, so a role set in `aws_role_arn` or in `options.connect_args` is followed. If that call is not
allowed, Athena claims nothing. The claim follows the region the connection queries in, including
`options.connect_args.region_name`. A recipe on an S3 Tables catalog claims nothing: its platform
instance names that catalog, not the account.

Consumers fetch the claims from `GET /openapi/v3/platform-instances/snapshot`, where each
connection appears as a SHA-256 of its platform and namespace. The hash is a lookup key, not a
privacy control: host names are easy to guess, and the claim itself stores the namespace in plain
text, readable by anyone who can read the entity. READ on `dataPlatformConnection` therefore shows
which servers DataHub ingests and their addresses, as reading the ingestion recipes would; grant it
to the same people.

Each claim is served only to a caller with READ on its `dataPlatformConnection` entity. A token whose
READ names particular connections, or excludes some, gets the claims it may read, and the response
says claims may be missing; for a token limited to particular connections it says so whether or not
any are. Their connections do not resolve, and a producer does not release or
retire them; its run report says `Platform instance claims may not be readable`.

### Producers: who claims

| Source                                                                     | What it claims                                                   |
| -------------------------------------------------------------------------- | ---------------------------------------------------------------- |
| SQLAlchemy-based sources configured with `host_port` (Postgres, MySQL ...) | The server address. Postgres, MySQL and Oracle add a server id   |
| Snowflake                                                                  | The account, under its account URL, org-account name and locator |
| Redshift                                                                   | The cluster endpoint                                             |
| Glue                                                                       | The account's Data Catalog in its region                         |
| Unity Catalog                                                              | The workspace URL, with the metastore id                         |
| Kafka                                                                      | The bootstrap servers and every broker the cluster advertises    |
| Athena                                                                     | The AWS account and region, and the region's endpoint            |

Claiming is on by default and is turned off with `claim_platform_instance_connections: false`. A
run reports its claims through the recipe's DataHub connection (the `datahub-rest` sink or
`datahub_api`), never through a Kafka or file sink, so a recipe that has neither claims nothing.
A recipe must also set `pipeline_name`: a claim records the pipelines that present it, which is
what lets it follow a recipe and be retired later. Ingestion sources created in the UI have one. A
`--dry-run` or `--preview` run claims nothing. The run report lists the claims written, unchanged,
conflicting and retired. Only a claim someone has to fix is a run warning: one that could not be
written or was refused, a recipe that a manual claim overrides, and two servers sharing one
instance. The other outcomes, such as a disagreement the claim already settles or a local address
left unclaimed, are infos.

Environment variables in a recipe are expanded before the connector starts, so a claim uses the
real address, not `${VAR}`.

The server id is a fingerprint: an identity that survives a change of address. Reading it needs
a grant on some platforms; without it the claim is still made, and the run report says why it has
no fingerprint.

| Platform | Server id                       | Grant                                              |
| -------- | ------------------------------- | -------------------------------------------------- |
| Postgres | The cluster's system identifier | `pg_monitor`                                       |
| Oracle   | The database id                 | `SELECT` on `V_$DATABASE` or `SELECT_CATALOG_ROLE` |

MySQL has none: its server UUID names one node, so replicas behind one endpoint would look like
different servers.

A shared fingerprint never merges two claims on its own. It is recorded for an operator to confirm
a match later.

### Consumers: who resolves

| Source               | Setting                                                                         |
| -------------------- | ------------------------------------------------------------------------------- |
| Tableau              | `resolve_platform_instances_from_registry` (default `true`)                     |
| LookML               | `resolve_platform_instances_from_registry` (default `true`)                     |
| Spark (acryl-spark)  | `spark.datahub.metadata.dataset.resolvePlatformInstancesFromRegistry` (`true`)  |
| OpenLineage endpoint | `DATAHUB_OPENLINEAGE_RESOLVE_PLATFORM_INSTANCES_FROM_REGISTRY` (default `true`) |

An instance configured in the consumer's own recipe always wins, unless the recipe sets
`registry_overrides_config: true`. The consumer compares it with the claim and shows a disagreement
as a drift warning in the run report. A consumer that does not set `env` itself takes the claim's
env, so resolved upstreams can move from `PROD` to the env of the recipe that claimed the server.

LookML reads each connection's host from the Looker API, so a connection it maps in
`connection_to_platform_map` is resolved and checked for drift only when the recipe has `api`
credentials. Without them the mapping is used as it is.

Tableau reads the database servers to learn each table's host. When it reads them only for the
registry and the read fails, the run continues without resolving from the registry and reports a
warning.

A consumer reads the claims once per run (Spark: when the application starts, then every 15 minutes).
If DataHub cannot be reached, URNs are built exactly as before.

The run report names a connection that did not resolve, or that drifted, by the consumer's own
name for it, such as a Tableau database id or a Looker connection name, never by its address: a
server address can carry a user name or password, and no reading tells them from a host in every
address.

A connection can name several servers, such as a Kafka bootstrap list or a PostgreSQL failover URL.
It resolves through the servers in the list that are claimed, if they agree on the instance and env.
A server nobody claimed is ignored, and one whose claim is disputed but still resolves counts like
any other. The list does not resolve when the claim of any server in it is off, or when the token
may not read one of the servers: grant it READ on every `dataPlatformConnection` to avoid that.

Each claim records the version of the key rules that built it. When a consumer runs a CLI whose
rules differ from the producer's, the run report counts those claims under
`claims_from_other_normalizer`, since the consumer may build another key for the same server. Run
the producing and consuming pipelines with the same CLI version to clear it.

When a release changes the key rules, each producer claims its server under the new key on its next
run. The claim under the old key is released, retired, and stops resolving after the retired-claim
TTL. No recipe reports a manual claim or an alias, so they stay under the old key; make them again after
such a release.

### When claims disagree, change or go away

- **Two recipes, same server, same instance.** The second recipe joins the claim. Splitting one
  server's tables across several recipes for horizontal scaling works this way.
- **Two recipes, same server, same instance, different env.** The claim drops its env, so each
  consumer keeps the env of its own recipe, and the runs report `Platform instance claim env differs`.
- **Two recipes, two servers behind one address, same instance.** The claim resolves to that
  instance, which both recipes' tables already use, and the joining recipe's run reports
  `Two servers use the same platform instance` on every run. Tables with the same name and env
  on the two servers overwrite each other in DataHub; give each server its own
  `platform_instance`. The claim records each recipe's server. If one of them still ingests the address
  but changes or drops its instance, the claim turns off for as long as they disagree and read
  different servers. A recipe that stops ingesting the address is released and takes its server
  with it.
- **Two recipes, same server, different instances.** A server should have one platform instance.
  The claim lists the second recipe as a conflict, and every run of either recipe reports
  `Platform instance differs between recipes`. Ingestion is not affected. A claim that has already
  resolved keeps its instance: consumers already use it, and a new recipe, a test source or a
  one-off run must not turn their lineage into ghosts. The other recipe's tables are not matched
  until the recipes agree, and consumers that resolve through the claim list the connection under
  `disputed_connections` in their run report, so whoever owns that lineage can see why. A claim that has never resolved with every recipe agreeing, such as one
  a disagreeing recipe took over while another still disagrees, does not resolve: consumers build
  URNs exactly as they would without the registry and report the connection as conflicted, naming
  the recipes and their instances. The conflict ends once the recipes agree, or once one of them
  stops ingesting the server. A manual claim resolves regardless. Which recipe's instance a
  disputed claim keeps depends on which recipe claimed the server first, so give every recipe
  that ingests a server the same instance, or pin it with a manual claim.
- **Two recipes, two servers behind one address, different instances.** Two networks can reuse one
  private host name, and every AWS account in a region uses the same Athena endpoint. When the
  recipes' server fingerprints show this, no recipe wins: the claim turns off, even if it has
  resolved before, because either instance would be wrong for the other server's tables. It resolves
  again as soon as the recipes report the same server or the same instance.
- **A server is rebuilt or replaced behind its address.** Nothing changes when one recipe ingests it,
  or when every recipe uses the same instance. When recipes disagree on the instance and only some
  have run since, DataHub cannot tell the new server from a second one, so the claim turns off until
  the others run. If a recipe is paused, release it or pin the server with a manual claim.
- **The recipe that claimed first has the wrong instance**, for example a test source, or a recipe
  that a new one with the right instance was meant to replace. Its claim keeps resolving, so the
  other recipe's tables resolve to the wrong instance. Fix the instance in the recipe that claimed
  first, or remove it: once it stops ingesting the server, the recipe with the right instance takes
  the claim over on its next run. Deleting a recipe without a last run leaves it on the claim;
  `datahub platform-instance release <address> --pipeline <name>` takes it off and hands the claim
  over at once. To pick the right instance whatever the recipes say, write a manual claim (below).
- **A recipe changes its `platform_instance` or `env`.** When that recipe is the only one on the
  claim, the claim follows it on its next run, and keeps resolving even if another recipe
  disagrees with it. When other recipes share the claim, it is listed as
  a conflict until they agree again; once every recipe on the claim has changed, the last one moves
  it and the others join on their next run.
- **A recipe stops ingesting a server**, or turns claiming off. Its claim is released. When no
  recipe presents it any more, the claim is retired. A retired claim still resolves unless a recipe that reaches the server
  disagrees with it, so consumers that still see the old
  address keep matching, and a later active claim replaces it. A retired claim that has not been
  written for 90 days stops resolving; set `PLATFORM_INSTANCE_REGISTRY_RETIRED_CLAIM_TTL_DAYS` on
  GMS to change that, or `0` to keep them.
- **A recipe is deleted without a last run.** Nothing releases its claim, so it stays on it, and a
  disagreement with it lasts. Remove it with
  `datahub platform-instance release <address> --pipeline <name>`. When it was the last recipe
  holding the claim and the recipes that disagreed with it agree with each other, the claim becomes
  theirs at once.
- **A recipe drops its `platform_instance`.** When it is the only recipe on the claim, the claim is
  withdrawn, so consumers stop resolving the old one and another recipe may claim
  the server. When other recipes make the claim, no instance counts as a different instance: the
  recipe is listed as a conflict, and the claim keeps resolving only if it already did.
- **A recipe without a `platform_instance` ingests a server nobody has claimed.** DataHub records the
  recipe on a claim that resolves to nothing, so consumers build URNs without an instance as before.
  If another recipe later claims the server with an instance, for example a test source, the two
  disagree and the claim stays off, so lineage to the first recipe's tables keeps working. It
  resolves once both recipes use the same instance, or once the recipe without one is released. The
  first recipe has to run once after you upgrade for DataHub to know about it.
- **An operator soft-deletes a claim.** Consumers stop resolving it and connectors do not claim it
  again. Hard-delete it to let the next run claim the address anew.

**Fixing a recipe's instance.** Change `platform_instance` in the recipe that set it, rather than
creating a new recipe. The recipe keeps its `pipeline_name`, so when it is the only recipe on the
server, its next run moves the claim and the server keeps resolving. A recipe run from the UI is
named after its ingestion source unless it sets a `pipeline_name`, so edit that source rather than
creating another one. If you do create a new recipe, the old one still holds the claim and the new
one is listed as a conflict, so the server keeps resolving to the old instance. Take the old recipe
off with `datahub platform-instance release <address> --pipeline <old name>`, which hands the claim
to the new one at once. Or, before deleting the old recipe, give it one last run without that server
or with `claim_platform_instance_connections: false`; the new recipe's next run then takes the claim
over. Either way, changing the instance also changes the URNs of
the recipe's own datasets; see the URN immutability section at the top of this page.

A claim written by hand (origin `MANUAL`) takes precedence over claims made by connectors: a
connector's claim never replaces it, even a retired one. Every recipe that reaches the server is
still listed on it with the instance it uses, so you can see who disagrees. Make one with the Python SDK, which
computes the connection's key the way connectors do:

```python
from datahub.ingestion.connection_registry.claims import ConnectionClaim
from datahub.ingestion.connection_registry.namespace import make_connection_key
from datahub.ingestion.graph.client import get_default_graph

key = make_connection_key("db.example.com:5432", platform="postgres")
assert key is not None
with get_default_graph() as graph:
    change = graph.claim_platform_instance_manually(
        ConnectionClaim(key=key, instance="core", env="PROD")
    )
```

`graph.unclaim_platform_instance(key.urn)` hands a manual claim back to the recipes that ingest
the server. When the only ones left disagreed with the manual claim but agree on one instance among
themselves, the claim moves to theirs. When no recipe ingests the server, the claim is withdrawn: it
resolves like no claim, and the next recipe that ingests the server claims it. Both calls answer
with the claim as it is after the write.

### Who writes claims

DataHub decides and writes every claim. A connector reports what its run read to
`POST /openapi/v3/platform-instances/runs`, and DataHub applies the rules above and answers with
what it did, which the run report shows. Writing the `dataPlatformConnectionInfo` aspect directly
is refused, so no client can store a claim that breaks these rules.

- Reporting a run needs the **Edit Entity** privilege on each connection it claims or releases, or
  **Create Entity** for one with no claim yet. Grant them on the `dataPlatformConnection` entity
  type to the ingestion token.
- A manual claim, `unclaim`, an alias and `datahub platform-instance release` also need **Manage
  Metadata Ingestion**: each overrides what a recipe says about a server.
- A pipeline on a claim is tied to the user or token that last reported it. Changing or releasing
  it with another one needs **Manage Metadata Ingestion**, so a token cannot take over a pipeline
  name another team's token reports. Running a recipe with a new token therefore needs that
  privilege once, or a release of the old pipeline first; until then its run warns
  `Platform instance claim not authorized` and says so.
- Deleting a claim, or soft-deleting or restoring it, needs **Manage Metadata Ingestion**.

`GET /openapi/v3/platform-instances/claims` lists the claims the caller may read, with what
consumers do with each (resolves, resolves while disputed, conflicted or withdrawn), and its
`participants`: every recipe that reaches the server, with its instance and env, the server it read,
who last reported it and on which day, and whether it holds the claim. Filter it with
`pipeline` and `platforms`, or read one connection with `connection=<urn>`. Adding
`includeRemoved=true` includes soft-deleted claims and needs **Manage Metadata Ingestion**. The `datahub platform-instance` CLI reads it.

### Inspecting claims

```shell
# Every claim, with its instance, env, state and the pipelines that present it
datahub platform-instance list

# The key a consumer builds for an address, and the instance it resolves to
datahub platform-instance resolve "jdbc:postgresql://pg.internal:5432/app"
```

When `resolve` reports that an address is not claimed, compare its namespace with `list`: the
producer usually reaches the same server under another host name or port. See
[the CLI reference](./cli.md#platform-instance).

### Manual claims

An admin can claim a server by hand, for a connector that cannot reach DataHub or for a server
whose recipes disagree on the instance when you know which one is right:

```shell
datahub platform-instance claim pg.internal --platform postgres --instance orders_prod
```

A manual claim outranks recipes and resolves even while they disagree. Recipes that were on the
claim when you made it stay listed on it, and recipes that use its instance and env join it, so
`datahub platform-instance unclaim <address>` hands the claim back to those that use its instance. If
none does but the recipes on it agree on another instance, the claim becomes theirs. Otherwise
`unclaim` withdraws the claim: it resolves like no claim, and the next recipe to run claims the server
again. A recipe that first reaches the server after the manual claim, with another instance, is
rejected with a warning and is not listed, so `unclaim` cannot hand the claim to it. Use
`--no-instance` to state that the server's datasets have no platform instance.

### Aliases: one server, several addresses

A consumer can reach a server through an address no recipe uses, for example Spark connecting
through a load balancer while the recipe connects to the primary. The two addresses produce
different keys, so the consumer finds no claim. Add an alias:

```shell
datahub platform-instance alias add pg-lb.prod:5432 --to pg.internal:5432 --platform postgres
```

An alias points at the server's claim and resolves to that claim's current instance and env, so it
follows a renamed instance. A server can have any number of aliases, and each address can be an
alias of one server. An alias cannot replace a claim a recipe or an operator still holds, but it can take
over a retired one that no recipe is on. It cannot point at another alias. An alias whose server has no claim any more resolves to nothing,
and `datahub platform-instance list` still shows it. A connector that later claims an alias's address for an instance is rejected and says so
in its report, and a manual claim of it is refused; remove the alias with
`datahub platform-instance alias remove <address>` first. A recipe with no instance leaves it alone.

### Known limitations

- **One instance per server address.** Every database on a server resolves to the same instance.
  Two recipes that give different instances to databases of the same server conflict: the claim
  keeps the first recipe's instance, so the second recipe's tables are not matched until the
  recipes agree or a manual claim pins the server.
- **Different addresses do not match on their own.** A consumer that reaches a server through a
  DNS alias, a load balancer, a private endpoint or another port finds no claim. Add an
  [alias](#aliases-one-server-several-addresses), or map the instance in the consumer's recipe.
- **Local addresses are not claimed.** A source connecting through `localhost`, a loopback IP or `host.docker.internal`
  claims nothing for it, because that address means a different server on every machine. The run
  report notes it.
- **A Tableau server without a port resolves at the default port.** Tableau looks a server up at
  the port it reports for it. When Tableau reports none, it uses the platform's default port; for
  a server on another port, add an alias for the host or map the instance in the Tableau recipe.
- **Platforms without platform instances need no claim.** BigQuery, Dataplex and SnapLogic never
  put a platform instance in their dataset URNs; BigQuery uses the project id as the top-level
  container instead. A consumer that finds no claim for them builds the right URN already.
- **Object stores have no server address to claim.** S3, GCS, Azure Blob Storage and Delta Lake
  tables are identified by path, not by a server. Map their instance in the consumer's recipe, for
  Spark with `path_spec_list`.
- **Consumers see changes after a refresh.** DataHub refreshes the claims it serves every 60
  seconds (`PLATFORM_INSTANCE_REGISTRY_CACHE_REFRESH_INTERVAL_SECONDS`), so a new claim or alias
  reaches a consumer on its next run, or Spark within 15 minutes.

## Alternative Solutions to URN Immutability Challenges

Instead of changing URNs when organizational taxonomy evolves, DataHub provides several alternative approaches that maintain URN immutability while enabling flexible business context management:

### Recommended Approach: Separate Technical from Business Context

The most effective solution is to design your platform instance naming to be **technically stable** while using DataHub's metadata features for **business context**:

1. **Use Stable Technical Identifiers**: Design platform instance names that won't change

   - ✅ `us-east-1-cluster-001`, `anomalo-prod-01`, `primary-redshift`
   - ❌ `company.domain.product.system` (changes when taxonomy evolves)

2. **Leverage DataHub's Business Context Features**:
   - **Data Products**: Group related assets for business purposes
   - **Tags and Custom Properties**: Add flexible metadata that can be updated
   - **Glossary Terms**: Associate business concepts with technical assets
   - **Domains**: Use DataHub domains for business domain classification

## Detailed Alternative Approaches

DataHub offers several organizational concepts that can complement or serve as alternatives to platform instances:

### Data Products

**Data Products** group related data assets for business purposes, following data mesh principles:

- **Domain-Oriented**: Owned by specific business teams
- **Cohesive Units**: Related assets (tables, dashboards, pipelines) managed together
- **Business Context**: Focus on business value and consumer needs
- **Cross-Platform**: Can span multiple platform instances

**Example Data Product**:

```
Customer Analytics Data Product
├── Tables from Redshift Cluster 1
├── Tables from Snowflake Analytics
├── Dashboards from Looker
└── Pipelines from Airflow
```

### Additional Metadata Management Approaches

DataHub offers several other ways to handle organizational context without changing URNs:

#### Tags and Labels

- **Purpose**: Add flexible metadata context without changing URNs
- **Use Cases**:
  - Tag datasets with organizational context (domain, product, system)
  - Add environment-specific labels
  - Mark migration status or legacy systems
- **Benefits**: Flexible, searchable, and can be updated without URN changes
- **Example**: Tag a dataset with `domain.voice`, `product.billing`, `system.anomalo`

#### Custom Properties

- **Purpose**: Add structured metadata to entities
- **Use Cases**:
  - Store organizational taxonomy as structured data
  - Add infrastructure-specific metadata
  - Track business context that changes over time
- **Benefits**: Structured data that can be queried and filtered
- **Example**: Add custom property `org_domain: "voice"` that can be updated when domain changes

#### Glossary Terms and Business Context

- **Purpose**: Associate business meaning with technical assets
- **Use Cases**:
  - Link datasets to business concepts
  - Associate platform instances with business domains
  - Create business-friendly groupings
- **Benefits**: Bridges technical and business perspectives
- **Example**: Associate datasets with glossary term "Customer Billing" that can be renamed without affecting URNs

#### Search and Discovery Features

- **Purpose**: Find and organize assets without changing URNs
- **Use Cases**:
  - Search by organizational tags
  - Filter by custom properties
  - Use saved searches for common organizational queries
- **Benefits**: Flexible discovery without structural changes

#### DataHub Actions and Automation

- **Purpose**: Automate metadata management
- **Use Cases**:
  - Auto-tag datasets based on organizational context
  - Automatically assign ownership based on business rules
  - Sync metadata across platform instances
- **Benefits**: Reduces manual effort and ensures consistency

### Comparison of Approaches

| Approach               | URN Impact  | Flexibility | Complexity | Best Use Case                               |
| ---------------------- | ----------- | ----------- | ---------- | ------------------------------------------- |
| **Platform Instances** | Changes URN | Low         | Low        | Technical differentiation needed in URNs    |
| **Data Products**      | No change   | High        | High       | Business-oriented grouping across platforms |
| **Tags/Labels**        | No change   | High        | Low        | Flexible metadata and searchable context    |
| **Custom Properties**  | No change   | Medium      | Medium     | Structured metadata storage                 |
| **Glossary Terms**     | No change   | High        | Medium     | Business context and domain association     |
| **Search Features**    | No change   | High        | Low        | Discovery and organization without changes  |
| **Automation**         | No change   | Medium      | High       | Consistent metadata management              |

### Choosing the Right Approach

- **Platform Instances**: When you need technical differentiation in URNs
- **Data Products**: When you need business-oriented grouping across platforms
- **Tags/Labels**: When you need flexible, searchable metadata
- **Custom Properties**: When you need structured metadata storage
- **Glossary Terms**: When you need business context association
- **Combined Approach**: Use multiple concepts together for comprehensive organization

## Summary

Platform instances and data products each address different aspects of data organization in DataHub. Platform instances modify URNs to include technical identifiers, while data products provide organizational structure without changing the physical identity of the asset. For organizations with evolving taxonomy, the key is to separate technical identifiers (in URNs) from business context (in metadata), ensuring both immutability and flexibility.
