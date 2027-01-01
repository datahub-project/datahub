# Service environment files

Env files for GMS, system-update and optional services in DataHub's local stacks. The Docker-free stack
(`metadata-service/gms-lite/bin/gms-lite-stack.py`, started by `scripts/dev/datahub-dev.sh start --local`)
reads `common/` and `docker-free/`. The Docker compose profiles read `common/` for GMS, the files in
`docker/`, and the job folder that `DATAHUB_ENV_JOB_DIR` selects (`smoke-test/run-quickstart.sh`
selects `smoke-test/env`, Gradle `quickstartSpark` the spark smoke folder); the rest of their env still
lives in `docker/profiles/*`.

## Layout

```
env/
  common/        values that are the same on every stack and job
  docker/        base env of the Docker services (`gms`, `system-update`, `frontend`, `actions`,
                 `mae-consumer`, `mce-consumer`, `ai-service`), read by compose only
    shared/      group files: values several Docker services share, one file per group
    variants/<name>/   values of one datastore, graph, cloud, debug or ONNX variant
  docker-free/   values for the Docker-free stack (H2, pgqueue, embedded OpenSearch, ports)
  extensions/<name>/   one launcher extension's values, with the same common/ and docker-free/
                       folders, plus any conditional folders the extension adds
smoke-test/env/              job layer for the pytest smoke tests (--job smoke-test)
smoke-test/env/gen-ai/       job layer for the AI embedding smoke leg (docker-unified.yml), compose only
smoke-test/env/zdu/          job layer for the ZDU upgrade framework (Docker only, selected
                             by the framework itself; not read by the smoke-test layer)
e2e-test/ui/playwright/env/  job layer for Playwright (--job playwright), applied on top of smoke-test/env
metadata-integration/java/acryl-spark-lineage/spark-smoke-test/env/
                             job layer for the spark lineage smoke test (Docker only,
                             selected by Gradle `quickstartSpark`)
```

`--job playwright` applies `smoke-test/env` first and then `e2e-test/ui/playwright/env`, because the
Docker quickstart boots Playwright with the same smoke env files as pytest. Put a value in the
Playwright folder only when Playwright needs it and pytest must not get it.

Each layer folder can hold `all.env` (every service) and one file per service: `gms.env`,
`system-update.env`, and `<service>.env` for each optional service. Each layer can also have `local/` and
`ci/` subfolders with the same file names. `ci/` applies when `CI` is set, `local/` otherwise;
`--mode local|ci` overrides that. Every file is optional, so only create one when it has values.

## Precedence

For one service, from lowest to highest:

1. The launcher's own environment. It only passes through keys no file sets.
2. For each layer, in the order `env/common`, `env/docker-free`, the extension's layers (below),
   then the `--job` folders: `all.env`, then the service's files, then the same names in
   `local/` or `ci/`.
3. Ad-hoc files: each `--env-file [SCOPE:]PATH` in command-line order. `datahub-dev.sh env set`
   writes to one of these (`~/.datahub/local/stacks/<worktree-id>/env-overrides.env`).
4. The shell, only for keys whose final value is written `KEY=${KEY:-default}` (as in compose).

Service files: `system-update` reads `gms.env` and then `system-update.env`. `restore-indices` reads
only `gms.env`, so it never gets `EBEAN_AUTOCREATE=true`, which drops every table.

## Docker stack

Each DataHub service in `docker/profiles/` lists these `env_file` entries, lowest first. Service
names are `gms`, `system-update`, `mae-consumer`, `mce-consumer`, `frontend`, `actions`, `ai-service`.

1. GMS only: `env/common/all.env`, then `env/common/gms.env`. Docker `system-update` and the other
   services do not read `env/common`.
2. `env/docker/all.env`, the service's group files in `env/docker/shared/` (below),
   `env/docker/<service>.env`, then the same names in `env/docker/${DATAHUB_ENV_MODE:-local}/`, then
   for each variant the service belongs to `env/docker/variants/<name>/shared.env` (if it reads it)
   and `env/docker/variants/<name>/<service>.env`, in this order: datastore (`postgres`, `cassandra`),
   graph (`neo4j`), cloud (`localstack`), then `debug`. The group and service files hold the default
   stack: MySQL, the Elasticsearch graph, OpenSearch and Kafka.
3. Extension: GMS only, `${DATAHUB_ENV_EXTENSION_DIR}/common/{all,gms}.env`; then every service
   `${DATAHUB_ENV_EXTENSION_DIR}/docker/{all,<service>}.env`; then debug services only
   `${DATAHUB_ENV_EXTENSION_DIR}/docker/variants/debug/{all,<service>}.env`.
4. Job: `${DATAHUB_ENV_JOB_DIR}/{all,<service>}.env`, then the same names in its
   `${DATAHUB_ENV_MODE}/` subfolder, then in its `docker/` subfolder (values only compose reads).
5. Ad-hoc: `DATAHUB_LOCAL_COMMON_ENV`, then `DATAHUB_LOCAL_<SERVICE>_ENV`.

Group files hold values that several services share with the same value, one group per file:

| File                         | Values                                                  | Read by                                                |
| ---------------------------- | ------------------------------------------------------- | ------------------------------------------------------ |
| `shared/datastore.env`       | MySQL, schema registry, OpenSearch, Elasticsearch graph | `gms`, `system-update`, `mae-consumer`, `mce-consumer` |
| `shared/search.env`          | search connection                                       | the four above and `actions`                           |
| `shared/neo4j.env`           | Neo4j connection                                        | `gms`, `system-update`, `mae-consumer`                 |
| `shared/indexing.env`        | index settings GMS and system-update must agree on      | `gms`, `system-update`                                 |
| `variants/<name>/shared.env` | the variant's values                                    | the services its first line names                      |

A service lists a group file only if it wants every value in it; it loads before the service's own
file, so the service file can still override one. Docker `system-update` and `datahub-upgrade.sh`
read the same groups.

Compose's `environment:` blocks beat every file. The one exception to the order above is the `onnx`
variant: `docker-compose.onnx-override.yml` adds `env/docker/variants/onnx/<service>.env` to the debug
`gms` and `system-update` services after their whole list, so it wins over the extension, job and
ad-hoc layers too, and only `environment:` beats it. To change an ONNX value, edit the variant file
or the override. Every entry except the existing service files and
the ad-hoc slots is optional and skipped when the file is missing. An unset directory variable
resolves to `.unset`, a folder that does not exist under `docker/profiles/`, so its entries are
skipped. Set the directory variables to absolute paths: a relative path is resolved from
`docker/profiles/`. Needs Docker Compose 2.24.0 or later.

Compose resolves `${KEY:-default}` in a later file against the values earlier files set, so a later
file cannot give an opt-in key a different default: the earlier value wins unless the shell sets it.

## Values

- Plain values are literal: `KEY=value`. Comments go on their own line.
- `${GMS_LITE_*}` placeholders come from the launcher: `GMS_LITE_REPO_ROOT`, `GMS_LITE_INSTANCE`,
  `GMS_LITE_INSTANCE_DIR`, `GMS_LITE_INSTANCE_DIR_URI`, `GMS_LITE_INDEX_PREFIX`, the
  `GMS_LITE_*_PORT` values, `GMS_LITE_AUTH` and the per-stack secrets. An unknown placeholder
  stops the launcher.
- `KEY=${KEY:-default}` lets the shell set `KEY`. Without a shell value the default applies, and it
  may use placeholders. Keep stack plumbing (ports, paths, secrets) as plain values.
- Write `$$` for a literal `$`. Any other `$` stops the launcher.

## Adding a value

1. Pick the lowest layer that is true for every case that should get the value: `env/common` if
   every stack and job wants it, a job folder if only that job does, `ci/` or `local/` if it
   depends on the machine.
2. Put it in `all.env` or in the file of the one service that reads it, with a comment saying why.
   Under `env/docker/`, a value several services share goes in the group file those services list
   (`shared/` or `variants/<name>/shared.env`), not in each service file. Adding a group file means
   adding it to each of those services' `env_file` lists in `docker/profiles/`.
3. Check the result: `python3 metadata-service/gms-lite/bin/gms-lite-stack.py --print-env [--job smoke-test] [--mode ci]`
   prints every service's final values and the file each came from (secrets redacted). Each
   start writes the same report to `<data-dir>/resolved-env.json`.
4. For a smoke value, run `python3 smoke-test/check_env_parity.py`. Both stacks read
   `smoke-test/env`, so it no longer catches two copies drifting apart. It catches a GMS value
   that differs between the stacks without a line in `smoke-test/env-parity-allowlist.txt`, for
   example a key only `smoke-test/env/docker/` sets or one compose still pins in `environment:`,
   and a job key the launcher pins.

## Isolation and extensions

An extension declares extra placeholders and layer directories through
`describe(options).layer_dirs` and `placeholders(ctx)`. Its layers apply after
`env/docker-free` and before job layers. Each extension keeps its files under
`env/extensions/<name>/`, laid out like `env/` itself, so its settings cannot collide with
future base env files. The layout matches `env/`, but the precedence does not: the extension's
layers apply after all of the base layers, so a key in its `common/` overrides the same key in
`env/docker-free/`. It lists its folders in the same order as the base layers: `common/`, then
`docker-free/` (each with its `local/` or `ci/` subfolder), then any conditional folders it adds.

In Docker, compose reads the extension's `common/` and `docker/` folders (Docker stack, item 3).
Like `env/common`, the extension's `common/` folder is read only by GMS, so a value it sets there
reaches GMS in both stacks without a second copy. Its `docker/variants/debug/` folder holds values
for the debug services only; `debug` is the one variant with an extension folder.

The generic hook contract lives in `scripts/dev/extensions/datahub_local_extension.py`.

Each process inherits only unset shell keys and resolves its own files. System-client
credentials are shared in `all.env`; token signing keys and salt belong to `gms.env`.
A service never receives GMS's resolved environment. The launcher adds a GMS access
token to services after GMS readiness and redacts it in reports.

After resolution, a protected set pins search host/port, URI, credentials, TLS,
proxy and prefix settings, H2 and spool paths, object storage, authentication secrets
and core listening ports. Search aliases inherited from the shell are neutralized as
in the original launcher. Protected values are marked `source: protected`, including
in `--print-env` and `resolved-env.json`; they cannot be redirected by job or ad-hoc
files. Only SystemUpdate can create a new H2 schema; RestoreIndices never reads
`system-update.env`.
