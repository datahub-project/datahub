#!/bin/bash

# read -p "Desired datahub version, for example 'v0.10.1' (defaults to newest): " VERSION
VERSION=${DATAHUB_VERSION:-quickstart}
DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
IMAGE=acryldata/datahub-upgrade:$DATAHUB_VERSION
command -v perl >/dev/null || { echo "datahub-upgrade.sh needs perl to resolve \${...} in system-update.env" >&2; exit 1; }
# Same files, in the same order, as the system-update env_file list in docker/profiles/.
ENV_FILES=(../../env/docker/shared/{datastore,search,neo4j,indexing}.env ../../env/docker/system-update.env)
cd $DIR && test -r ../../env/docker/system-update.env && docker pull ${IMAGE} && docker run --env-file <(perl -pe 's/\$\{(\w+):-([^}]*)\}/length($ENV{$1}) ? $ENV{$1} : $2/ge; s/\$\{(\w+)\}/$ENV{$1} \/\/ ""/ge' "${ENV_FILES[@]}") --network="datahub_network" ${IMAGE} "$@"
