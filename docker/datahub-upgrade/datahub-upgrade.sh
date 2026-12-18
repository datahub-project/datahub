#!/bin/bash

# read -p "Desired datahub version, for example 'v0.10.1' (defaults to newest): " VERSION
VERSION=${DATAHUB_VERSION:-quickstart}
DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
IMAGE=acryldata/datahub-upgrade:$DATAHUB_VERSION
# docker run --env-file passes ${...} literally; a one-service compose project resolves the file
# the way the stack's own compose files do (shell value, else the default).
cd "$DIR" && test -r ../../env/docker/system-update.env && docker pull "${IMAGE}" &&
  docker compose --project-name datahub-upgrade --project-directory "$DIR" -f - run --rm -T upgrade "$@" <<EOF
services:
  upgrade:
    image: ${IMAGE}
    # Same files, in the same order, as the system-update env_file list in docker/profiles/.
    env_file:
      - ../../env/docker/shared/datastore.env
      - ../../env/docker/shared/search.env
      - ../../env/docker/shared/neo4j.env
      - ../../env/docker/shared/indexing.env
      - ../../env/docker/system-update.env
    networks: [datahub_network]
networks:
  datahub_network:
    external: true
EOF
