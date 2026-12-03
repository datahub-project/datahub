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
    env_file: ../../env/docker/system-update.env
    networks: [datahub_network]
networks:
  datahub_network:
    external: true
EOF
