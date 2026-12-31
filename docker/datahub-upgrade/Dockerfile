# Defining environment
ARG APP_ENV=prod

ARG BASE_IMAGE=cgr.dev/chainguard/wolfi-base:latest
FROM ${BASE_IMAGE} AS base

ARG APK_REPOSITORY_URL=https://apk.cgr.dev/chainguard
ARG GITHUB_REPO_URL=https://github.com
ARG MAVEN_CENTRAL_REPO_URL=https://repo1.maven.org/maven2

ENV JMX_VERSION=1.0.1

# Cache-bust the apk layers. Wolfi is a rolling distro, so a cached layer can keep
# shipping a stale JDK after a fix lands. Bump WOLFI_PKG_REFRESH to force a fresh
# apk upgrade and a fresh openjdk install in setup_java_runtime.sh.
ARG WOLFI_PKG_REFRESH=2026-11-17
RUN printf '%s\n' "${APK_REPOSITORY_URL}" > /etc/apk/repositories \
    && echo "wolfi pkg refresh: ${WOLFI_PKG_REFRESH}" \
    && apk update --no-cache \
    && apk upgrade --no-cache

COPY docker/snippets/setup_java_runtime.sh docker/snippets/java_serial_filter.sh /tmp/
RUN --mount=type=cache,target=/var/cache/apk,sharing=locked \
    chmod +x /tmp/setup_java_runtime.sh \
    && mkdir -p /datahub/datahub-upgrade/lib \
    && INSTALL_JATTACH=0 OTEL_JMX_DIR=/datahub/datahub-upgrade/lib /tmp/setup_java_runtime.sh \
    && rm -f /tmp/setup_java_runtime.sh /tmp/java_serial_filter.sh \
    && chmod -R a+r /datahub/datahub-upgrade/lib

COPY docker/snippets/wait_for_deps.sh /usr/local/lib/datahub/wait_for_deps.sh

RUN addgroup -S datahub && adduser -S datahub -G datahub && chmod g-s /home/datahub

FROM base AS prod-install
# UPGRADE_JAR selects the boot archive: datahub-upgrade.jar (default, slim) or
# datahub-upgrade-onnx.jar (datahub-upgrade-onnx variant, bundling ONNX/DJL). Destination filename
# stays datahub-upgrade.jar so start.sh is unchanged.
ARG UPGRADE_JAR=datahub-upgrade.jar
COPY datahub-upgrade/build/libs/${UPGRADE_JAR} /datahub/datahub-upgrade/bin/datahub-upgrade.jar
COPY --chmod=755 docker/datahub-upgrade/start.sh /datahub/datahub-upgrade/scripts/start.sh
COPY docker/monitoring/client-prometheus-config.yaml /datahub/datahub-upgrade/scripts/prometheus-config.yaml
COPY metadata-models/src/main/resources/entity-registry.yml /datahub/datahub-gms/resources/entity-registry.yml

FROM base AS dev-install
# Dummy stage for development. Assumes code is built on your machine and mounted to this image.
# See this excellent thread https://github.com/docker/cli/issues/1134

FROM ${APP_ENV}-install AS final
USER datahub

# application-upgrade.yaml holds health checks, the entity client, and cache defaults.
# An explicit SPRING_PROFILES_ACTIVE still overrides this image default.
ENV SPRING_PROFILES_ACTIVE=upgrade
# Runs the datahub-documents ingestion source by default. Override with '{"enabled": false}' to stop it.
ENV DATAHUB_DOCUMENTS_BOOTSTRAP_VALUES='{"enabled": true}'
ENV OTEL_EXPORTER_OTLP_MAX_PAYLOAD_SIZE=4194304 \
    OTEL_EXPORTER_OTLP_HTTP_HTTP2_MAX_FRAME_SIZE=16777215 \
    OTEL_EXPORTER_OTLP_HTTP_COMPRESSION=gzip \
    OTEL_EXPORTER_OTLP_TRACES_COMPRESSION=gzip

ENTRYPOINT ["/datahub/datahub-upgrade/scripts/start.sh"]
