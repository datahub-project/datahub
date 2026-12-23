# Defining environment
ARG APP_ENV=prod

ARG BASE_IMAGE=cgr.dev/chainguard/wolfi-base:latest
FROM ${BASE_IMAGE} AS base

# Defining custom repo urls for use in enterprise environments. Re-used between stages below.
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
    && INSTALL_JATTACH=1 OTEL_JMX_DIR=/ /tmp/setup_java_runtime.sh \
    && rm -f /tmp/setup_java_runtime.sh /tmp/java_serial_filter.sh

COPY docker/snippets/wait_for_deps.sh /usr/local/lib/datahub/wait_for_deps.sh

RUN addgroup -S datahub && adduser -S datahub -G datahub && chmod g-s /home/datahub \
    && mkdir -p /etc/datahub/plugins/auth/resources \
        /datahub/datahub-gms/bin /datahub/datahub-gms/resources /datahub/datahub-gms/scripts \
    && chown -R datahub:datahub /etc/datahub /datahub

FROM base AS prod-install
COPY --chown=datahub:datahub metadata-models/src/main/resources/entity-registry.yml /datahub/datahub-gms/resources/entity-registry.yml
COPY --chown=datahub:datahub --chmod=755 docker/datahub-gms/start.sh /datahub/datahub-gms/scripts/start.sh
COPY --chown=datahub:datahub docker/monitoring/client-prometheus-config.yaml /datahub/datahub-gms/scripts/prometheus-config.yaml
# WAR_FILE selects the boot archive: war.war (default, slim) or war-onnx.war (datahub-gms-onnx
# variant, which bundles the ONNX/DJL native libs). Destination filename stays war.war so start.sh
# is unchanged.
ARG WAR_FILE=war.war
COPY --chown=datahub:datahub metadata-service/war/build/libs/${WAR_FILE} /datahub/datahub-gms/bin/war.war

FROM base AS dev-install
# Dummy stage for development. Assumes code is built on your machine and mounted to this image.
# See this excellent thread https://github.com/docker/cli/issues/1134

FROM ${APP_ENV}-install AS final

USER datahub

ENV JMX_OPTS=""
ENV JAVA_OPTS=""
ENV OTEL_EXPORTER_OTLP_MAX_PAYLOAD_SIZE=4194304 \
    OTEL_EXPORTER_OTLP_HTTP_HTTP2_MAX_FRAME_SIZE=8388608 \
    OTEL_EXPORTER_OTLP_HTTP_COMPRESSION=gzip \
    OTEL_EXPORTER_OTLP_TRACES_COMPRESSION=gzip

EXPOSE 8080

HEALTHCHECK --start-period=2m --retries=4 CMD curl --fail http://localhost:8080/${DATAHUB_GMS_BASE_PATH}health || exit 1

CMD /datahub/datahub-gms/scripts/start.sh
