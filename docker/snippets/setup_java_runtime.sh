#!/bin/sh
# Shared apk-based Java runtime setup for DataHub service images:
#   datahub-gms, datahub-mce-consumer, datahub-mae-consumer, datahub-upgrade, datahub-frontend-react.
# Container JRE major (apk openjdk-*-jre-headless). Bump JAVA_MAJOR below; datahub-actions parses this line too.
# Environment:
#   INSTALL_JATTACH — set to 0 to skip jattach (e.g. datahub-upgrade base)
#   OTEL_JMX_DIR    — directory for OTEL + JMX agent JARs (default /)
#   GITHUB_REPO_URL, MAVEN_CENTRAL_REPO_URL, JMX_VERSION

set -eu

# Must stay on its own line as JAVA_MAJOR=<digits> for datahub-actions Dockerfile parsing.
JAVA_MAJOR=25

mkdir -p /usr/local/bin

INSTALL_JATTACH="${INSTALL_JATTACH:-1}"
OTEL_JMX_DIR="${OTEL_JMX_DIR:-/}"
GITHUB_REPO_URL="${GITHUB_REPO_URL:-https://github.com}"
MAVEN_CENTRAL_REPO_URL="${MAVEN_CENTRAL_REPO_URL:-https://repo1.maven.org/maven2}"
JMX_VERSION="${JMX_VERSION:-1.0.1}"

JATTACH_TAG=v2.2

case "$JAVA_MAJOR" in '' | *[!0-9]*)
  echo "setup_java_runtime.sh: invalid JAVA_MAJOR=${JAVA_MAJOR}" >&2
  exit 1
  ;;
esac

# Headless JRE: the full openjdk-*-jre only adds X11 AWT, sound and splash-screen libraries
# (and pulls alsa-lib, libx11/libxcb and ttf-dejavu), which a server JVM in a container never uses.
JAVA_JRE_PKG="openjdk-${JAVA_MAJOR}-jre-headless"
JAVA_VM_HOME="/usr/lib/jvm/java-${JAVA_MAJOR}-openjdk"

apk add --no-cache \
  bash \
  coreutils \
  curl \
  wget \
  ca-certificates \
  snappy \
  unzip \
  "$JAVA_JRE_PKG"

# apk openjdk-*-jre-headless here does not ship /usr/bin/java; all service start.sh entrypoints invoke `java`.
if [ ! -x /usr/bin/java ] && [ -x "${JAVA_VM_HOME}/bin/java" ]; then
  ln -sf "${JAVA_VM_HOME}/bin/java" /usr/bin/java
fi

# JVM-wide Java deserialization filter (JEP 290). Every ObjectInputStream that has no filter of its own
# checks it, so it adds a baseline to the per-library filters (Hazelcast, pac4j) for any other path.
# Stage 1: size limits plus a blocklist of shaded Guava copies and known gadget-chain packages; classes
# that match no pattern stay allowed. To override at run time, pass a -Djdk.serialFilter=<value> system property
# (an empty value clears the filter) the way the deployment already passes JVM flags. datahub-frontend's
# start.sh replaces JAVA_OPTS, so use DATAHUB_FRONTEND_OPTS or JDK_JAVA_OPTIONS there.
JAVA_SERIAL_FILTER='maxdepth=100;maxrefs=1000000;maxarray=67108864'
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!com.google.common.**;!graphql.com.google.common.**"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!org.apache.iceberg.relocated.com.google.common.**"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!org.apache.commons.collections.functors.*;!org.apache.commons.collections4.functors.*"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!org.apache.commons.beanutils.*;!org.codehaus.groovy.runtime.**"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!org.springframework.beans.factory.**;!com.mchange.v2.c3p0.**"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!com.sun.org.apache.xalan.internal.xsltc.trax.*;!org.apache.xalan.xsltc.trax.*"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!com.sun.rowset.*;!org.mozilla.javascript.**;!bsh.**;!clojure.**;!org.python.**"
JAVA_SECURITY_FILE="${JAVA_VM_HOME}/conf/security/java.security"
if [ ! -f "$JAVA_SECURITY_FILE" ]; then
  echo "setup_java_runtime.sh: missing ${JAVA_SECURITY_FILE}" >&2
  exit 1
fi
printf '\njdk.serialFilter=%s\n' "$JAVA_SERIAL_FILTER" >>"$JAVA_SECURITY_FILE"

# Drop setuid/setgid on unix_chkpwd if present (scanner hygiene; same idea as datahub-actions).
for f in /usr/bin/unix_chkpwd /usr/sbin/unix_chkpwd; do
  if [ -f "$f" ]; then chmod u-s,g-s "$f"; fi
done

if [ "$INSTALL_JATTACH" = "1" ]; then
  ARCH=$(uname -m)
  case "$ARCH" in
    x86_64) JA_ARCH=x64 ;;
    aarch64) JA_ARCH=arm64 ;;
    *)
      echo "setup_java_runtime.sh: unsupported architecture for jattach: $ARCH" >&2
      exit 1
      ;;
  esac
  TGZ="jattach-linux-${JA_ARCH}.tgz"
  wget --no-verbose "${GITHUB_REPO_URL}/jattach/jattach/releases/download/${JATTACH_TAG}/${TGZ}" -O "/tmp/${TGZ}"
  tar -xzf "/tmp/${TGZ}" -C /usr/local/bin jattach
  chmod 755 /usr/local/bin/jattach
  rm -f "/tmp/${TGZ}"
fi

mkdir -p "$OTEL_JMX_DIR"

wget --no-verbose "${GITHUB_REPO_URL}/open-telemetry/opentelemetry-java-instrumentation/releases/download/v2.28.0/opentelemetry-javaagent.jar" \
  -O "${OTEL_JMX_DIR}/opentelemetry-javaagent.jar"

wget --no-verbose \
  "${MAVEN_CENTRAL_REPO_URL}/io/prometheus/jmx/jmx_prometheus_javaagent/${JMX_VERSION}/jmx_prometheus_javaagent-${JMX_VERSION}.jar" \
  -O "${OTEL_JMX_DIR}/jmx_prometheus_javaagent.jar"

JAVA_BIN=$(readlink -f "${JAVA_VM_HOME}/bin/java")
JAVA_HOME=$(dirname "$(dirname "$JAVA_BIN")")
cp "${JAVA_HOME}/lib/security/cacerts" /tmp/kafka.client.truststore.jks
