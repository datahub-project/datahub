#!/bin/sh
# Writes the JVM-wide Java deserialization filter (JEP 290) into a JRE's java.security.
# Usage: java_serial_filter.sh <JAVA_HOME>
# Run at image build for every JRE an image ships, so all of them share one filter value.
#
# Every ObjectInputStream that has no filter of its own checks this filter, so it adds a baseline to the
# per-library filters (Hazelcast, pac4j) for any other path.
# Stage 1: size limits plus a blocklist of shaded Guava copies and known gadget-chain packages; classes
# that match no pattern stay allowed. To override at run time, pass a -Djdk.serialFilter=<value> system
# property (an empty value clears the filter) the way the deployment already passes JVM flags.
# datahub-frontend's start.sh replaces JAVA_OPTS, so use DATAHUB_FRONTEND_OPTS or JDK_JAVA_OPTIONS there.

set -eu

JAVA_HOME_DIR="${1:?usage: java_serial_filter.sh <JAVA_HOME>}"

JAVA_SERIAL_FILTER='maxdepth=100;maxrefs=1000000;maxarray=67108864'
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!com.google.common.**;!graphql.com.google.common.**"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!org.apache.iceberg.relocated.com.google.common.**"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!org.apache.commons.collections.functors.*;!org.apache.commons.collections4.functors.*"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!org.apache.commons.beanutils.*;!org.codehaus.groovy.runtime.**"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!org.springframework.beans.factory.**;!com.mchange.v2.c3p0.**"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!com.sun.org.apache.xalan.internal.xsltc.trax.*;!org.apache.xalan.xsltc.trax.*"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!com.sun.rowset.*;!org.mozilla.javascript.**;!bsh.**;!clojure.**;!org.python.**"

JAVA_SECURITY_FILE="${JAVA_HOME_DIR}/conf/security/java.security"
if [ ! -f "$JAVA_SECURITY_FILE" ]; then
  echo "java_serial_filter.sh: missing ${JAVA_SECURITY_FILE}" >&2
  exit 1
fi
if grep -q '^jdk.serialFilter=' "$JAVA_SECURITY_FILE"; then
  echo "java_serial_filter.sh: ${JAVA_SECURITY_FILE} already sets jdk.serialFilter" >&2
  exit 1
fi
printf '\njdk.serialFilter=%s\n' "$JAVA_SERIAL_FILTER" >>"$JAVA_SECURITY_FILE"
echo "java_serial_filter.sh: jdk.serialFilter set in ${JAVA_SECURITY_FILE}"
