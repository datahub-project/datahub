#!/bin/sh
# Writes the JVM-wide Java deserialization filter (JEP 290) into a JRE's java.security.
# Usage: java_serial_filter.sh <JAVA_HOME>
# Run at image build for every JRE an image ships, so all of them share one filter value.
#
# Every ObjectInputStream that has no filter of its own checks this filter, so it adds a baseline to the
# per-library filters (Hazelcast, pac4j) for any other path.
# The filter sets size limits and rejects: shaded Guava copies, known gadget-chain packages, relocated
# library copies whose readObject or readResolve parses stream data (Jackson, protobuf, Thrift, Guava,
# MSV), Jackson's NodeSerialization and protobuf-java's GeneratedMessageLite. Classes that match no
# pattern stay allowed: it is a blocklist, not an allowlist. To override at run time, pass a
# -Djdk.serialFilter=<value> system property (an empty value clears the filter) the way the deployment
# already passes JVM flags.
# datahub-frontend's start.sh replaces JAVA_OPTS, so use DATAHUB_FRONTEND_OPTS or JDK_JAVA_OPTIONS there.

set -eu

JAVA_HOME_DIR="${1:?usage: java_serial_filter.sh <JAVA_HOME>}"

JAVA_SERIAL_FILTER='maxdepth=100;maxrefs=1000000;maxarray=67108864'
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!com.google.common.**;!graphql.com.google.common.**"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!org.apache.iceberg.relocated.com.google.common.**"
# The Cassandra driver's shaded Guava (java-driver-guava-shaded, e.g. its ImmutableList).
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!com.datastax.oss.driver.shaded.**"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!org.apache.commons.collections.functors.*;!org.apache.commons.collections4.functors.*"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!org.apache.commons.beanutils.*;!org.codehaus.groovy.runtime.**"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!org.springframework.beans.factory.**;!com.mchange.v2.c3p0.**"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!com.sun.org.apache.xalan.internal.xsltc.trax.*;!org.apache.xalan.xsltc.trax.*"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!com.sun.rowset.*;!org.mozilla.javascript.**;!bsh.**;!clojure.**;!org.python.**"
# Hazelcast's shaded libraries (e.g. its jackson-databind, whose NodeSerialization re-parses JSON on
# readResolve) are never Java-serialized by DataHub. Hazelcast's Jet serializer (type id -301) reads a
# nested object stream with no filter of its own, so this JVM-wide filter is what keeps them out.
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!com.hazelcast.shaded.**"
# Other relocated library copies on the classpath. DataHub never Java-serializes them, and their
# readResolve or readObject parses data from the stream with a copy that is patched on its own schedule:
# - parquet-jackson's Jackson (NodeSerialization re-parses JSON) and parquet-format's Thrift structs
#   (readObject reads Thrift compact protocol).
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!shaded.parquet.**;!org.apache.parquet.format.**"
# - Protobuf copies in kafka-clients, hadoop-shaded-protobuf and the Prometheus exposition formats
#   (GeneratedMessageLite$SerializedForm.readResolve parses message bytes). hadoop-thirdparty also
#   holds a Guava copy, and curator-client holds one more.
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!org.apache.kafka.shaded.**;!org.apache.hadoop.thirdparty.**"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!io.prometheus.metrics.shaded.**;!org.apache.curator.shaded.**"
# - Woodstox's MSV copy (PatternFacet.readObject compiles XML Schema regexes from the stream).
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!com.ctc.wstx.shaded.**"
# - The AWS SDK's jackson-core copy (JsonPointer$Serialization.readObject parses a JSON Pointer).
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!software.amazon.awssdk.thirdparty.**"
# DataHub's own Jackson: JsonNode serializes through NodeSerialization, which re-parses JSON on
# readResolve. DataHub does not Java-serialize JsonNode, so reject that one class.
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!com.fasterxml.jackson.databind.node.NodeSerialization"
# protobuf-java: a message serializes through GeneratedMessageLite$SerializedForm, whose readResolve
# parses message bytes. DataHub does not Java-serialize protobuf messages. Reject GeneratedMessageLite
# and its nested classes only; the single quotes keep "$*" literal.
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER};!com.google.protobuf.GeneratedMessageLite"
JAVA_SERIAL_FILTER="${JAVA_SERIAL_FILTER}"';!com.google.protobuf.GeneratedMessageLite$*'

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
