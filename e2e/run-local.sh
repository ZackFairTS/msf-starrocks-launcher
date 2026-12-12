#!/usr/bin/env bash
# Run a launcher JAR against local services, with MSF-equivalent class loading.
# usage: e2e/run-local.sh <cdc|sql> <properties.json>
set -euo pipefail
cd "$(dirname "$0")/.."
JAVA=${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}/bin/java
[ -f /tmp/flink-runtime.cp ] || mvn -q -f e2e/flink-runtime-pom.xml dependency:build-classpath -Dmdep.outputFile=/tmp/flink-runtime.cp
mkdir -p /tmp/e2e-classes && "${JAVA}c" -cp "$(cat /tmp/flink-runtime.cp)" -d /tmp/e2e-classes e2e/LocalRunner.java
case "$1" in
  cdc) JAR=cdc-yaml-launcher/target/cdc-yaml-launcher-3.7.0-1.20.jar; MAIN=io.github.zackfairts.msf.launcher.cdc.CdcYamlApplication ;;
  sql) JAR=flink-sql-launcher/target/flink-sql-launcher-1.20.3.jar; MAIN=io.github.zackfairts.msf.launcher.sql.FlinkSqlApplication ;;
  *) echo "usage: $0 <cdc|sql> <properties.json>"; exit 2 ;;
esac
export MSF_LAUNCHER_PROPERTIES="$2"
# Always talk to the local moto server, never to a real account inherited from the shell.
export AWS_ENDPOINT_URL=http://localhost:15000 AWS_REGION=ap-northeast-1 AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test
unset AWS_PROFILE AWS_SESSION_TOKEN AWS_DEFAULT_REGION
exec "$JAVA" ${LOCAL_RUNNER_OPTS:-} -Dlog4j.configurationFile=e2e/log4j2.properties -cp "$(cat /tmp/flink-runtime.cp):/tmp/e2e-classes" LocalRunner "$JAR" "$MAIN"
