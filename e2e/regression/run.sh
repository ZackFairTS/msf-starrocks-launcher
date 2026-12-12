#!/usr/bin/env bash
# Local regression of the launcher JARs for behaviour that only shows when the whole JAR runs:
# script order, hints, secret scrubbing in start-up failures, definition logging.
# Needs the local services of e2e/ (moto on 15000, e2e-kafka, e2e-mysql, e2e-sr-fe/e2e-sr-cn). usage: e2e/regression/run.sh
cd "$(dirname "$0")/../.."
R=e2e/regression; OUT=/tmp/e2e-regression; mkdir -p $OUT; FAIL=0
sr() { docker exec e2e-sr-fe mysql -h127.0.0.1 -P9030 -uroot -N -e "$1" 2>&1; }
check() { if eval "$2"; then echo "PASS $1"; else echo "FAIL $1"; FAIL=1; fi; }
props() { # <group> <key> <secretIds> -> file
  echo "[{\"PropertyGroupId\":\"$1\",\"PropertyMap\":{\"bucket\":\"e2e\",\"key\":\"$2\"}},{\"PropertyGroupId\":\"SecretValues\",\"PropertyMap\":{\"secretIds\":\"$3\"}}]" > $OUT/props.json
}
python3 - <<'PY'
import json, boto3
kw = dict(endpoint_url="http://localhost:15000", region_name="ap-northeast-1", aws_access_key_id="test", aws_secret_access_key="test")
sm = boto3.client("secretsmanager", **kw)
# Two secrets in the "RDS style": same key names, different values. The jobs use none of these names.
for name, value in {"e2e/rds-style": {"username": "a", "password": "pw-one", "host": "h1", "tags": ["x"]},
                    "e2e/sr-style": {"username": "b", "password": "pw-two", "host": "h2", "port": None},
                    "e2e/words": {"w_user": "starrocks", "w_password": "password"}}.items():
    try: sm.create_secret(Name=name, SecretString=json.dumps(value))
    except sm.exceptions.ResourceExistsException: sm.put_secret_value(SecretId=name, SecretString=json.dumps(value))
PY
python3 e2e/aws_setup.py $R/reg-order-hint.sql reg/reg-order-hint.sql $R/neg-bare-secret.sql reg/neg-bare-secret.sql \
  $R/neg-option-dump.sql reg/neg-option-dump.sql $R/neg-ctas.sql reg/neg-ctas.sql $R/neg-broken.yaml reg/neg-broken.yaml \
  $R/neg-gbk.sql reg/neg-gbk.sql $R/neg-word-values.sql reg/neg-word-values.sql $R/neg-set-typo.sql reg/neg-set-typo.sql \
  $R/neg-cr-only.sql reg/neg-cr-only.sql e2e/cdc-orders-v1.yaml pipelines/cdc-orders-v1.yaml > /dev/null
SECRETS="e2e/mysql,e2e/starrocks,e2e/rds-style,e2e/sr-style"
SRPW="Sr:#p'w\"1"; SRPW_SQL="Sr:#p''w\"1"

neg() { # <name> <cdc|sql> <key>
  props $([ "$2" = cdc ] && echo CdcPipeline || echo SqlJob) "$3" "$SECRETS"
  timeout 120 e2e/run-local.sh "$2" $OUT/props.json > $OUT/$1.log 2>&1
}
neg gbk sql reg/neg-gbk.sql
check "non-UTF-8 script is reported clearly" "grep -q 'is not valid UTF-8 text' $OUT/gbk.log"
neg bare sql reg/neg-bare-secret.sql
check "parser error names the placeholder" "grep -q 'Encountered \"\${secret_values.sr_user}\"' $OUT/bare.log"
check "parser error does not show the value" "! grep -q 'Encountered \"flink\"' $OUT/bare.log"
neg dump sql reg/neg-option-dump.sql
check "option dump was produced" "grep -q 'no.such.option' $OUT/dump.log"
check "option dump has no StarRocks password" "! grep -qF -e \"$SRPW\" -e \"$SRPW_SQL\" $OUT/dump.log $OUT/bare.log"
neg ctas sql reg/neg-ctas.sql
check "CTAS is rejected" "grep -q 'starts a job of its own' $OUT/ctas.log"
SECRETS="$SECRETS,e2e/words" neg words sql reg/neg-word-values.sql
check "values that are ordinary words do not hide the error" "grep -q 'no.such.option' $OUT/words.log && ! grep -q 'message is withheld' $OUT/words.log"
neg typo sql reg/neg-set-typo.sql
check "misspelt table option is rejected, real ones are not" "grep -q \"SET 'table.exec.state.tll' on line 4 is not a table option of Flink 1.20\" $OUT/typo.log"
neg cr sql reg/neg-cr-only.sql
check "CR-only script: statement after a comment is seen" "grep -q 'Unsupported statement on line 6 (SELECT)' $OUT/cr.log"
neg yaml cdc reg/neg-broken.yaml
check "YAML error has line but no source text" "grep -q 'not valid YAML at line ' $OUT/yaml.log && ! grep -q 'Pa55w0rd' $OUT/yaml.log"

sr "CREATE DATABASE IF NOT EXISTS reg; DROP TABLE IF EXISTS reg.reg_a; DROP TABLE IF EXISTS reg.reg_b;
    CREATE TABLE reg.reg_a (event_id VARCHAR(64), event_name VARCHAR(64)) DUPLICATE KEY(event_id) DISTRIBUTED BY HASH(event_id) BUCKETS 1;
    CREATE TABLE reg.reg_b (event_id VARCHAR(64), event_name VARCHAR(64)) DUPLICATE KEY(event_id) DISTRIBUTED BY HASH(event_id) BUCKETS 1;
    GRANT SELECT, INSERT ON ALL TABLES IN DATABASE reg TO USER 'flink'@'%';" > /dev/null
props SqlJob reg/reg-order-hint.sql "$SECRETS"
e2e/run-local.sh sql $OUT/props.json > $OUT/order.log 2>&1 &
PID=$!
for i in $(seq 1 30); do sleep 3; [ "$(sr 'select count(*) from reg.reg_a')" != 0 ] && [ "$(sr 'select count(*) from reg.reg_b')" != 0 ] && break; done
sleep 4; kill $PID 2>/dev/null; wait $PID 2>/dev/null
A=$(sr "select count(*), sum(event_name = 'click') from reg.reg_a"); B=$(sr "select count(*), sum(event_name = 'click') from reg.reg_b")
echo "reg_a (rows, clicks): $A   reg_b (rows, clicks): $B"
check "hints honoured: both sinks received rows" "[ \"\${A%%[[:space:]]*}\" -gt 0 ] && [ \"\${B%%[[:space:]]*}\" -gt 0 ]"
check "script order: sink_a has only clicks" "[ \"\${A%%[[:space:]]*}\" = \"\${A##*[[:space:]]}\" ]"
check "script order: sink_b has no clicks" "[ \"\${B##*[[:space:]]}\" = 0 ]"
check "secrets with unused conflicting keys are accepted" "grep -q '4 secret placeholder(s) resolved' $OUT/order.log"
check "definition version, etag and hash are logged" "grep -Eq 'Loaded Flink SQL script from s3://e2e/reg/reg-order-hint.sql \(served version .*, etag .*, [0-9]+ bytes, sha256 [0-9a-f]{64}\)' $OUT/order.log"
check "missing versionId is warned about" "grep -q 'SqlJob.versionId is not set' $OUT/order.log"
check "no StarRocks password in the job log" "! grep -qF -e \"$SRPW\" -e \"$SRPW_SQL\" $OUT/order.log"
exit $FAIL
