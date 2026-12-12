"""Create the S3 bucket and Secrets Manager secrets the launchers read, on a moto server."""
import json, sys, boto3
kw = dict(endpoint_url="http://localhost:15000", region_name="ap-northeast-1",
          aws_access_key_id="test", aws_secret_access_key="test")
s3, sm = boto3.client("s3", **kw), boto3.client("secretsmanager", **kw)
try: s3.create_bucket(Bucket="e2e", CreateBucketConfiguration={"LocationConstraint": "ap-northeast-1"})
except s3.exceptions.BucketAlreadyOwnedByYou: pass
secrets = {
  "e2e/mysql": {"mysql_host": "127.0.0.1", "mysql_port": 13306, "mysql_user": "cdc_reader", "mysql_password": "My:#'\"pw!"},
  "e2e/starrocks": {"sr_host": "127.0.0.1", "sr_user": "flink", "sr_password": "Sr:#p'w\"1",
                    "kafka_servers": "localhost:19092"},
}
for name, value in secrets.items():
    try: sm.create_secret(Name=name, SecretString=json.dumps(value))
    except sm.exceptions.ResourceExistsException: sm.put_secret_value(SecretId=name, SecretString=json.dumps(value))
for local, key in zip(sys.argv[1::2], sys.argv[2::2]):
    s3.upload_file(local, "e2e", key)
    print("uploaded", key)
