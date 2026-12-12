# 部署和运维要点

[返回 README](../README.md)

## 部署清单

1. **上传**：JAR 和作业定义放到 S3，例如 `s3://<bucket>/jars/` 和 `s3://<bucket>/jobs/<job>.yaml|.sql`。建议桶开启版本控制。
2. **创建应用**：运行时 `FLINK-1_20`，代码位置指向 JAR，配置运行时属性（见 [README](../README.md#运行时属性)）。
3. **VPC**：应用放在能访问 RDS / MSK / StarRocks 的私有子网。
   - 安全组放通 MySQL 3306、StarRocks FE 9030 / 8030、BE（存算分离时是 CN）8040，以及 MSK 9098（IAM）或 9092 / 9094。
   - Stream Load 会从 FE 302 重定向到 BE，所以 Flink 必须能直连每个 BE / CN 的 HTTP 端口。
   - 应用还要能访问 S3 和 Secrets Manager：走 NAT，或配置 VPC Endpoint（S3 Gateway + `secretsmanager` Interface）。
4. **IAM 服务角色**：
   - `s3:GetObject`，范围是 JAR 和作业定义；用 `versionId` 时再加 `s3:GetObjectVersion`。
   - `secretsmanager:GetSecretValue`，范围是 `secretIds` 列出的密钥；密钥用客户托管 KMS 密钥加密时再加 `kms:Decrypt`。
   - VPC 相关的 `ec2:*NetworkInterface*` 等权限。
   - MSK IAM 认证：`kafka-cluster:Connect`、`DescribeTopic`、`ReadData`、`DescribeGroup`、`AlterGroup`。SASL/SCRAM 不需要这些权限。
   - 用 `USING JAR 's3://...'` 加载 UDF 时，角色要能读这个对象。
   - 最小权限模板：[`cloud/iam/msf-role-policy.template.json`](../cloud/iam/msf-role-policy.template.json)；KMS 和跨区域的附加语句：[`cloud/iam/msf-role-policy.optional.json`](../cloud/iam/msf-role-policy.optional.json)。模板里的占位符：

     | 占位符 | 填什么 |
     |---|---|
     | `${REGION}`、`${ACCOUNT}` | 区域和账号 ID |
     | `${BUCKET}` | 放 JAR（`jars/`）和作业定义（`jobs/`）的桶 |
     | `${SECRET_PREFIX}` | 作业用到的密钥名称的公共前缀，例如 `flink/` |
     | `${LOG_GROUP}` | 应用写日志的日志组，例如 `/msf/orders-to-sr` |
     | `${MSK_CLUSTER}` | MSK 集群名；不用 MSK IAM 认证时删掉最后三条 `MskIam*` 语句 |
5. **并行度**：MSF 的并行度必须不小于 YAML 里的 `pipeline.parallelism`，否则 slot 不够，作业起不来。CDC 作业要调并行度就改 YAML，再把应用指向新的 YAML 版本；CDC 应用关闭自动扩缩。
6. **Checkpoint**：用 MSF 默认配置（60 秒）。CDC 从源库提交到 StarRocks 可查的延迟约 16–23 秒，由 sink 默认 15 秒的攒批间隔决定；源库写入很重时约 40 秒。
7. **固定作业定义的版本**：桶开了版本控制就在属性里写 `versionId`；没开就每个版本用一个新的对象键，不覆盖正在用的文件。这样上线和回滚都是一次明确的属性更新。
8. **控制台创建的应用**：默认的日志组 `/aws/kinesis-analytics/<应用名>` 不会自动授权给已有角色，改用角色有写权限的日志流。

## MSK 认证的写法

IAM 认证：

```sql
CREATE TEMPORARY TABLE events (...) WITH (
  'connector' = 'kafka',
  'topic' = 'app-events',
  'properties.bootstrap.servers' = '${secret_values.kafka_servers}',
  'properties.group.id' = 'sr-app-events',
  'properties.security.protocol' = 'SASL_SSL',
  'properties.sasl.mechanism' = 'AWS_MSK_IAM',
  'properties.sasl.jaas.config' = 'software.amazon.msk.auth.iam.IAMLoginModule required;',
  'properties.sasl.client.callback.handler.class' = 'software.amazon.msk.auth.iam.IAMClientCallbackHandler',
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);
```

SASL/SCRAM：和上面只有三行不同，用户名和密码放在 Secrets Manager 里。密码里不能有双引号（这是 JAAS 的格式限制）。

```sql
  'properties.security.protocol' = 'SASL_SSL',
  'properties.sasl.mechanism' = 'SCRAM-SHA-512',
  'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.scram.ScramLoginModule required username="${secret_values.kafka_user}" password="${secret_values.kafka_password}";',
```

## 写 StarRocks 的 SQL 表要用 JSON 格式

StarRocks SQL connector 默认用 CSV（制表符分隔）做 Stream Load，数据里有一个制表符，这一批就会被拒绝（`too many filtered rows`），作业进入重启循环。写 StarRocks 的表都加上：

```sql
  'sink.properties.format' = 'json',
  'sink.properties.strip_outer_array' = 'true'
```

## 操作耗时

| 操作 | 耗时 |
|---|---|
| 启动到 RUNNING | 156–186 秒 |
| 正常停止（自动做快照） | 约 50 秒 |
| 更新（改属性、换 JAR、改并行度；自动快照并恢复） | 200–231 秒 |
| 配置有错（缺属性、S3 对象不存在、密钥没权限、SQL 或 YAML 写错等） | 186–216 秒后回到 READY，CloudWatch 日志里写明原因，不会反复重启 |

## 更新失败

- **没有开启自动系统回滚的应用**（用 API 创建时默认不开）：新的定义通不过检查时，MSF 先做快照、停掉旧作业，新作业起不来，应用停在 READY。改好定义后再启动，会从这个快照恢复，数据不丢。
- **控制台创建的应用默认开启自动系统回滚**：更新失败后 MSF 把应用退回上一个版本并恢复运行，数据不丢不重。
- 上线前在 `describe-application` 里确认 `ApplicationSystemRollbackConfigurationDescription.RollbackEnabled`，先在测试应用上跑一遍新的定义，并对“应用不是 RUNNING”配告警。

## 告警

作业在运行期失败（StarRocks 不可达、密码失效等）时，Flink 按指数退避不断重启，而应用状态一直是 RUNNING。要配的 CloudWatch 告警：

- `fullRestarts` 有增长（JobManager 被替换时会从 0 重新计数，按“有增长”配，不按绝对值）；
- `numberOfFailedCheckpoints` 有增长，或 `lastCheckpointDuration` 长时间没有新值；
- `numberOfCompletedCheckpoints` 不再增长；
- Kafka 作业加 `records_lag_max`。

`downtime` 在作业反复重启期间一直是 0，不能用来告警。

## 停止、强制停止和密钥轮换

- 作业在重启循环里时，正常停止会失败（`Failed to take snapshot`）。用强制停止，再从最新快照启动。
- 密钥轮换：运行中的作业不会自己读新值。先更新 Secrets Manager，再对应用做一次停止 + 启动（已经因为 401 进入重启循环时用强制停止）。更稳妥的做法是新旧凭证并存一段时间：新建一个用户，切过去，再删旧用户。

## 明细表（DUPLICATE KEY）与重复

StarRocks SQL connector 是 at-least-once。

| 情形 | 明细表 |
|---|---|
| 正常停止后从最新快照启动；更新属性、换 JAR、改并行度 | 不重复 |
| StarRocks CN / FE 或 MSK broker 故障导致自动重启 | 会重复上一次 checkpoint 之后已写入的数据，最多一个 checkpoint 间隔（60 秒）的量 |
| 强制停止后从旧快照启动 | 重放的数据全部重复 |

写明细表的作业日常用正常停止；下游要能容忍故障时的少量重复，或按业务键去重，或改用主键表。主键表在以上情形下都不缺不重。

## StarRocks 侧

- **生产用 3 个 FE，作业里把 3 个 FE 都写上**：`jdbc-url: jdbc:mysql://fe1:9030,fe2:9030,fe3:9030`，`load-url: fe1:8030;fe2:8030;fe3:8030`（SQL 里是 `'jdbc-url'` 和 `'load-url'`）。这样 leader FE 停机时作业不重启、不中断写入；只写了一个 FE 的作业会重启几次，FE 回来后自己恢复。
- 单 FE 是单点：FE 停机期间不写入，恢复后作业靠自动重启追上，数据一致。
- CN 滚动重启（一次一台）不影响作业。CN 或 FE 卡死、崩溃时，作业重启若干次后自己追上，主键表逐行一致。
- CN 的内存上限按主机实际可用内存来设；不要把 FE 和 CN 放在同一台主机上。
- **超过 1 MB 的值**：StarRocks VARCHAR 上限 1,048,576 字节，MySQL 的 `LONGTEXT`、`JSON` 都映射到它。
  - 默认：超长的值变成 NULL（列可空时），作业不报错。
  - 加 `sink.properties.strict_mode: true`：这一批写入失败，作业进入重启循环，直到源库把这行改短或去掉这个选项。
  - 选哪种是业务决定。迁移前先在源库查一遍有没有超过 1 MB 的值。
- Flink 用的账号最小权限：CDC YAML 作业需要 `CREATE DATABASE`（或提前建好库）、`CREATE TABLE`，以及表上的 `SELECT, INSERT, UPDATE, DELETE, ALTER`；SQL 作业只需要目标表上的 `SELECT, INSERT, UPDATE, DELETE`。

## Kafka 侧

- 单个 broker 重启：作业不重启，不缺不重。
- **MSK 分区全部不可用**（例如 broker 磁盘写满）：作业一直是 RUNNING，不重启、checkpoint 不失败，日志里每分钟一条 `Failed to commit consumer offsets for checkpoint N`。MSK 恢复后自动继续，不缺不重。
  - 这时应用状态、`fullRestarts` 和 checkpoint 指标都正常，只有 `records_lag_max` 和“目标表不再有新数据”能看出来。MSK 侧对 `KafkaDataLogsDiskUsed` 和 `OfflinePartitionsCount` 配告警。
  - topic 要设保留时间或大小上限。磁盘写满后只扩容不够，要把 broker 逐个重启一遍。
- **自动扩缩**（只适用于 Kafka 作业）：CPU 低于 10% 满 6 小时后 MSF 会缩容，缩容前后数据不缺不重。CDC 作业不要开自动扩缩。

## 源库侧（MySQL CDC）

- RDS Multi-AZ 主备切换：binlog 连接约 80 秒后用 GTID 在新主库续传，作业不重启。前提是开启 GTID。
- **binlog 保留时间要大于应用可能停机的最长时间**（RDS：`CALL mysql.rds_set_configuration('binlog retention hours', N)`）。超过之后：
  - 应用能到 RUNNING，但作业马上进入重启循环，日志是 `The connector is trying to read binlog starting at ..., but this is no longer available on the server`。
  - 正常停止会失败，要强制停止，再不带快照启动，重新全量。
  - 重新全量不会删除停机期间源库删掉的行（主键表 upsert 不删行）。重新全量前先清空目标表，或事后按主键比对删除。
- 停机期间源库的 DDL 和数据变更，只要 binlog 还在，重启后按顺序补上。
- 大事务（例如一次更新近 200 万行）能正常同步，作业不重启。
- **没有主键的表**：要同时设 chunk key 和 transform 里的 `primary-keys`，否则作业进入重启循环：

  ```yaml
  source:
    scan.incremental.snapshot.chunk.key-column: nopk_db.events:ts
  transform:
    - source-table: nopk_db.events
      projection: \*
      primary-keys: ts,name
  ```

  `primary-keys` 要选业务上唯一的列组合，在这组列上完全相同的行到 StarRocks 里只剩一行。整库同步时只要有一张无主键的表没这样处理，整个作业就起不来，迁移前先查 `information_schema`。

## 未覆盖的故障

MSF 的计划内维护和可用区故障没有在真实环境里验证过。
