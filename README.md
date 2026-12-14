# msf-starrocks-launcher

两个启动器 JAR，用来在 Amazon Managed Service for Apache Flink（MSF，运行时 `FLINK-1_20`）上运行 **MySQL / Kafka → StarRocks** 作业，适合把阿里云 VVR 上的同类作业迁过来。

作业定义（CDC YAML 或 SQL 脚本）放在 S3，密码放在 Secrets Manager。MSF 应用只配置“去哪里读作业定义”和“去哪里读密钥”，换作业不需要重新打包 JAR。

## 下载

JAR 在 [v1.0.0 Release](../../releases/tag/v1.0.0)，文件名末尾是 SHA-256 的前 8 位：

| 文件 | 大小（字节） | SHA-256 |
|---|---|---|
| `cdc-yaml-launcher-3.7.0-1.20-4d507811.jar` | 68,520,922 | `4d507811adea20b1ba06962bf3e830d9bf037bcabc4419f633f91a5d2aafc803` |
| `flink-sql-launcher-1.20.3-1379ad01.jar` | 79,702,082 | `1379ad011bf674261fc4e5d15764adfc2a8c128dcb6d0c6814f4bedf5ceb610d` |

## 包含什么

**两个 JAR**

| JAR | 主类 | 支持的作业 | 打包的连接器 |
|---|---|---|---|
| CDC YAML 启动器 | `io.github.zackfairts.msf.launcher.cdc.CdcYamlApplication` | Flink CDC YAML：MySQL 整库 / 多表 → StarRocks，含 transform、route 和表结构变更 | MySQL CDC 源、StarRocks sink（Flink CDC 3.7.0） |
| SQL 启动器 | `io.github.zackfairts.msf.launcher.sql.FlinkSqlApplication` | Flink SQL 脚本：Kafka（MSK）→ StarRocks，以及用 SQL 写的 MySQL-CDC → StarRocks | `kafka`、`upsert-kafka`（含 MSK IAM 认证）、`mysql-cdc`、`starrocks`；格式 `json`、`csv`、`debezium-json`、`canal-json`、`maxwell-json`、`ogg-json` |

- 两个 JAR 都通过 `${secret_values.名称}` 从 Secrets Manager 取密码，日志和报错里的密钥值会被遮掉。
- **不支持其他目标**：JAR 里没有 Iceberg、Paimon、Hudi、JDBC、Elasticsearch 等连接器，YAML 或 SQL 里写了会报找不到连接器。

**仓库目录**

| 目录 | 内容 |
|---|---|
| `cdc-yaml-launcher/` | CDC YAML 启动器源码，以及对 StarRocks pipeline sink 的修补（见[实现说明](docs/internals.md#对上游-connector-的改动)） |
| `flink-sql-launcher/` | SQL 启动器源码 |
| `launcher-common/` | 两个启动器共用的代码：读运行时属性、读 S3、读 Secrets Manager、替换占位符、遮蔽密钥 |
| `build/` | 构建时运行的两个检查和修补程序 |
| `cloud/iam/` | MSF 服务角色的权限策略模板 |
| `examples/` | CDC YAML 示例（MySQL → StarRocks） |
| `e2e/` | 本地端到端测试用的作业定义和脚本 |
| `docs/` | 控制台操作文档和参考文档（见文末“更多文档”） |

同一份使用说明的 HTML 版（附示例 SQL 和服务角色策略）在 [`docs/msf-kafka-console-guide/`](docs/msf-kafka-console-guide/)，克隆后用浏览器打开 `index.html`。

## 使用说明：在 MSF 控制台提交一个作业

两个 JAR 都是固定的，不需要修改或重新打包。每个作业是一份放在 S3 上的定义文件（SQL 脚本或 CDC YAML）；MSF 应用通过几行运行时属性告诉 JAR 去哪里读定义、用哪些密钥。应用启动时，JAR 读取定义，把里面的占位符 `${secret_values.名称}` 换成 Secrets Manager 里的值，然后提交为一个 Flink 作业。

| 作业 | 用哪个 JAR | 作业定义 | 运行时属性组 |
|---|---|---|---|
| Kafka（MSK）→ StarRocks，或用 SQL 写的 MySQL-CDC → StarRocks | `flink-sql-launcher-1.20.3-1379ad01.jar` | SQL 脚本 | `SqlJob` + `SecretValues` |
| MySQL 整库/多表 → StarRocks（Flink CDC YAML） | `cdc-yaml-launcher-3.7.0-1.20-4d507811.jar` | CDC YAML | `CdcPipeline` + `SecretValues` |

下面以 Kafka（MSK）→ StarRocks 的 SQL 作业为例走一遍，截图来自东京区的中文控制台。CDC YAML 作业的步骤相同，不同的地方在[最后一小节](#cdc-yaml-作业的不同之处)。

### 1. 准备

| 项目 | 要求 |
|---|---|
| S3 | 从 [Release](../../releases/tag/v1.0.0) 下载 JAR，传到桶里（例如 `jars/`）；作业定义传到 `jobs/`。建议开启桶的版本控制（不开也能用，见第 8 步）。 |
| 密钥 | 在 Secrets Manager 里建「其他类型的密钥」，内容是一个 JSON 对象，键名就是占位符的名称（见下）。 |
| StarRocks 目标表 | SQL 作业要先建好目标表，作业不会自动建表。写入账号需要目标表的 `SELECT, INSERT, UPDATE, DELETE` 权限。 |
| MSF 服务角色 | 信任 `kinesisanalytics.amazonaws.com`；能读 S3 上的 JAR 和作业定义（含 `s3:GetObjectVersion`）、读上面的密钥、写 CloudWatch 日志、在 VPC 里创建网卡。策略模板：[`cloud/iam/msf-role-policy.template.json`](cloud/iam/msf-role-policy.template.json)。 |
| 网络 | 应用所在的子网和安全组能访问 MSK（9092，IAM 认证是 9098）、StarRocks FE（9030、8030）和每个 BE/CN 节点（8040），以及 S3 和 Secrets Manager（NAT 或 VPC Endpoint）。 |
| 日志流 | 在 CloudWatch 里建一个日志组和日志流，服务角色对它有写权限。 |

示例脚本 [`demo-order-events.sql`](docs/msf-kafka-console-guide/downloads/demo-order-events.sql) 用到两个密钥：

```json
{"kafka_servers": "b-1.<集群>.kafka.<区域>.amazonaws.com:9092,b-2.<集群>.kafka.<区域>.amazonaws.com:9092"}
```

```json
{"sr_host": "<FE 的地址>", "sr_user": "<写入用的账号>", "sr_password": "<密码>"}
```

### 2. 写作业定义

标准的 Flink SQL：一张 Kafka 源表、一张 StarRocks 结果表、一条 `INSERT`，完整示例见 [`demo-order-events.sql`](docs/msf-kafka-console-guide/downloads/demo-order-events.sql)。地址和密码写成占位符，例如结果表：

```sql
CREATE TEMPORARY TABLE order_events_sink (
  order_id STRING, user_id BIGINT, amount DECIMAL(10, 2), event_time TIMESTAMP,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'starrocks',
  'jdbc-url' = 'jdbc:mysql://${secret_values.sr_host}:9030',
  'load-url' = '${secret_values.sr_host}:8030',
  'username' = '${secret_values.sr_user}',
  'password' = '${secret_values.sr_password}',
  'database-name' = 'demo',
  'table-name' = 'order_events',
  'sink.properties.format' = 'json',
  'sink.properties.strip_outer_array' = 'true'
);
```

- 占位符只能写在 `WITH` 选项的值里，名称是密钥 JSON 里的键。
- StarRocks 结果表必须带 `sink.properties.format` 和 `sink.properties.strip_outer_array` 这两行。
- 脚本里可以用 `SET`、`CREATE`、`INSERT` 等语句，不能有 `SELECT` 这类查询语句；多条 `INSERT` 会合并成一个作业。文件编码用 UTF-8。
- 示例连的是 MSK 的明文监听端口（9092，不认证）。IAM 和 SASL/SCRAM 认证的写法见[部署和运维要点](docs/operations.md#msk-认证的写法)。

### 3. 创建应用

1. 打开 Managed Apache Flink 控制台，点「创建直播应用程序」（英文界面是 Create streaming application）。Apache Flink 版本默认是 2.3，改选 **1.20**。

   ![Apache Flink 版本选 1.20](docs/msf-kafka-console-guide/img/12_create_version.png)

2. 填应用程序名称。访问权限改选「从 Managed Service for Apache Flink 可以承担的 IAM 角色中进行选择」，选准备好的服务角色。

   ![应用名称和服务角色](docs/msf-kafka-console-guide/img/13_create_name_role.png)

3. 模板选「生产」，然后点页面底部的「创建直播应用程序」。应用立即创建完成，状态是「就绪」。

   模板是 MSF 控制台自带的一组默认配置，选「生产」是为了开启快照（停止和更新时不丢数据）。这个模板还会顺带把并行度设成 12、打开自动扩缩。**12 只是模板的起始值，不是这个作业需要的值**：不改的话，应用会按 12 个并行度启动，占 13 个 KPU。第 5 步会把它改成作业实际需要的值。

   ![「生产」模板预设的值](docs/msf-kafka-console-guide/img/15_create_template.png)

### 4. 填配置

在应用页点「配置」。要改的是下面 5 处，其余保持默认。

4. **应用程序代码位置**：桶填 `s3://<桶名>`，路径填 JAR 的对象键。

   ![代码位置](docs/msf-kafka-console-guide/img/21_cfg_code.png)

5. **扩展**：把模板带来的并行度 12 改成作业需要的值，并取消勾选「开启自动扩缩」。

   ![并行度和自动扩缩](docs/msf-kafka-console-guide/img/23_cfg_scaling.png)

   并行度是 Flink 同时处理数据的线程数。按作业类型来定：

   | 作业 | 并行度怎么填 |
   |---|---|
   | Kafka → StarRocks（SQL） | 不超过 topic 的分区数，多出来的线程没有分区可读。数据量小从 1 开始；消费跟不上（`records_lag_max` 持续增长）再往上加 |
   | MySQL → StarRocks（CDC YAML） | 不小于 YAML 里的 `pipeline.parallelism`（不写就是 1）。实际生效的是 YAML 里的值，见[下文](#cdc-yaml-作业的不同之处) |

   截图里填的是 1，因为示例的 topic `demo-order-events` 只有 2 个分区、数据量很小。生产作业按上表自己定。

   - **费用**：MSF 按 KPU 计费（1 KPU = 1 vCPU + 4 GB 内存），KPU 数 = 并行度 ÷ 每个 KPU 的并行度（默认 1），再加 1 个。并行度 1 是 2 个 KPU，模板默认的 12 是 13 个 KPU。
   - **为什么要关自动扩缩**：开着时，只把并行度改小不会生效，应用仍按 12 启动和计费。

6. **记录和监控**：日志流选「使用自定义日志流」，填准备好的日志流 ARN。

   ![自定义日志流](docs/msf-kafka-console-guide/img/24_cfg_logging.png)

7. **联网**：选「基于 Amazon MSK 集群的 VPC 配置」并选中集群，VPC、子网和安全组自动带出。StarRocks 在别的子网时改选「自定义 VPC 配置」。

   ![按 MSK 集群选网络](docs/msf-kafka-console-guide/img/25_cfg_network.png)

8. **运行时系统属性**：点「添加新项目」，填下面几行，然后点页面最底部的「保存更改」。组 ID 和键按表里的大小写填写。

   | 组 ID | 键 | 值 |
   |---|---|---|
   | `SqlJob` | `bucket` | SQL 脚本所在的桶名（不带 `s3://`） |
   | `SqlJob` | `key` | SQL 脚本的对象键，例如 `jobs/demo-order-events-v1.sql` |
   | `SqlJob` | `versionId` | **可选**，脚本的 S3 版本 ID，见下 |
   | `SecretValues` | `secretIds` | Secrets Manager 密钥的名称或 ARN，多个用逗号分隔 |

   ![运行时属性](docs/msf-kafka-console-guide/img/26_cfg_properties.png)

   `versionId` 填不填，取决于桶有没有开版本控制（S3 控制台 → 桶 →「属性」→「存储桶版本控制」）：

   | 桶的版本控制 | 怎么填 | 以后换脚本 |
   |---|---|---|
   | 已开启（推荐） | 填 `versionId`：S3 控制台打开脚本对象 →「版本」页签，复制当前版本的「版本 ID」 | 同名上传新脚本，把 `versionId` 改成新版本 ID |
   | 没开启，或不想用版本 ID | **不加 `versionId` 这一行**，只填 3 行 | 新脚本用新文件名上传（如 `...-v2.sql`），把 `key` 改成新文件名 |

   - 没开版本控制的桶填了 `versionId`，或者版本 ID 填错，应用起不来，日志里是 `Cannot read job definition s3://…`，3–4 分钟后回到「就绪」。
   - 不填 `versionId` 时，**不要覆盖应用正在用的那个文件**。应用每次重启（更新、扩缩、MSF 维护）都会重新读脚本，覆盖后的新脚本会在某次重启时悄悄生效。所以每个版本用一个新文件名，旧文件留着用来回滚。启动日志里会有一条 WARN 提醒没有固定版本。

### 5. 运行并确认数据在写入

9. 回到应用页点「运行」，保持默认的「使用最新快照运行」，再点「运行」。2–3 分钟后状态变为「正在运行」。

   ![应用正在运行](docs/msf-kafka-console-guide/img/34_running.png)

   如果 3–4 分钟后状态回到了「就绪」，说明配置或脚本有错，原因写在 CloudWatch 日志里（SQL 的错误带行号），改正后再运行。

用任意 MySQL 客户端连 StarRocks，隔几秒查一次，行数和最新时间应该在增长：

```sql
SELECT COUNT(*) AS row_count, MAX(event_time) AS latest_event
FROM demo.order_events;
```

CloudWatch 日志里有一行以 `Loaded Flink SQL script from s3://…` 开头，记录了这次实际读到的文件、版本和 SHA-256，可以用来核对。

应用状态是「正在运行」不代表数据一定在写入：StarRocks 连不上时作业会不断自动重启，而状态不变。建议对 CloudWatch 指标 `fullRestarts` 有增长配置告警。

### 6. 修改作业、停止和启动

上线新版本的 SQL：

1. 上传新脚本：
   - 用 `versionId` 的：以同样的文件名上传，在对象的「版本」页签里复制新的版本 ID；
   - 不用 `versionId` 的：以新的文件名上传，例如 `jobs/demo-order-events-v2.sql`。
2. 在 MSF 应用的「配置」→「运行时系统属性」里，把 `versionId` 换成新的版本 ID，或者把 `key` 换成新的文件名。
3. 还原配置保持默认的「使用最新快照更新」，点「保存更改」。

   ![只改 versionId 这一行](docs/msf-kafka-console-guide/img/44_update_properties.png)

MSF 会自动做快照、用新脚本从快照恢复，约 3.5 分钟后回到「正在运行」，期间的数据不丢不重。只上传文件、不改属性，运行中的作业不会换脚本。退回旧版本是同样的操作，把 `versionId` 或 `key` 改回去。这种更新方式适用于加字段这类不改变作业结构的修改；改动 JOIN、聚合等逻辑前，先在测试应用上验证能否从快照恢复。

停止和启动：点「停止」（约 50 秒，自动做快照）；再次「运行」时保持「使用最新快照运行」，作业从停止的位置继续。

### CDC YAML 作业的不同之处

控制台步骤和上面一样，下面几处不同：

- **JAR**：代码位置填 `cdc-yaml-launcher-3.7.0-1.20-4d507811.jar` 的对象键。
- **作业定义**：一份 Flink CDC YAML，地址、账号和密码写成占位符。从示例 [`examples/mysql-to-starrocks.yaml`](examples/mysql-to-starrocks.yaml) 开始改：RDS MySQL 8.x 多表 → StarRocks，已带 TLS 选项、transform 和 route。把 `tables`、`route` 换成自己的库表，再上传到 S3。
  - 源表里有 MySQL `SET` 类型的列时，作业会失败（`Unsupported CDC data type ARRAY<STRING>`），`CAST` 也不行，要用 transform 的 `projection` 去掉这一列，示例里有写法。其他源库要求见[迁移说明](docs/migrate-from-vvr.md#cdc-yaml)和[运维要点](docs/operations.md#源库侧mysql-cdc)。
- **密钥**：示例 YAML 用到 7 个占位符，建两个密钥（「其他类型的密钥」，明文选项卡里填 JSON），名称自定，例如 `flink/mysql` 和 `flink/starrocks`：

  ```json
  {"mysql_host": "<RDS 终端节点>", "mysql_port": 3306, "mysql_user": "<CDC 账号>", "mysql_password": "<密码>"}
  ```

  ```json
  {"sr_host": "<FE 的地址>", "sr_user": "<写入用的账号>", "sr_password": "<密码>"}
  ```

  键名要和 YAML 里 `${secret_values.键名}` 的一致。MySQL 账号的权限：`GRANT SELECT, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO ...`（示例 YAML 设了 `debezium.snapshot.locking.mode: none`，不需要 `RELOAD`）；StarRocks 账号的权限：`CREATE DATABASE ON CATALOG default_catalog`、`CREATE TABLE ON ALL DATABASES`，以及 `SELECT, INSERT, UPDATE, DELETE, ALTER ON ALL TABLES IN ALL DATABASES`（`ALTER` 用于同步源表的 DDL；目标库事先建好时可以不给 `CREATE DATABASE`）。规则见[作业定义的规则](docs/job-definition-rules.md#密钥)。
- **运行时系统属性**：组 ID 换成 `CdcPipeline`，键相同。

  | 组 ID | 键 | 值 |
  |---|---|---|
  | `CdcPipeline` | `bucket` | YAML 所在的桶名 |
  | `CdcPipeline` | `key` | YAML 的对象键，例如 `jobs/orders-v1.yaml` |
  | `CdcPipeline` | `versionId` | 可选，YAML 的 S3 版本 ID，填法和换版本的做法同上 |
  | `SecretValues` | `secretIds` | 上面两个密钥的名称或 ARN，用逗号分隔，例如 `flink/mysql,flink/starrocks` |

- **并行度**：CDC 作业的并行度只看 YAML 里的 `pipeline.parallelism`（不写就是 1）。控制台「扩展」里的并行度要不小于 YAML 里的值，并取消勾选「开启自动扩缩」；要调并行度就改 YAML，再按上面的方法让应用换到新版 YAML。
- **联网**：应用所在的子网和安全组要能访问 MySQL（3306）和 StarRocks；没有 MSK 时「联网」选「自定义 VPC 配置」，手工选 VPC、子网和安全组。
- **目标表**：不需要先建，CDC 作业会按源表结构在 StarRocks 里建表。
- **确认**：CloudWatch 日志里有一行以 `Loaded Flink CDC pipeline definition from s3://…` 开头，记录这次实际使用的 YAML；在 StarRocks 里查目标表的行数，和源库对比。

## 运行时属性

属性组名和键区分大小写。

| 组 ID | 键 | 必填 | 说明 |
|---|---|---|---|
| `CdcPipeline` 或 `SqlJob` | `bucket` | 是 | 作业定义所在的桶 |
| | `key` | 是 | 作业定义的对象键 |
| | `versionId` | 否 | 固定对象版本。桶开了版本控制时建议填；不填时每个版本用新的对象键 |
| | `region` | 否 | 桶所在区域，默认与应用相同 |
| `SqlJob` | `pipelineName` | 否 | 作业名；也可以在脚本里写 `SET 'pipeline.name' = '...'` |
| `SecretValues` | `secretIds` | 有占位符时必填 | 逗号分隔的 Secrets Manager 密钥名或 ARN，每个密钥是一个 JSON 对象 |
| | `region` | 否 | 密钥所在区域 |

CDC 作业的并行度只看 YAML 里的 `pipeline.parallelism`（不写就是 1）；SQL 作业的并行度跟随 MSF 的并行度。

## 构建

需要 JDK 17（字节码目标是 Java 11）：

```bash
mvn clean verify
```

产物是 `cdc-yaml-launcher/target/cdc-yaml-launcher-3.7.0-1.20.jar` 和 `flink-sql-launcher/target/flink-sql-launcher-1.20.3.jar`。上传到 S3 时建议在文件名里带上内容哈希，换 JAR 就是把应用指向新的对象键，回滚就是指回旧的。

## 更多文档

- [部署和运维要点](docs/operations.md)：网络和 IAM、MSK 认证写法、告警、停止和密钥轮换、StarRocks / Kafka / MySQL 各侧故障时的行为
- [作业定义的规则](docs/job-definition-rules.md)：密钥和占位符、SQL 脚本支持的语句和 `SET` 参数、日志里的密钥保护
- [从阿里云 VVR 迁移](docs/migrate-from-vvr.md)：要改写的 SQL、StarRocks 参数、CDC YAML 选项、类型映射和 DDL 同步
- [实现说明](docs/internals.md)：组件版本、构建检查、对上游 connector 的两处改动、已知问题、本地端到端测试
