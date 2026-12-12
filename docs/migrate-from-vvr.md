# 从阿里云 VVR 迁移

[返回 README](../README.md)

VVR 作业里的 `${secret_values.名称}` 不需要改写：在 Secrets Manager 建一个 JSON 密钥，把同名变量放进去，`secretIds` 指向它即可。下面是在开源 Flink 1.20 上要改的地方。

## SQL 脚本

| VVR 写法 | 开源 Flink 1.20 的报错 | 改写 |
|---|---|---|
| 未加反引号的列名 `model` | `SQL parse failed. Encountered "model"`（`MODEL` 在 1.20 是保留字） | `` `model` `` |
| `DATE_SUB(NOW(), 6)` | `No match found for function signature DATE_SUB` | `CAST(NOW() - INTERVAL '6' DAY AS DATE)` |
| BIGINT 列和 `''` 比较，如 `serverTime = ''` | `Unable to find common type of ... BIGINT and CHAR(0)` | 删掉这个条件，保留 `serverTime IS NULL` |
| VVR 专有的 `SET` 参数 | 启动器直接报错并带行号 | 删掉，或改到 MSF 应用配置里 |

- **时区**：MSF 的 JVM 时区是 UTC。`FROM_UNIXTIME(eventTime/1000-28800)` 这类写法的结果取决于会话时区。先确认 VVR 作业实际生效的 `table.local-time-zone`，不是 UTC 时在脚本开头加 `SET 'table.local-time-zone' = '...'`。
- 其他 VVR 专有函数和参数，迁移前对全部脚本批量扫描一遍。

## StarRocks

- **`sink.properties.warehouse: flink`**：开源版 StarRocks 存算分离不支持多 warehouse（`Warehouse name: flink not exist`）。删掉这一行，或改成 `default_warehouse`。
- `table.create.properties.replication_num: 3`：存算分离集群接受，不用改。
- SQL connector 不会自动建表，目标表要先建好；CDC YAML 会自动建表。
- 写 StarRocks 的 SQL 表要指定 JSON 格式，见[运维要点](operations.md#写-starrocks-的-sql-表要用-json-格式)。

## CDC YAML

- **MySQL 8.x 的 `caching_sha2_password`**（RDS MySQL 8.4 的默认）：报 `Error to list databases: Public Key Retrieval is not allowed`。在 source 里加三行走 TLS：

  ```yaml
  jdbc.properties.useSSL: true
  jdbc.properties.requireSSL: true
  debezium.database.ssl.mode: required
  ```

  不走 TLS 时改用 `jdbc.properties.allowPublicKeyRetrieval: true` 和 `debezium.database.allowPublicKeyRetrieval: true`。
- **`pipeline.parallelism`**：不写就是 1，MSF 上设的并行度不起作用。全量阶段想快要在 YAML 里写明（并行度 2 时约 600 万行 10 分钟，并行度 1 时约 20 分钟）。
- **整库、分库分表**：`tables: wh_db.\.*`、`route` 里 `source-table: shard_db.t_order_\.*` 合并到一张表、`replace-symbol`，在并行度 4 下全量和增量都逐行一致。
- **`SET` 类型的列**：作业失败（`Unsupported CDC data type ARRAY<STRING>`），`CAST` 也不行。用 projection 把该列排除。
- **`TIME` 列**：值超出 00:00–24:00（MySQL 允许 ±838 小时）时作业失败。
- **目标库**：账号没有 `CREATE DATABASE` 权限时要提前建好库。

### 类型映射（Flink CDC 3.7.0 StarRocks pipeline sink）

| MySQL 类型 | StarRocks 中的结果 |
|---|---|
| 整数（含 UNSIGNED）、FLOAT、DOUBLE、DECIMAL、BOOL、CHAR / VARCHAR / TEXT、DATE、YEAR、ENUM、JSON | 一致（含极值、NULL、中文、emoji、引号、换行、控制字符） |
| DATETIME(n) / TIMESTAMP(n) 带小数秒 | 小数秒被丢弃，只到秒。用 SQL 写的 mysql-cdc 作业保留微秒 |
| TIME(6) | 存成 VARCHAR，只到毫秒 |
| BINARY / VARBINARY / BLOB / BIT(n>1) | 存成 Base64 文本 |
| SET | 不支持 |

### DDL 同步（默认 `schema.change.behavior: lenient`）

| 源库 DDL | StarRocks 侧 |
|---|---|
| `ADD COLUMN`，表没有 transform | 自动加列，带默认值和注释 |
| `ADD COLUMN`，projection 是显式列清单 | 新列不会同步。要跟随加列，projection 写成 `\*, 表达式 as 新列` |
| `MODIFY COLUMN` 改类型（加长 VARCHAR、`INT → BIGINT`、加宽 DECIMAL；一条 `ALTER` 里多个 `MODIFY` 也可以） | 自动修改，保留目标列的默认值（依赖本项目对 connector 的修补，见[实现说明](internals.md#对上游-connector-的改动)） |
| `MODIFY COLUMN` 改成 StarRocks 转不了的类型（如 `BIGINT → DECIMAL(30,0)`） | 作业进入重启循环，按下面“改类型失败的恢复”处理 |
| `DROP COLUMN` | 目标列保留，之后变更的行该列为 NULL |
| `RENAME COLUMN` | 目标表新增新名字的列，旧列保留 |
| `TRUNCATE TABLE` | 被忽略，目标表数据要人工清理 |

`schema.change.behavior: evolve` 会把 `ADD`、`DROP`、`RENAME COLUMN` 原样作用到 StarRocks（列真的被删、被改名）。

不要用 `exclude.schema.changes: [alter.column.type]` 回避改类型的问题：源库 `INT → BIGINT` 之后作业不报错，但这一列会被写成 0。

**大表改类型**：StarRocks 需要重写数据的列变更（如 DECIMAL 改精度）超过 45 秒没做完时，作业主动失败并重启，日志是 `StarRocks is still changing a column of <库>.<表> ...`，StarRocks 做完后自己恢复，不丢数据。期间这条管道暂停同步，所以对大表改类型前要估计 StarRocks 重写这张表的时间。

**改类型失败的恢复**：日志里是 `Failed to apply schema change ... Can not change <旧类型> to <新类型>`，应用仍是 RUNNING。不用停应用：

1. 在 StarRocks 里按新类型建一张结构相同的表 `t_fix`。
2. `INSERT INTO t_fix SELECT ... FROM t`（那一列 `CAST` 成新类型）。
3. `ALTER TABLE t SWAP WITH t_fix`，然后删掉 `t_fix`。
4. 作业下一次自动重启时重发同一条 `MODIFY COLUMN`，类型已经相同，作业恢复并补上积压的变更。

### 新增表

| 做法 | 结果 |
|---|---|
| 改 YAML 加表，把应用指向新版 YAML | MSF 自动快照并恢复，新表做全量，旧表从断点继续 |
| `scan.newly-added-table.enabled: true`，源库新建了匹配 `tables` 的表 | 运行中不会同步；下一次重启或更新时做全量并接上增量 |
| `scan.binlog.newly-added-table.enabled: true`（上一项为 `false`） | 运行中新建的表从 binlog 开始同步，不用重启 |
| 两个都设 `true` | 启动失败：`If both ... are true, data maybe duplicate after restore` |
