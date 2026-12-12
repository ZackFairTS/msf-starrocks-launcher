# 实现说明

[返回 README](../README.md)

## 组件版本

| 组件 | 版本 |
|---|---|
| Flink（`provided`，由 MSF 提供） | 1.20.3 |
| Flink CDC（cli + pipeline-connector-mysql / starrocks） | 3.7.0-1.20 |
| flink-sql-connector-mysql-cdc | 3.7.0-1.20 |
| flink-connector-kafka（非 shaded 版，配合 MSK IAM） | 3.4.0-1.20 |
| aws-msk-iam-auth（不能升级：2.3.5 起是 Java 17 字节码，MSF 的 Flink 1.20 跑在 Java 11 上） | 2.3.4 |
| flink-connector-starrocks（≥1.2.9 才支持 `sink.properties.warehouse`） | 1.2.17_flink-1.20 |
| mysql-connector-j | 8.4.0 |
| AWS SDK v2（S3、Secrets Manager，url-connection 客户端） | 2.60.1 |

## 构建检查

`mvn clean verify` 跑单元测试（其中几个在真实的 TableEnvironment 上运行），并做三项检查，任何一项不过都会 BUILD FAILURE：

- `maven-enforcer-plugin` 的 `enforceBytecodeVersion`（上限 Java 11）检查所有打进 JAR 的依赖。
- shade 之后运行 `build/RedactStreamLoadLog.java`，去掉 StarRocks connector 打印凭证的那条日志。
- `build/CheckPatchedCatalog.java`（只对 CDC JAR）：JAR 里的 `StarRocksEnrichedCatalog` 必须是修补过的类，且 JAR 里不能有依赖带来的签名文件（`META-INF/*.SF` 等）。有签名文件的 JAR 在 MSF 上会报 `Invalid signature file digest for Manifest main attributes`。

要用 `clean`：在旧的 shade 产物上再 shade 一次会出现虚假的类重叠告警。在子模块里给 shade 插件加过滤器时写成 `<filters combine.children="append">`，否则会覆盖父 POM 里去掉签名文件的过滤器。

`e2e/regression/run.sh` 用整个 JAR 在本地服务上再验证一遍报错、语句顺序、hint 和密钥替换等行为。

## 对上游 connector 的改动

两个 JAR 里的 connector 都是 Maven Central 上的发布版，只有两处不同：

| 改动 | 涉及的 JAR | 做法 |
|---|---|---|
| StarRocks Stream Load SDK 不再把 `Authorization: Basic ...` 打进日志 | 两个 | 构建时改掉 `DefaultStreamLoader` 里一条日志的格式串 |
| CDC 的 StarRocks sink 改列类型时保留目标列的默认值和可空性 | CDC | `cdc-yaml-launcher/src/main/java/org/apache/flink/cdc/connectors/starrocks/sink/StarRocksEnrichedCatalog.java` 是 Flink CDC 3.7.0 同名类的副本，只改了 `alterColumnType`；shade 时排除上游的类 |

**第二处改动的原因**：源库 `ALTER TABLE ... MODIFY COLUMN` 改类型时，Flink CDC 3.7.0 发给 StarRocks 的语句不带默认值。目标列有默认值时 StarRocks 报 `Can not change default value`；目标列可空而源列 `NOT NULL` 时报 `Can not change from nullable to non-nullable`。作业每次重启都重发同一条语句，永远恢复不了，而应用状态一直是 RUNNING。`MODIFY status VARCHAR(32) NOT NULL DEFAULT ''` 这类 DDL 很常见。

修补后的行为：

- 改类型前读目标列现在的可空性、默认值和注释，语句写成 `MODIFY COLUMN c <新类型> <目标列的可空性> DEFAULT "<目标列的默认值>"`。列名不区分大小写，`DATETIME` 列的 `CURRENT_TIMESTAMP` 不加引号。
- 可空的列不会被改成 `NOT NULL`；`NOT NULL` 的列在源列变成可空时跟着变成可空。
- 等 StarRocks 的列变更任务结束再继续写数据，最多 45 秒。超过 45 秒时作业主动失败并重启，StarRocks 做完后自己恢复。不一直等，是因为 Flink CDC 发起表结构变更的算子有自己的超时（`schema-operator.rpc-timeout` 调大也不起作用），超时后的报错看不出原因，恢复也更慢。
- 源库同时改了默认值时，目标列的默认值不变（StarRocks 不支持改默认值）。CDC 每行都带全部列的值，不影响数据。
- StarRocks 自己做不了的类型转换仍会让作业进入重启循环，恢复办法见[迁移说明](migrate-from-vvr.md#ddl-同步默认-schemachangebehavior-lenient)。

升级 Flink CDC 时：对比新版的 `StarRocksEnrichedCatalog.java`，上游已修复就删掉这个副本和 `pom.xml` 里的过滤器。

## 已知问题

1. **StarRocks connector 原本会在 INFO 日志里打印 `Authorization: Basic <base64(user:password)>`，两个 JAR 已在构建时去掉。** Stream Load SDK 的 `DefaultStreamLoader.start()` 无条件打印请求头，而 MSF 不允许应用改 Log4j 配置。构建最后一步只改这个类里的一个字符串常量，日志变成 `defaultHeaders : <redacted>`；找不到这条日志时构建失败。仍建议用最小权限账号写 StarRocks，并限制 CloudWatch 日志组的读权限。自己扫描 MSF 日志时注意：MSF 把 `&`、`<`、`>` 写成 `\u0026` 这样的转义。
2. **SQL 启动器依赖 MSF 提供 `flink-table-planner-loader` 和 `flink-table-runtime`**，MSF 的 Flink 1.20 运行时提供这两个包。
3. **启动器提交作业后不等待结果。** MSF 用和 Flink Web UI 相同的方式提交应用，这种方式下 `TableResult.await()` 会抛 `The Job Result cannot be fetched through the Job Client when in Web Submission`，所以 `main` 提交完就返回。
4. CDC sink 丢弃小数秒、二进制列写成 Base64、不支持 `SET`、超过 1 MB 的值变成 NULL，都是 Flink CDC 3.7.0 和 StarRocks 的行为，见[迁移说明](migrate-from-vvr.md#类型映射flink-cdc-370-starrocks-pipeline-sink)和[运维要点](operations.md#starrocks-侧)。

## 本地端到端测试（`e2e/`）

本地用 moto 模拟 S3 和 Secrets Manager，用 Docker 跑 MySQL 8.4、Kafka 3.9.1 和 StarRocks。`LocalRunner` 按 MSF 的方式加载 JAR：独立的 ClassLoader（直接放在 `-cp` 上会导致 ClassCastException）、注册为 `pipeline.jars`、开启 5 秒 checkpoint。

```bash
# 1. 依赖服务（容器名与端口见 e2e/*.sql 与 aws_setup.py）
moto_server -p 15000 &
python3 e2e/aws_setup.py e2e/cdc-orders-v1.yaml pipelines/cdc-orders-v1.yaml \
                         e2e/kafka-to-starrocks.sql jobs/kafka-to-starrocks.sql \
                         e2e/mysql-cdc-to-starrocks.sql jobs/mysql-cdc-to-starrocks.sql
# 2. 运行（属性文件是 MSF 运行时属性的 JSON 形式）
e2e/run-local.sh cdc props-cdc.json
e2e/run-local.sh sql props-sql.json
```

属性文件示例：

```json
[{"PropertyGroupId":"CdcPipeline","PropertyMap":{"bucket":"e2e","key":"pipelines/cdc-orders-v1.yaml"}},
 {"PropertyGroupId":"SecretValues","PropertyMap":{"secretIds":"e2e/mysql,e2e/starrocks"}}]
```

`run-local.sh` 会把 AWS 端点强制设为 `localhost:15000`，并清除 `AWS_PROFILE` 和 `AWS_SESSION_TOKEN`，避免误连真实账号。
