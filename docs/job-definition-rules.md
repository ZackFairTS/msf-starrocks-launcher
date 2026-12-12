# 作业定义的规则

[返回 README](../README.md)

## 文件

- 必须是 UTF-8（带不带 BOM 都可以）。GBK、UTF-16 的文件直接报错。
- 启动日志记录这次实际用的对象：`s3://.../job.sql (served version ..., etag ..., N bytes, sha256 ...)`。
- 每次 MSF 重新运行 `main`（启动、更新、伸缩、维护重启）都会重新读取。没配 `versionId` 时，S3 上被覆盖的文件会在下一次重启时生效，日志里有一条 WARN。生产环境请配 `versionId`，或者每个版本用新的对象键、不覆盖正在用的文件。

## 密钥

- 每个密钥必须是 JSON 对象。作业定义里没有占位符时不访问 Secrets Manager。
- 可以用名字或完整 ARN 引用；支持客户托管 KMS 密钥加密的密钥（角色要有 `kms:Decrypt`）、另一个区域的密钥（`SecretValues.region`）和多行的值（PEM）。
- 只读取作业定义里用到的 key，其余忽略。所以 RDS 风格的密钥（都有 `username`、`password`、`host`）可以同时列出，只要作业不用这些重名的 key。
- 用到的 key，值必须是字符串、数字或布尔值；在两个密钥里取值不同时直接报错。
- 缺少变量时报错只列出变量名，不打印任何值。

```json
{"mysql_host": "orders-db.xxxx.ap-northeast-1.rds.amazonaws.com", "mysql_port": 3306,
 "mysql_user": "cdc_reader", "mysql_password": "..."}
```

## 密钥不会进日志

- 启动器不打印语句文本和密钥值，日志只记录语句数量。
- Flink 和 connector 的报错会引用语句片段（例如建表失败时的全部表选项）。`main` 抛出的异常（含整条 cause 链）在离开前会把其中的密钥值换回占位符名，例如 `Encountered "${secret_values.sr_user}"`。
  - 能识别：原值、SQL 引号加倍、SQL 解析器的反斜杠和 `\uXXXX` 转义、JSON 转义、URL 编码；多行的值逐行识别（每行不少于 8 个字符）。
  - 不替换：短于 3 个字符的值、不超过 5 位的纯数字、`true` / `false`。
  - 识别不了：大小写被转换过的值、`user:password` 整体 Base64 后的串、正则转义过的值。
  - 替换后再检查一遍；仍有密钥值时只抛一个不带原文的异常（保留堆栈）。
- StarRocks connector 打印 `Authorization: Basic ...` 的那条日志已在构建时去掉，见[实现说明](internals.md#已知问题)。
- **占位符只放在 `WITH` 选项和 YAML 的值里。** 放在查询里的值（`WHERE` 里的字面量、hint 里的选项）会进入算子名，出现在 Flink UI 和日志里。

## 占位符

**CDC YAML**

- 先把 YAML 解析成树，只替换字符串节点；注释里的占位符忽略。替换后重新序列化，所以值里含 `: # ' " \ ${` 或换行都安全。没有占位符时原文不变。
- 占位符只能出现在值里，出现在 key 里报错。
- 同一层里重复的 key 报错（带行号）。Flink CDC 自己的解析器遇到重复 key 会悄悄用后一个。
- YAML 语法错误只报位置和提示（如“引号没有闭合”“用了 tab 缩进”），不转述解析器的原文，因为原文可能引用到直接写在文件里的密码。引号或方括号没有闭合时，同时给出解析器停下的位置和这个值开始的位置。

**SQL 脚本**（词法分析区分代码、单引号、双引号、反引号和注释）

- 注释里的占位符忽略。
- `'...'` 内 `'` 转义为 `''`；`` `...` `` 内 `` ` `` 转义为 ``` `` ```；`"..."` 内 `"` 转义为 `""`。
- 不在引号里时，只允许值是一个普通标识符或整数（如 `orders_v2`、`42`），其他值报错并要求放进引号。
- hint（`/*+ ... */`）里的字符串按同样的规则转义。

**两种都适用**

- 写错的占位符直接报错（SQL 带行号），不会把字面文本当成主机名或密码。会被判为写错的写法：`${secret_values.}`、名字里有空格或中文、少了右花括号、大写 `${SECRET_VALUES.pw}`、`${secret_value.pw}`、`${{secret_values.pw}}`、`{{ secret_values.pw }}`、`{secret_values.pw}`、`$secret_values.pw`、`$` 和 `{` 之间有空格。
- 报错只显示占位符开头到名字结束的部分，不显示这一行后面的内容。
- 值里不能出现字面的 `${secret_values...}` 文本（注释里可以）。

## SQL 脚本

- 语句按顶层 `;` 切分（字符串和注释里的不算），报错带行号。LF、CR LF 和单独的 CR 换行都认。
- **定义类语句按脚本顺序执行**：`CREATE`、`DROP`、`ALTER`、`USE` 在各自的位置生效，每个 INSERT 按它上方的定义来规划。
- **`SET` / `RESET` 对整个作业生效，必须写在第一个 INSERT 之前**，写在后面直接报错。
- **所有 INSERT 合并成一个作业**，一个脚本只占一个 MSF 应用。`BEGIN STATEMENT SET; ... END;`、`EXECUTE STATEMENT SET BEGIN ... END;`、`EXECUTE INSERT` 会被展开。
- 注释去掉，hint（`/*+ OPTIONS(...) */`、`STATE_TTL`、join hint 等）原样保留。
- 允许的语句：`SET`、`RESET`、`CREATE`、`DROP`、`ALTER`、`USE`、`LOAD` / `UNLOAD MODULE`、`INSERT`。拒绝的语句（报错带行号）：
  - 查询类：`SELECT`、`WITH`、`VALUES`、`SHOW`、`DESCRIBE`、`EXPLAIN`；
  - 会另起作业的：`CREATE TABLE ... AS SELECT`、物化表、`EXECUTE PLAN`、`CALL`、`ANALYZE`、`TRUNCATE` 等。CTAS 改写成 `CREATE TABLE` 加 `INSERT INTO`；
  - `ADD JAR` / `REMOVE JAR`；
  - 没有 INSERT 的脚本。
- **UDF**：`CREATE TEMPORARY FUNCTION f AS '包.类名' USING JAR 's3://<bucket>/jars/udf.jar';`。UDF JAR 按 Java 11 编译，Flink 依赖用 `provided`，角色要能读这个对象。
- **`SET` 只接受这些 key**：Flink 1.20 定义的 `table.*` 选项、`pipeline.name`、`pipeline.object-reuse`、`pipeline.operator-chaining.enabled`、`pipeline.auto-watermark-interval`、`execution.buffer-timeout.interval`、`execution.buffer-timeout.enabled`、`execution.runtime-mode`（只能是 `streaming`），以及 Flink 1.20 仍然认的旧名字。其他 key 报错并带行号：
  - 拼错的 `table.*` key 和开源 Flink 1.20 没有的 key；
  - 前后带空格的 key；
  - 由 MSF 管理的配置（`execution.checkpointing.*`、`state.*`、`restart-strategy*`、`execution.savepoint*`、`execution.state-recovery.*`、`parallelism.*`、`pipeline.max-parallelism`、`table.exec.resource.default-parallelism`、`execution.target`、`pipeline.jars`、`table.dml-sync` 等），要改到 MSF 应用配置里；
  - 不认识的 key（包括 VVR 专有参数）。
