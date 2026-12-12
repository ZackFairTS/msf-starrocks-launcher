/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.cdc.connectors.starrocks.sink;

import org.apache.flink.util.Preconditions;
import org.apache.flink.util.StringUtils;

import io.github.zackfairts.msf.launcher.cdc.ModifyColumn;

import com.starrocks.connector.flink.catalog.StarRocksCatalog;
import com.starrocks.connector.flink.catalog.StarRocksCatalogException;
import com.starrocks.connector.flink.catalog.StarRocksColumn;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

/**
 * An enriched {@code StarRocksCatalog} with more schema evolution abilities.
 *
 * <p>Copied from Flink CDC 3.7.0 (Apache License 2.0). The only change is {@link #alterColumnType};
 * see the comment above it. The shaded JAR leaves out the upstream class of the same name.
 */
public class StarRocksEnrichedCatalog extends StarRocksCatalog {
    public StarRocksEnrichedCatalog(String jdbcUrl, String username, String password) {
        super(jdbcUrl, username, password);
    }

    private static final Logger LOG = LoggerFactory.getLogger(StarRocksEnrichedCatalog.class);

    public void truncateTable(String databaseName, String tableName)
            throws StarRocksCatalogException {
        checkTableArgument(databaseName, tableName);
        String alterSql = this.buildTruncateTableSql(databaseName, tableName);
        try {
            // TRUNCATE TABLE is not regarded as a column-based schema change for StarRocks, so
            // there's no need to check the evolution state.
            executeUpdateStatement(alterSql);
        } catch (Exception e) {
            LOG.error(
                    "Failed to truncate table `{}`.`{}`. SQL executed: {}",
                    databaseName,
                    tableName,
                    alterSql);
            throw new StarRocksCatalogException(
                    String.format("Failed to truncate table `%s`.`%s`.", databaseName, tableName),
                    e);
        }
    }

    public void dropTable(String databaseName, String tableName) throws StarRocksCatalogException {
        checkTableArgument(databaseName, tableName);
        String alterSql = this.buildDropTableSql(databaseName, tableName);
        try {
            // like TRUNCATE TABLE, DROP TABLE isn't a column-affecting operation and `executeAlter`
            // method isn't appropriate.
            executeUpdateStatement(alterSql);
        } catch (Exception e) {
            LOG.error(
                    "Failed to drop table `{}`.`{}`. SQL executed: {}",
                    databaseName,
                    tableName,
                    alterSql);
            throw new StarRocksCatalogException(
                    String.format("Failed to drop table `%s`.`%s`.", databaseName, tableName), e);
        }
    }

    public void renameColumn(
            String databaseName, String tableName, String oldColumnName, String newColumnName)
            throws StarRocksCatalogException {
        checkTableArgument(databaseName, tableName);
        Preconditions.checkArgument(
                !StringUtils.isNullOrWhitespaceOnly(oldColumnName),
                "old column name cannot be null or empty.");
        Preconditions.checkArgument(
                !StringUtils.isNullOrWhitespaceOnly(newColumnName),
                "new column name cannot be null or empty.");
        String alterSql =
                this.buildRenameColumnSql(databaseName, tableName, oldColumnName, newColumnName);
        try {
            executeUpdateStatement(alterSql);
        } catch (Exception e) {
            LOG.error(
                    "Failed to alter table `{}`.`{}` rename column {} to {}. SQL executed: {}",
                    databaseName,
                    tableName,
                    oldColumnName,
                    newColumnName,
                    alterSql);
            throw new StarRocksCatalogException(
                    String.format(
                            "Failed to alter table `%s`.`%s` rename column %s to %s.",
                            databaseName, tableName, oldColumnName, newColumnName),
                    e);
        }
    }

    // ---------------------------------------------------------------------------------------------
    // msf-starrocks-launcher: this method differs from Flink CDC 3.7.0. Upstream sends
    // "MODIFY COLUMN `c` <new type> <NULL | NOT NULL>" without the default of the column. StarRocks
    // refuses that for every column that has a default, and for a nullable column when the source
    // column is NOT NULL, so the pipeline failed on every restart. Here the definition keeps the
    // nullability, default and comment of the target column, and the call returns when StarRocks
    // has finished the change, so rows of the new type are not loaded into the old column.
    //
    // The wait is short on purpose. The schema operator that asked for the change gives up after a
    // timeout of the Flink cluster (measured on MSF: 60 seconds at first, later 180 or 300), fails
    // with a message that names no cause, and a request sent after that is answered only when the
    // next timeout has passed. So a change that StarRocks has not finished in time fails here with
    // a message that says so. The job restarts and the event is applied again: this method first
    // waits for the change that is still running, and the repeated statement changes nothing.
    // ---------------------------------------------------------------------------------------------

    /** Checked by the build: the shaded JAR must contain this class and not the upstream one. */
    public static final String PATCH =
            "msf-starrocks-launcher: MODIFY COLUMN keeps the default and nullability of the target column";

    /** How long one call waits for StarRocks; below the shortest timeout of the caller, 60 seconds. */
    private static final long ALTER_WAIT_MILLIS = 45 * 1000L;

    public void alterColumnType(String databaseName, String tableName, StarRocksColumn column)
            throws StarRocksCatalogException {
        checkTableArgument(databaseName, tableName);
        Preconditions.checkArgument(
                !StringUtils.isNullOrWhitespaceOnly(column.getColumnName()),
                "column name cannot be null or empty.");
        String alterSql = null;
        try (Connection connection = connection()) {
            long startTimeMillis = System.currentTimeMillis();
            // A change left running by an earlier attempt (or by somebody else): StarRocks refuses
            // a second one on the same table until it has ended.
            long deadline = startTimeMillis + ALTER_WAIT_MILLIS;
            long newestBefore =
                    awaitAlterJobs(connection, databaseName, tableName, Long.MAX_VALUE, deadline);
            List<String> definitions = columnDefinitions(connection, databaseName, tableName, column);
            for (int i = 0; i < definitions.size(); i++) {
                alterSql = buildAlterColumnTypeSql(databaseName, tableName, definitions.get(i));
                try (Statement statement = connection.createStatement()) {
                    statement.executeUpdate(alterSql);
                    break;
                } catch (SQLException e) {
                    // the default can be read as an expression or as a string; try the other form
                    boolean aboutDefault =
                            String.valueOf(e.getMessage()).toLowerCase(Locale.ROOT).contains("default");
                    if (!aboutDefault || i + 1 == definitions.size()) {
                        throw e;
                    }
                    LOG.info(
                            "StarRocks refused {} ({}), trying the other form of the default",
                            alterSql,
                            e.getMessage());
                }
            }
            awaitAlterJobs(connection, databaseName, tableName, newestBefore, deadline);
            LOG.info(
                    "Success to alter table {}.{} modify column type, duration: {}ms, sql: {}",
                    databaseName,
                    tableName,
                    System.currentTimeMillis() - startTimeMillis,
                    alterSql);
        } catch (Exception e) {
            LOG.error(
                    "Failed to alter table {}.{} modify column type, sql: {}",
                    databaseName,
                    tableName,
                    alterSql == null
                            ? "(not sent yet: an earlier change of the table is still running)"
                            : alterSql,
                    e);
            throw new StarRocksCatalogException(
                    String.format(
                            "Failed to alter table %s.%s modify column type",
                            databaseName, tableName),
                    e);
        }
    }

    /**
     * The new definitions of the column to try: the new type with what the target column has
     * today. StarRocks compares column names without regard to case, so does the lookup.
     */
    private List<String> columnDefinitions(
            Connection connection, String databaseName, String tableName, StarRocksColumn column)
            throws SQLException {
        String sql =
                "SELECT `COLUMN_NAME`, `IS_NULLABLE`, `COLUMN_DEFAULT`, `COLUMN_COMMENT`, `DATA_TYPE` "
                        + "FROM `information_schema`.`COLUMNS` WHERE `TABLE_SCHEMA`=? AND `TABLE_NAME`=?";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, databaseName);
            statement.setString(2, tableName);
            try (ResultSet row = statement.executeQuery()) {
                while (row.next()) {
                    if (column.getColumnName().equalsIgnoreCase(row.getString(1))) {
                        return ModifyColumn.definitions(
                                column.getColumnName(),
                                getFullColumnType(
                                        column.getDataType(),
                                        column.getColumnSize(),
                                        column.getDecimalDigits()),
                                column.isNullable(),
                                "YES".equalsIgnoreCase(row.getString(2)),
                                row.getString(3),
                                row.getString(5),
                                row.getString(4));
                    }
                }
            }
        }
        // The column is not there: send what upstream sends and let StarRocks answer.
        return Collections.singletonList(buildColumnStmt(column));
    }

    /**
     * Waits until the column changes of the table with a job id above {@code after} have ended,
     * and returns the highest job id of the table (-1 when it has none). With {@code after} =
     * Long.MAX_VALUE it waits for every change that is still running, whatever its outcome; a
     * change started by this call ({@code after} = the highest id before the statement) must
     * finish. StarRocks applies some changes at once and creates no job for them; then there is
     * nothing to wait for. Job ids grow, so the jobs are compared by id: several jobs can have the
     * same creation time, which has a resolution of one second.
     *
     * @param deadline when to give up, in milliseconds since the epoch
     */
    private long awaitAlterJobs(
            Connection connection, String databaseName, String tableName, long after, long deadline)
            throws SQLException, InterruptedException {
        String sql =
                String.format(
                        "SHOW ALTER TABLE COLUMN FROM `%s` WHERE TableName = \"%s\"",
                        databaseName.replace("`", "``"), ModifyColumn.escape(tableName));
        while (true) {
            long newest = -1;
            String running = null;
            try (Statement statement = connection.createStatement();
                    ResultSet row = statement.executeQuery(sql)) {
                while (row.next()) {
                    long id = Long.parseLong(row.getString("JobId").trim());
                    String state = String.valueOf(row.getString("State"));
                    newest = Math.max(newest, id);
                    boolean mine = after != Long.MAX_VALUE && id > after;
                    if ("CANCELLED".equalsIgnoreCase(state)) {
                        if (mine) {
                            throw new SQLException(
                                    "StarRocks cancelled the column change (job "
                                            + id
                                            + "): "
                                            + row.getString("Msg"));
                        }
                    } else if (!"FINISHED".equalsIgnoreCase(state)
                            && (mine || after == Long.MAX_VALUE)) {
                        running = "job " + id + " in state " + state;
                    }
                }
            }
            if (running == null) {
                return newest;
            }
            if (System.currentTimeMillis() > deadline) {
                throw new SQLException(
                        String.format(
                                "StarRocks is still changing a column of %s.%s (%s). The job fails here on"
                                        + " purpose and restarts; it continues by itself when StarRocks has"
                                        + " finished the change. Progress: SHOW ALTER TABLE COLUMN FROM `%s`",
                                databaseName, tableName, running, databaseName));
            }
            Thread.sleep(1000);
        }
    }

    private Connection connection() throws SQLException {
        try {
            Method m = getClass().getSuperclass().getDeclaredMethod("getConnection");
            m.setAccessible(true);
            return (Connection) m.invoke(this);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof SQLException) {
                throw (SQLException) e.getCause();
            }
            throw new RuntimeException(e.getCause());
        } catch (NoSuchMethodException | IllegalAccessException e) {
            throw new RuntimeException(e);
        }
    }

    private String buildTruncateTableSql(String databaseName, String tableName) {
        return String.format("TRUNCATE TABLE `%s`.`%s`;", databaseName, tableName);
    }

    private String buildDropTableSql(String databaseName, String tableName) {
        return String.format("DROP TABLE `%s`.`%s`;", databaseName, tableName);
    }

    private String buildRenameColumnSql(
            String databaseName, String tableName, String oldColumnName, String newColumnName) {
        return String.format(
                "ALTER TABLE `%s`.`%s` RENAME COLUMN %s TO %s;",
                databaseName, tableName, oldColumnName, newColumnName);
    }

    private String buildAlterColumnTypeSql(
            String databaseName, String tableName, String columnStmt) {
        return String.format(
                "ALTER TABLE `%s`.`%s` MODIFY COLUMN %s", databaseName, tableName, columnStmt);
    }

    private void executeUpdateStatement(String sql) throws StarRocksCatalogException {
        try {
            Method m =
                    getClass()
                            .getSuperclass()
                            .getDeclaredMethod("executeUpdateStatement", String.class);
            m.setAccessible(true);
            m.invoke(this, sql);
        } catch (InvocationTargetException | NoSuchMethodException | IllegalAccessException e) {
            throw new RuntimeException(e);
        }
    }

    private void checkTableArgument(String databaseName, String tableName) {
        Preconditions.checkArgument(
                !StringUtils.isNullOrWhitespaceOnly(databaseName),
                "Database name cannot be null or empty.");
        Preconditions.checkArgument(
                !StringUtils.isNullOrWhitespaceOnly(tableName),
                "Table name cannot be null or empty.");
    }

    private String buildColumnStmt(StarRocksColumn column) {
        StringBuilder builder = new StringBuilder();
        builder.append("`");
        builder.append(column.getColumnName());
        builder.append("` ");
        builder.append(
                getFullColumnType(
                        column.getDataType(), column.getColumnSize(), column.getDecimalDigits()));
        builder.append(" ");
        builder.append(column.isNullable() ? "NULL" : "NOT NULL");
        if (column.getDefaultValue().isPresent()) {
            builder.append(String.format(" DEFAULT \"%s\"", column.getDefaultValue().get()));
        }

        if (column.getColumnComment().isPresent()) {
            builder.append(String.format(" COMMENT \"%s\"", column.getColumnComment().get()));
        }
        return builder.toString();
    }

    private String getFullColumnType(
            String type, Optional<Integer> columnSize, Optional<Integer> decimalDigits) {
        String dataType = type.toUpperCase();
        switch (dataType) {
            case "DECIMAL":
                Preconditions.checkArgument(
                        columnSize.isPresent(), "DECIMAL type must have column size");
                Preconditions.checkArgument(
                        decimalDigits.isPresent(), "DECIMAL type must have decimal digits");
                return String.format("DECIMAL(%d, %s)", columnSize.get(), decimalDigits.get());
            case "CHAR":
            case "VARCHAR":
                Preconditions.checkArgument(
                        columnSize.isPresent(), type + " type must have column size");
                return String.format("%s(%d)", dataType, columnSize.get());
            default:
                return dataType;
        }
    }
}
