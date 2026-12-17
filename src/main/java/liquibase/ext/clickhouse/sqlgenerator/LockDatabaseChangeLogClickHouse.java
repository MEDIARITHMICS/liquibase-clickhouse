/*-
 * #%L
 * Liquibase extension for Clickhouse
 * %%
 * Copyright (C) 2020 - 2023 Mediarithmics
 * %%
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 * #L%
 */
package liquibase.ext.clickhouse.sqlgenerator;

import java.util.UUID;

import liquibase.ext.clickhouse.database.ClickHouseDatabase;
import liquibase.ext.clickhouse.params.ClusterConfig;
import liquibase.ext.clickhouse.params.ParamsLoader;

import liquibase.database.Database;
import liquibase.sql.Sql;
import liquibase.sqlgenerator.SqlGeneratorChain;
import liquibase.sqlgenerator.core.LockDatabaseChangeLogGenerator;
import liquibase.statement.core.LockDatabaseChangeLogStatement;

public class LockDatabaseChangeLogClickHouse extends LockDatabaseChangeLogGenerator {

  // Unique per process: ClickHouse drivers do not report a reliable update count for mutations,
  // so the lock service checks LOCKEDBY to know whether it got the lock. Two Liquibase runs in
  // parallel in one JVM on the same database share this id and are not told apart.
  public static final String LOCKED_BY =
      String.format(
          "%s %s (%s) %s",
          hostname, hostDescription, hostaddress, UUID.randomUUID().toString().substring(0, 8));

  @Override
  public int getPriority() {
    return PRIORITY_DATABASE;
  }

  @Override
  public boolean supports(LockDatabaseChangeLogStatement statement, Database database) {
    return database instanceof ClickHouseDatabase;
  }

  @Override
  public Sql[] generateSql(
      LockDatabaseChangeLogStatement statement,
      Database database,
      SqlGeneratorChain sqlGeneratorChain) {
    ClusterConfig properties = ParamsLoader.getLiquibaseClickhouseProperties();

    String lockQuery =
        String.format(
            "ALTER TABLE `%s`.%s "
                + SqlGeneratorUtil.generateSqlOnClusterClause(properties)
                + "UPDATE LOCKED = 1,LOCKEDBY = '%s',LOCKGRANTED = %s WHERE ID = 1 AND LOCKED = 0 "
                + SqlGeneratorUtil.generateLockMutationSettings(properties),
            database.getDefaultSchemaName(),
            database.getDatabaseChangeLogLockTableName(),
            // escaped so that ClickHouse stores exactly LOCKED_BY, which the lock service compares
            LOCKED_BY.replace("\\", "\\\\").replace("'", "\\'"),
            ClickHouseDatabase.CURRENT_DATE_TIME_FUNCTION);

    return SqlGeneratorUtil.generateSql(database, lockQuery);
  }
}
