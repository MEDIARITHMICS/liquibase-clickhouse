/*-
 * #%L
 * Liquibase extension for Clickhouse
 * %%
 * Copyright (C) 2020 - 2027 Mediarithmics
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
package liquibase;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.Driver;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Properties;

import liquibase.ext.clickhouse.lockservice.ClickHouseLockService;
import liquibase.ext.clickhouse.sqlgenerator.LockDatabaseChangeLogClickHouse;

import liquibase.database.Database;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.exception.DatabaseException;
import liquibase.exception.LockException;
import liquibase.executor.Executor;
import liquibase.lockservice.LockService;
import liquibase.lockservice.LockServiceFactory;
import liquibase.resource.ClassLoaderResourceAccessor;
import liquibase.resource.ResourceAccessor;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.ClickHouseContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.shaded.org.apache.commons.io.output.NullWriter;

// Runs the same tests with each supported driver, see the subclasses
@Testcontainers
abstract class ClickHouseTest {

  @Container
  static ClickHouseContainer clickHouseContainer =
      new ClickHouseContainer("clickhouse/clickhouse-server:26.8.4.11")
          // recent images refuse network access for the passwordless default user otherwise
          .withEnv("CLICKHOUSE_SKIP_USER_SETUP", "1");

  abstract String driverClassName();

  abstract String driverPackage();

  @Test
  void canInitializeLiquibaseSchema() {
    runLiquibase("empty-changelog.xml", (liquibase, database) -> liquibase.update(""));
  }

  @Test
  void canExecuteChangelog() {
    runLiquibase(
        "changelog.xml",
        (liquibase, database) -> {
          liquibase.update("");
          liquibase.update(""); // Test that successive updates are working
        });
  }

  @Test
  void canRollbackChangelog() {
    runLiquibase(
        "changelog.xml",
        (liquibase, database) -> {
          liquibase.update("");
          liquibase.rollback(2, "");
        });
  }

  @Test
  void canTagDatabase() {
    runLiquibase(
        "changelog.xml",
        (liquibase, database) -> {
          liquibase.update("");
          liquibase.tag("testTag");
        });
  }

  @Test
  void canValidate() {
    runLiquibase("changelog.xml", (liquibase, database) -> liquibase.validate());
  }

  @Test
  void canListLocks() {
    runLiquibase("changelog.xml", (liquibase, database) -> liquibase.listLocks());
  }

  @Test
  void canSyncChangelog() {
    runLiquibase("changelog.xml", (liquibase, database) -> liquibase.changeLogSync(""));
  }

  @Test
  void canForceReleaseLocks() {
    runLiquibase("changelog.xml", (liquibase, database) -> liquibase.forceReleaseLocks());
  }

  @Test
  void canReportStatus() {
    runLiquibase(
        "changelog.xml",
        (liquibase, database) -> liquibase.reportStatus(true, "", new NullWriter()));
  }

  @Test
  void canMarkChangeSetRan() {
    runLiquibase("changelog.xml", (liquibase, database) -> liquibase.markNextChangeSetRan(""));
  }

  @Test
  void usesExpectedDriver() {
    runLiquibase(
        "empty-changelog.xml",
        (liquibase, database) ->
            assertTrue(
                ((JdbcConnection) database.getConnection())
                    .getUnderlyingConnection()
                    .getClass()
                    .getName()
                    .startsWith(driverPackage())));
  }

  // Changesets with rollbackSplitStatements:false are not split by Liquibase (its splitStatements
  // pattern matches that attribute too), so the whole script reaches the extension at once.
  @Test
  void canExecuteMultiStatementChangeset() {
    runLiquibase(
        "multi_update",
        "multi-statement-changelog.xml",
        (liquibase, database) -> {
          liquibase.update("");
          assertEquals(
              "semi;colon|escaped ' quote",
              queryString(
                  database,
                  "SELECT arrayStringConcat(groupArray(label), '|')"
                      + " FROM (SELECT label FROM multi_update.ms_events ORDER BY id)"));
          assertEquals(
              "MaterializedView",
              queryString(
                  database,
                  "SELECT engine FROM system.tables WHERE database = 'multi_update'"
                      + " AND name = 'ms_events_mv'"));
        });
  }

  @Test
  void canRollbackMultiStatementChangeset() {
    runLiquibase(
        "multi_rollback",
        "multi-statement-changelog.xml",
        (liquibase, database) -> {
          liquibase.update("");
          liquibase.rollback(1, "");
          assertEquals(
              "0",
              queryString(
                  database,
                  "SELECT count() FROM system.tables WHERE database = 'multi_rollback'"
                      + " AND name LIKE 'ms_events%'"));
        });
  }

  @Test
  void lockIsTakenOnlyWhenFreeOrOwn() {
    runLiquibase(
        "lock_test",
        "empty-changelog.xml",
        (liquibase, database) -> {
          LockService lockService = LockServiceFactory.getInstance().getLockService(database);
          String lockTable = "lock_test." + database.getDatabaseChangeLogLockTableName();
          String lockedBy =
              LockDatabaseChangeLogClickHouse.LOCKED_BY.replace("\\", "\\\\").replace("'", "\\'");

          assertTrue(lockService.acquireLock());
          assertEquals(
              LockDatabaseChangeLogClickHouse.LOCKED_BY,
              queryString(database, "SELECT LOCKEDBY FROM " + lockTable));
          lockService.releaseLock();
          assertEquals("0", queryString(database, "SELECT LOCKED FROM " + lockTable));

          setLock(database, lockTable, "other");
          assertFalse(lockService.acquireLock(), "lock held by another process");

          // left by an earlier attempt that read the row before its own mutation arrived
          setLock(database, lockTable, lockedBy);
          assertTrue(lockService.acquireLock(), "lock already held by this process");
          lockService.releaseLock();
          assertEquals("0", queryString(database, "SELECT LOCKED FROM " + lockTable));
        });
  }

  @Test
  void releaseWaitsForLaggingReplica() {
    runLiquibase(
        "lag_test",
        "empty-changelog.xml",
        (liquibase, database) -> {
          LaggingReplicaLockService lockService = new LaggingReplicaLockService();
          lockService.setDatabase(database);
          String lockTable = "lag_test." + database.getDatabaseChangeLogLockTableName();

          // the replica catches up after 3 reads
          assertTrue(lockService.acquireLock());
          lockService.lagFor(3);
          lockService.releaseLock();
          assertEquals(4, lockService.reads);
          assertEquals("0", queryString(database, "SELECT LOCKED FROM " + lockTable));

          // the lock never goes away
          assertTrue(lockService.acquireLock());
          lockService.lagFor(Integer.MAX_VALUE);
          LockException e = assertThrows(LockException.class, lockService::releaseLock);
          assertTrue(e.getMessage().contains("Did not update change log lock correctly"));
          assertEquals(10, lockService.reads);
        });
  }

  // Reads the lock row as a replica that has not applied the unlock mutation yet would: the next
  // staleReads reads still show the lock of this process
  private static class LaggingReplicaLockService extends ClickHouseLockService {
    private int staleReads;
    private int reads;

    void lagFor(int staleReads) {
      this.staleReads = staleReads;
      this.reads = 0;
    }

    @Override
    protected boolean isLocked(Executor executor) throws DatabaseException {
      reads++;
      return staleReads > 0 || super.isLocked(executor);
    }

    @Override
    protected boolean isLockedByThisProcess(Executor executor) throws DatabaseException {
      if (staleReads > 0) {
        staleReads--;
        return true;
      }
      return super.isLockedByThisProcess(executor);
    }
  }

  private void setLock(Database database, String lockTable, String lockedBy) throws Exception {
    try (Statement statement =
        ((JdbcConnection) database.getConnection()).getUnderlyingConnection().createStatement()) {
      statement.execute(
          "ALTER TABLE "
              + lockTable
              + " UPDATE LOCKED = 1, LOCKEDBY = '"
              + lockedBy
              + "' WHERE ID = 1 SETTINGS mutations_sync = 1");
    }
  }

  private String queryString(Database database, String sql) throws Exception {
    try (Statement statement =
            ((JdbcConnection) database.getConnection())
                .getUnderlyingConnection()
                .createStatement();
        ResultSet resultSet = statement.executeQuery(sql)) {
      resultSet.next();
      return resultSet.getString(1);
    }
  }

  private void runLiquibase(
      String changelog, ThrowingBiConsumer<Liquibase, Database> liquibaseAction) {
    runLiquibase(null, changelog, liquibaseAction);
  }

  // A non-null databaseName runs against a fresh database given in the JDBC URL instead of default
  private void runLiquibase(
      String databaseName,
      String changelog,
      ThrowingBiConsumer<Liquibase, Database> liquibaseAction) {
    DatabaseFactory dbFactory = DatabaseFactory.getInstance();
    ResourceAccessor resourceAccessor = new ClassLoaderResourceAccessor();

    try {
      Connection connection = connect(clickHouseContainer.getJdbcUrl());
      if (databaseName != null) {
        try (Statement statement = connection.createStatement()) {
          statement.execute("DROP DATABASE IF EXISTS " + databaseName);
          statement.execute("CREATE DATABASE " + databaseName);
        }
        connection.close();
        connection =
            connect(clickHouseContainer.getJdbcUrl().replaceFirst("/default$", "/" + databaseName));
      }
      JdbcConnection jdbcConnection = new JdbcConnection(connection);
      Database database = dbFactory.findCorrectDatabaseImplementation(jdbcConnection);
      Liquibase liquibase = new Liquibase(changelog, resourceAccessor, database);
      if (databaseName != null) {
        // the legacy driver runs unqualified DDL in the default database, whatever the URL says
        liquibase.setChangeLogParameter("test_db", databaseName);
      }
      liquibaseAction.accept(liquibase, database);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  // Both drivers accept jdbc:clickhouse: URLs, so DriverManager could pick either one
  private Connection connect(String url) throws Exception {
    Driver driver =
        (Driver) Class.forName(driverClassName()).getDeclaredConstructor().newInstance();
    Properties properties = new Properties();
    properties.setProperty("user", clickHouseContainer.getUsername());
    properties.setProperty("password", clickHouseContainer.getPassword());
    return driver.connect(url, properties);
  }

  @FunctionalInterface
  private interface ThrowingBiConsumer<T1, T2> {
    void accept(T1 t1, T2 t2) throws java.lang.Exception;
  }
}
