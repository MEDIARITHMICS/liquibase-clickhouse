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

import liquibase.ext.clickhouse.database.ClickHouseDatabase;
import liquibase.ext.clickhouse.sqlgenerator.RawSqlClickHouse;

import liquibase.sql.Sql;
import liquibase.sqlgenerator.core.RawSqlGenerator;
import liquibase.statement.core.RawSqlStatement;
import org.junit.jupiter.api.Test;

public class RawSqlClickHouseTest {

  private Sql[] generate(String sql) {
    return new RawSqlClickHouse()
        .generateSql(new RawSqlStatement(sql), new ClickHouseDatabase(), null);
  }

  @Test
  void splitsOnSemicolons() {
    Sql[] sql = generate("SELECT 1;\nSELECT ';' -- x; y\n;");
    assertEquals(2, sql.length);
    assertEquals("SELECT 1", sql[0].toSql());
    assertEquals("SELECT ';'", sql[1].toSql());
  }

  @Test
  void generatesNothingForCommentsOnly() {
    assertEquals(0, generate("-- nothing to run; yet\n/* still; nothing */\n").length);
  }

  @Test
  void keepsSlashAndGoLinesInOneStatement() {
    String sql = "SELECT sum(a)\n/count() FROM t\ngo\n";
    Sql[] generated = generate(sql);
    assertEquals(1, generated.length);
    // same output as Liquibase's own generator
    assertEquals(
        new RawSqlGenerator()
            .generateSql(new RawSqlStatement(sql), new ClickHouseDatabase(), null)[0].toSql(),
        generated[0].toSql());
  }
}
