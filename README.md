# liquibase-clickhouse [![maven][maven-image]][maven-url]
                       
[maven-image]: https://img.shields.io/maven-central/v/com.mediarithmics/liquibase-clickhouse.svg?maxAge=259200&style=for-the-badge&color=brithgreen&label=com.mediarithmics:liquibase-clickhouse
[maven-url]: https://search.maven.org/search?q=a:liquibase-clickhouse
Supported operations: update, rollback (with provided SQL script), tag


Maven dependency:

```
<dependency>
    <groupId>com.mediarithmics</groupId>
    <artifactId>liquibase-clickhouse</artifactId>
    <version>Latest version from Maven Central</version>
</dependency>
```

The cluster mode can be activated by adding the **_liquibaseClickhouse.conf_** file to the classpath (liquibase/lib/).
```
cluster {
    clusterName="{cluster}"
    tableZooKeeperPathPrefix="/clickhouse/tables/{shard}/{database}/"
    tableReplicaName="{replica}"
}
```
In this mode, liquibase will create its own tables as replicated.<br/>
All changes in these files will be replicated on the entire cluster.<br/>
Your updates should also affect the entire cluster either by using ON CLUSTER clause, or by using replicated tables.

#### Multi-statement scripts
ClickHouse runs one statement per request, so the extension splits SQL changes (formatted SQL, `sql`, `sqlFile`)
on `;` itself, whatever `splitStatements` says. A `;` inside a string or a `--` / `/* */` comment does not split,
but a `;` inside a heredoc (`$$...$$`) or a `#` comment does: give such a change another delimiter, e.g.
`endDelimiter:/` with `/` alone on a line after each statement.
A separate `SET x = ...` statement has no effect on the next statements: use `SETTINGS` in the query instead.

#### JDBC driver
The default driver is `ru.yandex.clickhouse:clickhouse-jdbc` 0.3.1. Note that it runs `CREATE TABLE` without
a database name in `default`, whatever database the URL names: qualify table names.

`com.clickhouse:clickhouse-jdbc` 0.11.0 can be used instead with the Liquibase `driver` setting:
- shaded jar (`liquibase-clickhouse-<version>-shaded.jar`): it is included under a relocated name,
  `driver: shaded.liquibase.com.clickhouse.jdbc.ClickHouseDriver`. Only the default driver is registered
  for `jdbc:clickhouse:` URLs opened through `DriverManager`;
- plain jar: add the `com.clickhouse:clickhouse-jdbc` 0.11.0 dependency and set
  `driver: com.clickhouse.jdbc.ClickHouseDriver`.

<hr/>

###### Important changes
From the version 0.7.0 the liquibase-clickhouse supports replication on a cluster. Liquibase v4.6.1.

From the version 0.6.0 the extension adapted for the liquibase v4.3.5.

