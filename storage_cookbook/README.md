# Storage Cookbook

Standalone recipes for connecting Python to relational databases, data platforms, key-value
stores and APIs. The cookbook also includes JDBC examples, SQL Server operations and Hadoop
file commands. Each recipe has its own client, configuration and target service.

[Architecture](#architecture) · [SQLite quick start](#sqlite-quick-start) ·
[Relational databases](#relational-databases) · [Other integrations](#other-integrations)

## Architecture

![Independent recipes connect through drivers, service clients and command-line tools][architecture]

Pick a recipe by target system. Python DB-API drivers open database connections, while
service clients and shells handle the other integrations. The [relational configuration
template][config] supplies connection settings to several of the database scripts.

![Python connects through a driver, executes SQL with a cursor and closes the connection][lifecycle]

The MySQL, PostgreSQL, Oracle and SQL Server helpers show the common sequence of opening
a connection, creating a cursor, executing SQL and closing resources. The SQLite example
adds two rows, commits the transaction and fetches the results.

## SQLite quick start

The [SQLite recipe][sqlite] uses Python's `sqlite3` module and opens a local `users.db` file.
Run from the repository root. Each command block creates a fresh working directory because
the script creates the `user` table on each run. [Python sqlite3 documentation][sqlite-docs]

**PowerShell**

```powershell
$recipe = (Resolve-Path 'storage_cookbook/relational/sqlite/connection_sqlite.py').Path
$sampleName = 'storage-cookbook-' + [guid]::NewGuid().ToString('N')
$sampleDir = New-Item -ItemType Directory -Path (Join-Path ([IO.Path]::GetTempPath()) $sampleName)
Push-Location -LiteralPath $sampleDir.FullName
try {
    python $recipe
} finally {
    Pop-Location
}
```

**Bash**

```bash
recipe="$PWD/storage_cookbook/relational/sqlite/connection_sqlite.py"
sample_dir="$(mktemp -d)"
(cd "$sample_dir" && python3 "$recipe")
```

The script prints the two rows below and leaves `users.db` in the temporary directory.

```text
[('User A', 42), ('User B', 43)]
```

## Relational databases

| Database | Client used by the example | Recipes |
| --- | --- | --- |
| SQLite | `sqlite3` | [Local file][sqlite] |
| MySQL | `mysql-connector-python` | [Python][mysql] · [JDBC][jdbc] · [Server notes][mysql-notes] |
| PostgreSQL | `psycopg2` | [Python][postgres] · [Server notes][postgres-notes] |
| Oracle Database | `cx_Oracle` | [Python][oracle] · [CLOB and BLOB][lob] · [Notes][oracle-notes] |
| SQL Server | `pyodbc`, `pandas` | [Python][sqlserver] · [Procedure export][procedures] |
| IBM Db2 | `ibm_db`, `ibm_db_dbi` | [Python][db2] |

For a server-backed example, create a virtual environment, install that recipe's client
and use the appropriate host, port and database or service name from your environment.
For MySQL, run `python -m pip install mysql-connector-python`. Keep credentials out of
the tracked configuration template. Check the sample SQL against the schema you can access.

- **SQL Server** uses both `pyodbc` and an OS-level ODBC driver. Use the driver name
  installed on your machine in the connection settings. [Microsoft ODBC driver][odbc]
- **Oracle Database** examples import `cx_Oracle`. Oracle provides `python-oracledb` as
  its successor for new integrations. [Oracle driver documentation][oracledb]
- **IBM Db2** has a connection helper. Its sample entry point currently references
  `ORACLE_CONFIG`. Use the Db2 connection settings when adapting the example.

## Other integrations

| System | Example | Client or runtime |
| --- | --- | --- |
| Redis | [Read Redis lists into Spark][redis] | Airflow Redis provider, pandas, PySpark |
| Amazon DynamoDB | [Table write draft][dynamodb] | Boto3 |
| Elasticsearch | [CSV export][elastic] · [Notebook][elastic-nb] | elasticsearch, pandas, requests |
| SharePoint | [REST client][sharepoint] · [Export][sp-export] | requests or PowerShell |
| Databricks | [Remote Spark recipes][databricks] | Databricks Connect and a configured workspace |
| Apache Hive | [Hive helper][hive] | PyHive, Kerberos and a Hive server |
| HDFS | [Archive small files][archive] · [Compression example][compression] | Hadoop CLI and HDFS |

![Databricks Connect, PyHive and Hadoop CLI access three independent remote systems][remote]

- **Databricks** examples include workspace profiles and OAuth for remote Spark sessions.
  Match Databricks Connect to your runtime and install it in its own environment to avoid a
  conflict with standalone PySpark. [Databricks Connect installation][databricks-install]
- **SharePoint** includes a historical Python client that requests an Azure ACS token.
  Microsoft retired ACS for SharePoint Online on April 2, 2026 and points external apps to
  Microsoft Entra ID. [Microsoft migration guidance][acs]
- **DynamoDB** illustrates the table write payload. The draft currently has a Python
  syntax error.
- **HDFS** includes an archive example and a cluster-specific compression script that moves
  files and expects a Hadoop Streaming JAR and a `reducer.sh`. [Hadoop Archives guide][har]

The [SQL Server operations recipes][sqlserver-ops] cover backups, fragmentation, alerts
and administrative SQL. The [MySQL setup recipe][mysql-setup] creates a database and grants
privileges.

[Bruno Campos][author] · [Stack Overflow][stackoverflow] · [LinkedIn][linkedin] ·
[Medium][medium] · [Documentation license (CC BY-SA 4.0)][license]

[architecture]: images/storage-cookbook-architecture.png
[lifecycle]: images/sql-connection-lifecycle.png
[remote]: images/remote-data-access.png
[config]: relational/config.py
[sqlite]: relational/sqlite/connection_sqlite.py
[sqlite-docs]: https://docs.python.org/3/library/sqlite3.html
[mysql]: relational/mysql/connection_mysql.py
[jdbc]: relational/mysql/jdbc/
[mysql-notes]: relational/mysql/README.md
[mysql-setup]: relational/mysql/complete_example.py
[postgres]: relational/postgres/connection_postgres.py
[postgres-notes]: relational/postgres/README.md
[oracle]: relational/oracle/connection_oracle.py
[lob]: relational/oracle/connection_clob_blob_data.py
[oracle-notes]: relational/oracle/README.md
[sqlserver]: relational/sqlserver/connection_sqlserver.py
[procedures]: relational/sqlserver/get_procedures_ss.py
[sqlserver-ops]: relational/sqlserver/operation/README.md
[db2]: relational/db2/connection_db2.py
[odbc]: https://learn.microsoft.com/en-us/sql/connect/odbc/download-odbc-driver-for-sql-server
[oracledb]: https://oracle.github.io/python-oracledb/
[redis]: no_sql/redis/redis_helper_using_airflow.py
[dynamodb]: no_sql/dynamodb/dynamodb.py
[elastic]: no_sql/elasticSearch/elastic_search.py
[elastic-nb]: no_sql/elasticSearch/elastic_search.ipynb
[sharepoint]: sharepoint/connection_sharepoint.py
[sp-export]: sharepoint/dumpListsSharePoint.ps1
[acs]:
  https://learn.microsoft.com/en-us/sharepoint/dev/sp-add-ins/retirement-announcement-for-azure-acs
[databricks]: databricks/README.md
[databricks-install]: https://docs.databricks.com/aws/en/dev-tools/databricks-connect/python/install
[hive]: no_sql/hive/hive_helper.py
[archive]: object_file_storage/hadoop-archive.sh
[compression]: object_file_storage/compress_file_hdfs.sh
[har]: https://hadoop.apache.org/docs/stable/hadoop-archives/HadoopArchives.html
[author]: https://github.com/brunocampos01
[stackoverflow]: https://stackoverflow.com/users/8329698/bruno-campos
[linkedin]: https://www.linkedin.com/in/brunocampos01
[medium]: https://medium.com/@brunocampos01
[license]: https://creativecommons.org/licenses/by-sa/4.0/
