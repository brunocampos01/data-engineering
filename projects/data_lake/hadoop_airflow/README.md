# Hadoop Data Lake Orchestrated by Airflow

This project ingests **Oracle tables and BLOB documents** into **HDFS** in batches.
Airflow orchestrates extraction and validation, Spark runs on YARN, and Hive and Impala
expose the loaded partitions for SQL queries.

[Architecture](#architecture) · [Airflow services](#airflow-services) ·
[Ingestion workflows](#ingestion-workflows) · [Run the pipeline](#run-the-pipeline)

![Oracle to HDFS through Airflow and Spark, with Hive and Impala for SQL][arch]

## Architecture

| Component | Role |
| --- | --- |
| **Oracle Database** | Supplies relational rows and document BLOBs. |
| **Airflow** | Schedules DAG runs, selects ingestion branches and tracks progress. |
| **Spark on YARN** | Reads source data and writes or transforms partitioned HDFS datasets. |
| **HDFS** | Stores raw Parquet tables, raw Avro documents and preprocessed Avro documents. |
| **Hive and Impala** | Register partitions, refresh metadata and support SQL queries and checks. |

The original deployment used an on-premises Cloudera-managed Hadoop cluster. Hadoop and Oracle
are external to the Compose stacks. Cluster access uses the site's Kerberos, Sentry and HDFS
permissions. [Spark configuration][spark] · [Kerberos helper][kerberos]

## Airflow services

![Airflow scheduler, Celery workers, PostgreSQL metadata and the separate cache][services]

| Deployment | Services and purpose |
| --- | --- |
| [Pipeline Compose stack][pipeline-compose] | Redis broker, PostgreSQL 13 primary and follower. |
| [Cache Compose stack][cache-compose] | A separate Redis workload cache with Redis Commander. |
| [Airflow processes][setup] | Webserver, scheduler with CeleryExecutor, and Celery workers. |

The broker carries Celery task messages. The workload cache holds Oracle IDs, date groups and
batch data used by ingestion tasks. PostgreSQL stores Airflow metadata, including run state and
variables. [Airflow settings][airflow-config] · [Redis task helper][redis-helper]

## Ingestion workflows

![DAG stages for table imports, file imports, and document preprocessing][dags]

### Oracle tables to raw Parquet

[`import_table`][import-table] counts rows beyond an Airflow control value and extracts a bounded
batch. The transfer writes Parquet to HDFS. The DAG advances its control value and triggers
another run. Its finalization branch synchronizes data, compacts files and updates statistics.

### Oracle BLOBs to raw Avro

[`import_file`][import-file] caches Oracle IDs, groups them by date and builds queries in pages.
The transfer processes BLOB payloads and writes Avro. The finalization branch compacts files
and registers Hive partitions, then compares Oracle and Impala results by date. The DAG can
prepare inconsistent dates for reprocessing or trigger the configured downstream DAG.

### Raw Avro to preprocessed Avro

[`pre_process`][pre-process] reads raw partitions, cleans document payloads, writes Avro to the
preprocessed layer and registers output partitions. It compares raw and processed datasets.
When the comparison reports inconsistencies, this branch clears affected output and fails the
run so the mismatch is visible.

Dataset JSON controls Oracle sources, HDFS schemas and Spark settings. The two examples show a
table import and a document import. [Table example][table-example] · [Document example][doc-example]

## Run the pipeline

The pipeline pins **Airflow 2.1.1** and **PySpark 3.0.1**. The Airflow 2 line has reached
end of life. Treat the repository as a reference for this version of the stack and review
the runbook's cluster and DAG import prerequisites before starting services.
[Dependency lock][requirements] · [Airflow version lifecycle][support] · [Setup and tests][setup]

## Repository map

| Path | Contents |
| --- | --- |
| [`data-pipeline/dags/`](data-pipeline/dags) | Table, file and preprocessing DAG factories. |
| [`data-pipeline/src/ingestion/`](data-pipeline/src/ingestion) | Oracle transfer implementations. |
| [`data-pipeline/src/operators/`](data-pipeline/src/operators) | Sync, compaction and partitions. |
| [`data-pipeline/src/hooks/`](data-pipeline/src/hooks) | Storage and SQL connections and helpers. |
| [`data-pipeline/configs/data/`](data-pipeline/configs/data) | Dataset examples. |
| [`data-pipeline/tests/`](data-pipeline/tests) | DAG and Oracle connection tests. |
| [`cache/`](cache) | Redis workload cache and Redis Commander. |

[arch]: docs/images/hadoop-airflow-architecture.png
[services]: docs/images/airflow-service-topology.png
[dags]: docs/images/airflow-ingestion-dags.png
[setup]: data-pipeline/README.md
[pipeline-compose]: data-pipeline/docker-compose.yml
[cache-compose]: cache/docker-compose.yml
[airflow-config]: data-pipeline/airflow.cfg
[requirements]: data-pipeline/requirements.txt
[spark]: data-pipeline/src/utils/init_spark.py
[kerberos]: data-pipeline/src/security/kerberos.py
[redis-helper]: data-pipeline/src/hooks/db/redis_helper.py
[import-table]: data-pipeline/dags/import_table.py
[import-file]: data-pipeline/dags/import_file.py
[pre-process]: data-pipeline/dags/pre_process.py
[table-example]: data-pipeline/configs/data/payment.json
[doc-example]: data-pipeline/configs/data/doc_name.json
[support]:
  https://airflow.apache.org/docs/apache-airflow/stable/installation/supported-versions.html
