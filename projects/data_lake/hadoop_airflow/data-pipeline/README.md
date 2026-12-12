# Batch ingestion setup

Use this runbook with the archived Airflow 2.1.1 pipeline and a reachable Oracle and Hadoop
environment. [Architecture and DAGs](../README.md)

## Prerequisites

- A Linux host with Python 3.8, Docker and Docker Compose. The original setup used Python
  3.8.10 and Compose 1.26.2. Python dependencies are hash pinned. [Requirements](requirements.txt)
- Reachable Oracle, HDFS, YARN, Hive and Impala services, plus the Hadoop configuration and
  Kerberos credentials for that cluster. Install the Oracle client, Java and native Hadoop
  libraries needed by the worker environment.
- The Spark and Oracle JARs in [`libs/`](libs) available at the paths configured for the cluster.
- The deployment modules required by the DAG imports. The checkout stores transfers in
  [`src/ingestion/`](src/ingestion), while the DAGs import `transfers` and call workspace
  `validators` modules. The preprocessing DAG imports `pre_processAndCleanData`, while its
  implementation defines `PreProcessAndCleanData`. [Preprocessing DAG](dags/pre_process.py) ·
  [Preprocessing implementation](src/operators/pre_process_and_clean.py)

## Configure the pipeline

### 1. Prepare the Python environment

From the repository root, enter the pipeline directory.

```bash
cd projects/data_lake/hadoop_airflow/data-pipeline
python3.8 -m venv venv
source venv/bin/activate
python -m pip install --require-hashes -r requirements.txt
export AIRFLOW_HOME="$PWD"
export PYTHONPATH="$AIRFLOW_HOME:$AIRFLOW_HOME/src${PYTHONPATH:+:$PYTHONPATH}"
```

### 2. Supply the deployment settings

Provide the environment variables in a local `configs/.env` or export them through the host's
configuration. The connection generator uses `HOSTNAME`, `ORACLE_LOGIN`, `ORACLE_PASSWORD`,
`big_data_LOGIN` and `big_data_PASSWORD`. The bootstrap also reads `ENV`.
[Connection generator][conn-generator] · [Bootstrap script][bootstrap]

Set these Airflow 2.1.1 configuration variables to the services reachable from the Airflow host.

| Variable | Target |
| --- | --- |
| `AIRFLOW__CORE__SQL_ALCHEMY_CONN` | PostgreSQL Airflow metadata database. |
| `AIRFLOW__CELERY__BROKER_URL` | Redis broker from the pipeline stack. |
| `AIRFLOW__CELERY__RESULT_BACKEND` | Celery result backend for the deployment. |

[Airflow 2.1.1 configuration reference][airflow-reference]

If you use the local env file, load it, then generate the JSON configuration.

```bash
set -a
source configs/.env
set +a
python src/utils/generate_conn_config.py
python src/utils/generate_dag_config.py
```

Review the generated connection endpoints and the HDFS, JAR and native-library paths in
`configs/dag_config.json`. Keep the generated connection JSON out of Git because it can
contain credentials.
[Connection generator][conn-generator] · [DAG configuration generator][dag-generator]

### 3. Start Redis and PostgreSQL

Run both Compose commands from `data-pipeline/`. The cache stack runs a workload Redis instance
and Redis Commander. The pipeline stack runs the Celery broker and PostgreSQL.

```bash
docker-compose -f ../cache/docker-compose.yml up -d
docker-compose -f docker-compose.yml up -d
```

### 4. Initialize a new metadata database

Run initialization once for a new Airflow metadata database.

```bash
airflow db init
airflow users create \
    --username airflow-admin \
    --firstname Airflow \
    --lastname Admin \
    --role Admin \
    --email admin@example.com
```

Before provisioning, review the target environment. The bootstrap creates Airflow connections,
sets variables, saves Avro schemas and prepares Hive objects. The checked-in script passes
`prod` to Hive setup, and the generated HDFS paths also use `prod`. Adapt those values to your
target before running it. [Bootstrap script][bootstrap]

```bash
python src/utils/prepare_env.py
```

### 5. Start the Airflow processes

Run each process in a separate terminal or service unit with the same environment and project
path. Flower is optional and displays Celery worker activity.

```bash
airflow webserver --port 8080
airflow scheduler
airflow celery worker
airflow celery flower
```

Check DAG discovery before enabling scheduled runs.

```bash
airflow dags list
pytest tests/dags/test_import_table.py::test_dags_load_with_no_errors -v
```

## Run tests

Run these commands from `data-pipeline/` after loading the Airflow configuration and resolving
the DAG imports. The Oracle connection test needs access to an Oracle instance.

```bash
pytest tests -vv
```

[Tests](tests) · [Dataset configurations](configs/data)

## Stop the services

Stop the Airflow processes through their terminal sessions or service manager. Stop the two
Compose projects from the same directory used to start them.

```bash
docker-compose -f docker-compose.yml stop
docker-compose -f ../cache/docker-compose.yml stop
```

[conn-generator]: src/utils/generate_conn_config.py
[dag-generator]: src/utils/generate_dag_config.py
[bootstrap]: src/utils/prepare_env.py
[airflow-reference]: https://airflow.apache.org/docs/apache-airflow/2.1.1/configurations-ref.html
