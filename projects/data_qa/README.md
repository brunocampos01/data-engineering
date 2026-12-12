# Data Quality in a Medallion Architecture

This project validates datasets produced by an **Azure Databricks** lakehouse.
The notebooks use **PySpark** to prepare comparable datasets, **Great Expectations**
and custom checks to evaluate them, and **Azure Data Lake Storage (ADLS)** to store
HTML reports.

[Architecture](#architecture) · [Run the notebooks](#run-the-notebooks) ·
[Read the results](#read-the-results)

## Architecture

![Data quality checkpoints from Landing through Bronze, Silver and Gold][overview]

| Checkpoint | Datasets compared | Main notebook |
| --- | --- | --- |
| **Landing → Bronze** | Source files and Bronze Delta data | [Landing to Bronze][bronze] |
| **Bronze → Silver** | Prepared Bronze records and the Silver table | [Bronze to Silver][silver] |
| **Gold** | SQL Server query and a Gold fact or dimension | [Silver to Gold][gold] |
| **Lift & Shift** | Reference warehouse and Azure SQL tables | [Lift & Shift][lift-shift] |

### Bronze

![Landing files and Bronze Delta records are aligned and compared][bronze-image]

The notebook reads Landing files with source-specific options and compares the result with
Bronze Delta data. Set `file_name_origin` to filter the Bronze rows by their original file
when comparing a single file.

- Compare row counts, distinct values, and rows missing from either dataset.
- Check the ingestion hash key when primary key columns are configured.
- Use the source schema and optional datatype JSON to prepare the comparison.

The Concur orchestrator shows the source format, reader options, primary keys and schema
parameters for an expense file. [Bronze example][bronze-example] · [Bronze schemas][bronze-schemas]

### Silver

![Bronze is cleansed and validated before comparison with the Silver table][silver-image]

The notebook reads Bronze and Silver tables from Unity Catalog. It applies cleansing and
validation rules to Bronze using the target schema, then compares the prepared rows with Silver.
The checks cover column types, nullability, distinct counts, decimal precision and scale,
status flags, and properties such as table format and storage location.

The orchestrator supplies the Bronze and Silver table names, key columns and a JSON schema.
It can also set ordering and cleansing parameters for the table.
[Silver guide][silver-guide] · [Silver schemas][silver-schemas]

### Gold

![A SQL Server query and the Unity Catalog fact or dimension are compared][gold-image]

The main Gold suite compares facts and dimensions in Unity Catalog with the results of a
reference SQL query against SQL Server. The tests align business columns and timestamps,
then compare row counts, row content, schema and applicable constraints.

- Set `sql_database` to `azsql` or `onpremise` for the corresponding reference database.
- Set `query_path` and `datatypes_definition_file` for the reference SQL and schema contract.
- Use the view notebook for a separate comparison of reporting views.
- Use the Lift & Shift notebooks for warehouse migration checks on facts and dimensions.

[Gold guide][gold-guide] · [Gold SQL][gold-sql] · [Schema contracts][gold-schemas] ·
[View notebook][gold-views] · [Lift & Shift facts][lift-facts] ·
[Lift & Shift dimensions][lift-dims]

## Run the notebooks

### Workspace prerequisites

- Azure Databricks compute with PySpark and Unity Catalog access to the source and target
  datasets. Gold and migration comparisons also need access to their SQL reference systems.
- A Great Expectations release compatible with the legacy `SparkDFDataset` API used here.
  For a GX 1.x deployment, the validation code needs a migration. [GX migration guide][gx]
- The shared workspace modules used by the notebooks, including the data lake storage
  helper, Bronze schema registry and cleansing rules. Some imports, such as
  `library.datalake_storage` and `library.datacleaner`, come from that environment.
- The `Environment` variable for catalog names, `KVScope` for the Databricks secret scope,
  and an ADLS `quality-assurance` container writable by the report identity.
  [Catalog configuration][catalog-manager] · [Azure report storage][azure-storage]

### Example of a Silver comparison

Open the project notebooks in Databricks and make the project `library/` and its shared
workspace dependencies importable. Run the example from a notebook next to
`bronze_to_silver` when the `concur.expense` tables are available in both layers.
Choose the corresponding orchestrator or adjust the parameters for another table.
[Original orchestrator][silver-example] · [Databricks notebook parameters][notebooks]

```python
parameters = {
    "schema_bronze_name": "concur",
    "table_bronze_name": "expense",
    "schema_silver_name": "concur",
    "table_silver_name": "expense",
    "list_pk_cols": "Batch_ID,File_Sequence_Number",
    "list_order_by_cols": "etl_created_datetime",
    "datatypes_definition_file": "/resources/schemas/concur/expense.json",
}

report = dbutils.notebook.run("bronze_to_silver", 3600, parameters)
print(report)
```

Keep the `resources/` files beside their corresponding notebooks so the schema and SQL
paths resolve from the notebook working directory.

## Read the results

Bronze, Silver, Gold table and Lift & Shift runs write timestamped HTML reports to the
`quality-assurance` container on ADLS. The Gold view notebook displays its report in Databricks.

| Suite | Report path within `quality-assurance/` |
| --- | --- |
| Bronze | `landing_to_bronze/<folder>/<table>/<table>_<timestamp>.html` |
| Silver | `silver/<schema>/<table>/<table>_<timestamp>.html` |
| Gold tables | `gold/<schema>/<table>/<table>_<timestamp>.html` |
| Lift & Shift | `liftshift/<schema>/<table>/<table>_<timestamp>.html` |

Read the expectation results and warnings alongside the notebook status. For Silver, check the
preparation logs as well. If cleansing or validation raises an exception, the helper logs it and
reloads the Silver table as a fallback. [Silver preparation][silver-helper] ·
[Report rendering][report-template]

## Repository map

| Path | Purpose |
| --- | --- |
| [`tests/qa/bronze/`](tests/qa/bronze) | Landing comparison notebooks and Bronze schema files. |
| [`tests/qa/silver/`](tests/qa/silver) | Silver checks, orchestrators and JSON schema contracts. |
| [`tests/qa/gold/`](tests/qa/gold) | Fact, dimension and view checks, reference SQL and schemas. |
| [`tests/qa/liftshift/`](tests/qa/liftshift) | Migration comparisons and reference queries. |
| [`library/qa/`](library/qa) | Dataset preparation, expectations, orchestration and reporting. |
| [`library/great_expectations/`](library/great_expectations) | Custom Spark expectations. |
| [`docs/images/`](docs/images) | Medallion and layer diagrams. |

[overview]: docs/images/medallion-qa.png
[bronze-image]: docs/images/bronze-qa.png
[silver-image]: docs/images/silver-qa.png
[gold-image]: docs/images/gold-qa.png
[bronze]: tests/qa/bronze/landing_to_bronze.py
[bronze-example]: tests/qa/bronze/orchestrator_concur.py
[bronze-schemas]: tests/qa/bronze/resources/schemas
[silver]: tests/qa/silver/bronze_to_silver.py
[silver-example]: tests/qa/silver/orchestrator_concur.py
[silver-guide]: tests/qa/silver/README.md
[silver-schemas]: tests/qa/silver/resources/schemas
[silver-helper]: library/qa/bronze_to_silver_test_data.py
[gold]: tests/qa/gold/silver_to_gold.py
[gold-guide]: tests/qa/gold/README.md
[gold-sql]: tests/qa/gold/resources/sql
[gold-schemas]: tests/qa/gold/resources/schemas
[gold-views]: tests/qa/gold/view-silver_to_gold.py
[lift-shift]: tests/qa/liftshift/liftshift.py
[lift-facts]: tests/qa/liftshift/README_fact_tables.md
[lift-dims]: tests/qa/liftshift/README_dim_tables.md
[catalog-manager]: library/catalog_manager.py
[azure-storage]: library/database/azure_adls.py
[report-template]: library/qa/template_data_tests.py
[gx]: https://docs.greatexpectations.io/docs/0.18/reference/learn/migration_guide/
[notebooks]: https://learn.microsoft.com/en-us/azure/databricks/notebooks/notebook-workflows
