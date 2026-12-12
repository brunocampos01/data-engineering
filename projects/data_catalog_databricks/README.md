# Data Catalog on Databricks

This project publishes descriptions and tags from an Excel data dictionary to **Unity Catalog**
and builds **Delta Lake** tables for reporting on documentation coverage. It runs on Azure
Databricks with PySpark, uses Azure Data Lake Storage (ADLS) for the workbook and Delta tables,
and produces reporting datasets for consumers such as Power BI.

[Architecture](#architecture) · [Workflow](#databricks-workflow) ·
[Gold model](#gold-reporting-model) · [Run the project](#run-the-project)

![Excel metadata flows through Unity Catalog and Delta Lake to reporting][architecture-image]

## Architecture

| Stage | What it does |
| --- | --- |
| **Landing** | Reads `DataCatalog.xlsx` from `data_catalog/` in the `landing` container. |
| **Unity Catalog** | Applies documented descriptions and tags, then reads object metadata. |
| **Bronze** | Captures sources, tables and fields. Loads layers and stewards from Excel. |
| **Silver** | Keeps the latest versions and builds source-to-table and field-usage relationships. |
| **Gold** | Builds fact tables, dimensions and monthly aggregates for reporting. |

The workbook includes `Data Stewards`, `Layers`, `Sources`, `Tables` and `Fields` sheets.
The `Tables` sheet maps business sources to workspace schemas and tables.
[Sample workbook][workbook]

### Updating Unity Catalog

![The update notebook matches Excel documentation to catalog objects][sync-image]

The update notebook reads Excel and queries the Unity Catalog information schema for existing
objects and tags. It filters the documentation by layer, matches identifiers and generates SQL
statements for the metadata writer. [Update notebook][update-job] · [SQL metadata writer][uc-writer]

| Workflow setting | Metadata updated |
| --- | --- |
| `execute_only_fields=False` | Schema and table metadata in Bronze, Silver and Gold. |
| `execute_only_fields=True` | Column descriptions and tags. Used for Silver and Gold. |

Both modes also process the catalog description. The workflow reads the resulting Unity Catalog
metadata when it builds the Bronze datasets.

## Databricks workflow

![Databricks job dependencies for metadata updates and Delta layers][workflow-image]

The job definition allows one concurrent run and specifies a daily UTC schedule.
The five metadata update tasks share the same notebook and supply different layer and mode
parameters. [Workflow JSON][workflow]

1. `install_libs` makes the job's Python libraries available.
2. The five metadata update tasks finish before `generate_bronze` starts.
3. `generate_silver` consumes Bronze. `generate_gold` builds the dimensional model from Silver.
4. `excel_update` refreshes the workbook in ADLS. In parallel, `generate_agg_facts` builds
   monthly aggregates. The post-processing task waits for both branches.

The Excel refresh saves a processed copy under `landing/data_catalog_processed/` and replaces
the workbook in the landing directory. [Workbook refresh notebook][excel-job]

## Gold reporting model

| Dataset | Reporting use |
| --- | --- |
| [`fact_sources`][fact-sources] | Source coverage and counts of related tables and columns. |
| [`fact_tables`][fact-tables] | Table documentation coverage, column counts and ingestion tags. |
| [`fact_fields`][fact-fields] | Column coverage, sensitivity and certification tags. |
| [`fact_sources_agg`][agg-sources] | Monthly measures by source and data steward. |
| [`fact_tables_agg`][agg-tables] | Monthly measures by layer, source and table. |

For example, select the Gold catalog and query the percentage of field documentation filled
in each layer. The denominator counts expected documentation slots.

```sql
SELECT
    l.layer,
    SUM(f.qty_field_documented) AS filled_slots,
    SUM(f.qty_field_document) AS expected_slots,
    ROUND(
        100.0 * SUM(f.qty_field_documented) / NULLIF(SUM(f.qty_field_document), 0),
        1
    ) AS documentation_pct
FROM data_catalog.fact_fields AS f
JOIN data_catalog.dim_layers AS l
    ON f.sk_layer = l.sk_layer
GROUP BY l.layer
ORDER BY l.layer;
```

<details>
<summary>Star schema diagrams for sources, tables and fields</summary>

### Sources

![Star schema diagram for fact_sources](data_catalog/docs/images/fact_sources_diagram.png)

### Tables

![Star schema diagram for fact_tables](data_catalog/docs/images/fact_tables_diagram.png)

### Fields

![Star schema diagram for fact_fields](data_catalog/docs/images/fact_fields_diagram.png)

[Editable draw.io model][model-source]

</details>

## Run the project

### Prerequisites

- An Azure Databricks workspace with Unity Catalog, job compute and permission to update
  the target objects. Use an ADLS location that the job identity can read and write.
- The exported job targets Databricks Runtime **13.3 LTS** (Spark **3.4.1**, Scala **2.12**).
  That runtime has reached end of support. For a new deployment, select a supported runtime
  and verify the notebooks and dependencies on it. [Runtime lifecycle][runtime] ·
  [Supported runtimes][supported-runtimes]
- The workspace `library` package for logging and storage, including
  `library.datalake_storage`. The post-processing task also needs
  `notebooks/workflow_run_logger`, an external notebook referenced by the workflow export.
- The libraries in the job export. The ADLS connector also imports `azure-storage-blob`, so
  include it if the chosen runtime does not already provide it. [Workflow JSON][workflow]

### Configure and run

1. Set the compute environment variables `Environment` and `KVScope`. Configure the Azure
   credentials in the Databricks secret scope that `KVScope` names. [Azure connector][azure]
2. Prepare development catalogs, schemas and Delta storage locations. Review the
   object-creation notebook and its SQL before using it on existing objects, because some
   DDL drops and recreates tables. The provisioning notebook also reads `magellanADLS`.
   [Object creation notebook][creator-job] · [Unity Catalog SQL](unity_catalog)
3. Upload the workbook to the `data_catalog` directory in the ADLS `landing` container.
   Keep its filename aligned with the `file_name_catalog` notebook parameter. [Workbook][workbook]
4. Adapt the exported workflow for your workspace. Set the Git source and notebook paths, job
   libraries, compute and permissions. The exported notebook paths start at `data_catalog/`.
   If the Git source is the root of this repository, prefix those paths with
   `projects/data_catalog_databricks/` and make `data_catalog` importable on the job compute.
   Resolve the post-processing notebook path or omit it from a development-only run.
   [Workflow JSON][workflow] · [Databricks job configuration][jobs-config] · [Git source][jobs-git]
5. Run `data-catalog-process` from the Databricks **Jobs & Pipelines** page. For a manual
   first run, pause the imported schedule. Check each task, the refreshed workbook and a
   Gold query before enabling scheduled execution.

## Repository map

| Path | Contents |
| --- | --- |
| [`data_catalog/jobs/`](data_catalog/jobs) | Databricks notebooks and the sample workbook. |
| [`data_catalog/src/`](data_catalog/src) | PySpark loaders, transforms, DDL and metadata updates. |
| [`unity_catalog/`](unity_catalog) | Bronze, Silver and Gold Delta table definitions. |
| [`workflow/`](workflow) | Exported Databricks job and task dependencies. |
| [`data_catalog/docs/`](data_catalog/docs) | Architecture diagrams and the editable data model. |

[Project kickoff presentation][kickoff]

[architecture-image]: data_catalog/docs/images/catalog-architecture.png
[workflow-image]: data_catalog/docs/images/catalog-workflow.png
[sync-image]: data_catalog/docs/images/catalog-metadata-sync.png
[workbook]: data_catalog/jobs/DataCatalog.xlsx
[workflow]: workflow/data-catalog-process.json
[update-job]: data_catalog/jobs/metadata_uc_update_job.py
[uc-writer]: data_catalog/src/updater/metadata_uc_writer.py
[excel-job]: data_catalog/jobs/excel_update_job.py
[creator-job]: data_catalog/jobs/catalog_creator_job.py
[azure]: database/azure_adls.py
[model-source]: data_catalog/docs/data%20modeling_diagrams.drawio.xml
[fact-sources]: unity_catalog/gold_data_catalog/data-catalog-process/data_catalog/fact_sources.sql
[fact-tables]: unity_catalog/gold_data_catalog/data-catalog-process/data_catalog/fact_tables.sql
[fact-fields]: unity_catalog/gold_data_catalog/data-catalog-process/data_catalog/fact_fields.sql
[agg-sources]:
  unity_catalog/gold_data_catalog/data-catalog-process/data_catalog/fact_sources_agg.sql
[agg-tables]:
  unity_catalog/gold_data_catalog/data-catalog-process/data_catalog/fact_tables_agg.sql
[runtime]: https://learn.microsoft.com/en-us/azure/databricks/release-notes/runtime/13.3lts
[supported-runtimes]: https://learn.microsoft.com/azure/databricks/release-notes/runtime/releases
[jobs-config]: https://learn.microsoft.com/en-us/azure/databricks/jobs/configure-job
[jobs-git]: https://learn.microsoft.com/en-us/azure/databricks/jobs/git
[kickoff]:
  https://docs.google.com/presentation/d/1Uldv4dU0pn60xcX-XoTyXj9g9-BQTBALF9D_SpU_RFY/edit
