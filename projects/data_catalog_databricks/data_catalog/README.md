# Data catalog notebooks

The notebooks apply Excel metadata to Unity Catalog, build the Delta catalog by layer
and refresh the documentation workbook. The project guide covers the full workflow and
workspace configuration. [Project README](../README.md)

| Path | Role |
| --- | --- |
| [`jobs/`](jobs) | Databricks notebook entry points and the sample `DataCatalog.xlsx`. |
| [`src/loader/`](src/loader) | Reads metadata from the workbook, Unity Catalog and Delta tables. |
| [`src/transformer/`](src/transformer) | Normalizes metadata and builds facts and dimensions. |
| [`src/updater/`](src/updater) | Applies generated SQL to update catalog object metadata. |
| [`src/writer/`](src/writer) | Writes Delta tables and the refreshed Excel workbook to ADLS. |
| [`src/catalog_creator/`](src/catalog_creator) | Creates catalogs, schemas and tables from SQL. |

- [Run the workflow](../README.md#run-the-project)
- [See the Gold model and star schemas](../README.md#gold-reporting-model)
- [Open the diagram assets](docs/images)
