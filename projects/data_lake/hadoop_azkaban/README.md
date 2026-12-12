# Hadoop Data Lake Orchestrated by Azkaban

An on-premises batch data lake for consolidating corporate data from relational databases
and web sources. **Azkaban** runs the ingestion and warehouse flows. **HDFS** stores the
datasets, and **HiveQL** prepares shared dimensions, facts and data marts for reporting.

[Architecture](#architecture) · [Azkaban workflows](#azkaban-workflows) ·
[Package and deploy](#package-and-deploy) · [Original cluster design](#original-cluster-design)

![Oracle and web sources feed Hadoop storage and Hive marts through Azkaban flows][architecture]

## Architecture

| Stage | Role | Where to look |
| --- | --- | --- |
| **Collect** | Import tables with Sqoop and collect web data. | [Extraction][extract] |
| **Raw** | Expose landed data through Hive table definitions. | [Raw schemas][raw] |
| **Staging** | Clean, standardize and combine data. | [Transformations][transform] |
| **Shared model** | Store shared business, calendar and account models. | [Bus schemas][bus] |
| **Warehouse** | Load dimensions and facts for data marts. | [Mart schemas][marts] |

Examples include Oracle accounts receivable ingestion, SharePoint data collection and
Google Sheets collection flows. The warehouse definitions cover domains such as headcount,
budgeting and SLA reporting. [Oracle flow][oracle] · [SharePoint flow][sharepoint] ·
[Google Sheets flow][sheets]

## Azkaban workflows

![Flow 2.0 definitions are packaged, uploaded and run as command jobs][packaging]

Each directory in `scheduling/azkaban.data.flows/` represents one Azkaban project.
The `.project` file sets `azkaban-flow-version: 2.0`. The `.flow` files declare command
jobs and their `dependsOn` relationships. The executor launches the configured scripts or
Beeline commands. [Project directories][flows] · [Azkaban Flow 2.0 guide][flow-guide]

| Project family | Example |
| --- | --- |
| `app.*` | Oracle accounts receivable loads the header before its two dependent jobs. |
| `data.operationalstore` | The effort appointments flow runs the operational-store HiveQL job. |
| `data.warehouse` | Loads headcount, budget, receivables and SLA marts. |

### Headcount example

![Four headcount dimension jobs precede the fact table job][headcount-image]

The headcount flow loads the business structure, handle, position and version dimensions
in sequence, then runs the headcount fact load. The arrows in the diagram match the
dependencies declared in the flow. [Headcount flow][headcount-flow] ·
[Headcount transformation SQL][headcount-sql]

## Package and deploy

### Build a project ZIP

From the repository root, use Python's ZIP tool to package one project. This example keeps
the warehouse project's `.project` and `.flow` files at the archive root.

```bash
cd projects/data_lake/hadoop_azkaban
flow_dir=scheduling/azkaban.data.flows/data.warehouse
mkdir -p dist/az-flows
python3 -m zipfile -c dist/az-flows/az.data.warehouse.zip \
    "$flow_dir"/*.project "$flow_dir"/*.flow
python3 -m zipfile -l dist/az-flows/az.data.warehouse.zip
```

Replace `data.warehouse` in the input and ZIP name to package another project. The original
`gradle zipAzFlow` task uses filesystem-root paths for its input and output. The ZIP command
above runs against the checkout as it is. [Gradle task][gradle-build]

### Run on an existing cluster

1. Prepare a Hadoop and Hive environment with HDFS, working Hive schemas, and an Azkaban
   executor with the relevant command-line clients, including Sqoop or Beeline for the
   jobs that use them.
2. Review each flow's command paths and supply its scripts, HiveQL and source connectors
   on the executor. Some dependencies, including the SharePoint collector, are referenced
   at deployment paths and need to be supplied separately. [Example flow][sharepoint]
3. Set the source and Hive connection settings for your environment. Apply the matching
   Hive schema files and use test tables for the first run, since some extraction and
   load jobs overwrite their targets. [Oracle import script][oracle-script] ·
   [Hive schemas](schemas)
4. In Azkaban, upload the ZIP to a test project, open a flow and choose **Execute Flow**.
   Check its dependency graph and job logs before scheduling. [Azkaban project upload][upload]

## Original cluster design

The reference deployment used an edge node for clients and job submission, a NameNode
for HDFS metadata, and DataNodes for storage. It targeted Hadoop 3.1.2, Hive 3.1.1,
Tez 0.9.2, Azkaban 3.57.0, Spark 2.4.3 and Sqoop 1.4.7. These versions describe the
original design. Apache Sqoop has since been retired. [Apache Sqoop in the Attic][attic]

<details>
<summary>Original application stack and hardware sizing</summary>

![Original application stack across the Hadoop data lake][original-app]

![Original edge node, NameNode and DataNode sizing][original-hardware]

[Original project presentation][presentation]

</details>

## Repository map

| Path | Contents |
| --- | --- |
| [`elt/extract/`](elt/extract) | Sqoop and shell extraction scripts. |
| [`elt/transform/`](elt/transform) | HiveQL for cleaning, combining and modeling data. |
| [`elt/load/`](elt/load) | Dimension and fact load scripts. |
| [`schemas/`](schemas) | Hive raw, staging, bus and mart definitions. |
| [`scheduling/azkaban.data.flows/`][flows] | Azkaban project markers and flow YAML. |
| [`scheduling/crontab/`](scheduling/crontab) | Original startup and job loader scripts. |
| [`udf/`](udf) | Hive function definitions. |
| [`docs/`](docs) | Architecture diagrams and the original presentation. |

[architecture]: docs/images/azkaban-lake-architecture.png
[packaging]: docs/images/azkaban-flow-packaging.png
[headcount-image]: docs/images/azkaban-headcount-flow.png
[original-app]: docs/images/application-architecture.png
[original-hardware]: docs/images/hardware-architecture.png
[presentation]: docs/presentation.pptx
[extract]: elt/extract
[transform]: elt/transform
[raw]: schemas/hive.raw.model
[bus]: schemas/hive.bus.model
[marts]: schemas/hive.datamart.model
[flows]: scheduling/azkaban.data.flows
[oracle]: scheduling/azkaban.data.flows/app.oracle/oracle.data.collect.ar.flow
[oracle-script]: elt/extract/oracle/ar.update.overwrite.sh
[sharepoint]:
  scheduling/azkaban.data.flows/app.sharepoint/sharepoint.docs.data.collect.controladoria.flow
[sheets]: scheduling/azkaban.data.flows/app.googlesheet
[headcount-flow]: scheduling/azkaban.data.flows/data.warehouse/headcount.data.load.flow
[headcount-sql]: elt/transform/hive.data.sync/headcount
[gradle-build]: build.gradle
[flow-guide]: https://github.com/azkaban/azkaban/wiki/Getting-started-with-Azkaban-Flow-2.0
[upload]: https://azkaban.github.io/azkaban/docs/latest/#upload-projects
[attic]: https://attic.apache.org/projects/sqoop.html
