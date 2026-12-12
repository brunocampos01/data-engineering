# Reverse Index with Apache Spark

This batch project indexes **45 sample books** from Project Gutenberg. Two PySpark jobs
build a word dictionary and write word-to-document pairs as Parquet. An inverted index
uses those pairs to look up the documents that contain a term without scanning the original
text.

[Architecture](#spark-architecture) · [Run a small example](#run-a-small-example) ·
[Inspect the Parquet files](#inspect-the-parquet-files) ·
[Run the integration test](#run-the-integration-test)

![Spark architecture from the book corpus to the dictionary and Parquet pairs][architecture]

## Spark architecture

1. [Build the dictionary][dictionary-job]. Spark explodes the corpus into tokens, deduplicates
   and sorts them, then assigns IDs with `RDD.zipWithIndex()`. The Parquet dictionary in
   `tmp/dict/` has `value` (string token) and `key` (long ID).
2. [Map words to documents][mapping-job]. Spark uses an inner join to match tokens found in
   each file to dictionary entries. It uses the original filename as `doc_id` and writes
   one row per distinct `(doc_id, word_id)` pair. Both columns are strings.

Both jobs lowercase the input, remove characters outside `a–z` and ASCII spaces, trim the
lines and split on runs of spaces. Removing punctuation can merge words such as
`book-store` into `bookstore`. When the vocabulary changes, the sorted IDs can shift.
Keep the dictionary and index from the same run.

![Spark tokenizes the files, joins to the dictionary and writes distinct Parquet pairs][execution]

The mapping job reads the corpus as one Spark DataFrame and gets filenames from the input
file metadata. Each run rebuilds and replaces `tmp/index/` from the source files and current
dictionary. Rerunning it with the same inputs produces the same pairs.

## Run a small example

The original environment used **Python 3.8.10**, **Java 8 (1.8.0_282)** and
**Spark 3.2.0**. [requirements.txt][requirements] pins PySpark and Py4J. The commands
below use Bash on Linux, macOS or WSL, with a JDK on `PATH` or via `JAVA_HOME`. Run them
from the repository root. [PySpark installation guide][install] · [Spark submit guide][submit]

```bash
cd projects/reverse_index
python3.8 -m venv .venv
source .venv/bin/activate
python -m pip install --require-hashes -r requirements.txt
export PYSPARK_PYTHON="$(command -v python)"

workdir="$(mktemp -d)"
cp -R configs jobs "$workdir/"
mkdir -p "$workdir/dataset" "$workdir/tmp"
printf '%s\n' 'Spark spark SQL' > "$workdir/dataset/7"
printf '%s\n' 'Spark Text' > "$workdir/dataset/9"
cd "$workdir"

spark-submit --master 'local[2]' jobs/job_generate_dict.py
spark-submit --master 'local[2]' jobs/job_map_wordid_docid.py
```

In local mode, the jobs resolve the paths from the [INI file][config] against the working
directory. Both jobs log to `tmp/log_reverse_index.log`.

![Two sample documents yield three dictionary IDs and four correct word-to-document pairs][example]

The index has four pairs. The word `spark` maps to documents `7` and `9`, `sql` maps to
`7`, and `text` maps to `9`.

## Inspect the Parquet files

From the example workspace, start the Spark shell with `pyspark --master 'local[2]'`.
The shell provides the `spark` session.

```python
dictionary = spark.read.parquet("tmp/dict/")
index = spark.read.parquet("tmp/index/")
dictionary.orderBy("key").show()

index.groupBy("doc_id", "word_id").count().orderBy("doc_id", "word_id").show()
```

Each pair in the example has a count of `1`. The four `(doc_id, word_id)` pairs are
`(7, 0)`, `(7, 1)`, `(9, 0)` and `(9, 2)`.

## Run the integration test

From `projects/reverse_index/`, with the environment above active, run
`python -m unittest discover -s tests -v`. The test runs both entry points in a
temporary workspace, checks the Parquet contents and reruns the mapping job to
verify that it replaces stale rows and produces no duplicates.

## Project layout

| Path | Purpose |
| --- | --- |
| [`dataset/`][dataset] | Numbered files containing the sample books. |
| [`jobs/`][jobs] | PySpark entry points for dictionary generation and mapping. |
| [`configs/etl_config.ini`][config] | Corpus, Parquet and log paths. |
| [`tests/`][tests] | Integration test for both Spark jobs. |
| [`images/`][images] | Architecture diagrams and original illustrations. |

<details>
<summary>Original algorithm illustrations</summary>

![Numbered input documents](images/figura_1.png)

![Example term dictionary](images/figura_2.png)

![Example inverted index](images/figura_3.png)

![Original index construction algorithm](images/figura_4.png)

</details>

[Bruno Campos][author] · [Documentation license (CC BY-SA 4.0)][documentation-license]

[architecture]: images/spark-reverse-index-architecture.png
[execution]: images/spark-mapping-execution.png
[example]: images/spark-postings-example.png
[dictionary-job]: jobs/job_generate_dict.py
[mapping-job]: jobs/job_map_wordid_docid.py
[requirements]: requirements.txt
[config]: configs/etl_config.ini
[dataset]: dataset/
[jobs]: jobs/
[images]: images/
[tests]: tests/
[author]: https://github.com/brunocampos01
[documentation-license]: https://creativecommons.org/licenses/by-sa/4.0/
[install]: https://archive.apache.org/dist/spark/docs/3.2.0/api/python/getting_started/install.html
[submit]: https://archive.apache.org/dist/spark/docs/3.2.0/submitting-applications.html
