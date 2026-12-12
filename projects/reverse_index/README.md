# Reverse Index with Apache Spark

This batch project indexes **45 sample books** from Project Gutenberg. Two PySpark jobs
build a word dictionary and write word-to-document pairs as Parquet. An inverted index
uses those pairs to look up the documents that contain a term without scanning the original
text.

[Architecture](#spark-architecture) · [Run a small example](#run-a-small-example) ·
[Inspect the Parquet files](#inspect-the-parquet-files) · [Known limitations](#known-limitations)

![Spark architecture from the book corpus to the dictionary and Parquet pairs][architecture]

## Spark architecture

1. [Build the dictionary][dictionary-job]. Spark explodes the corpus into tokens, deduplicates
   and sorts them, then assigns IDs with `RDD.zipWithIndex()`. The Parquet dictionary in
   `tmp/dict/` has `value` (string token) and `key` (long ID).
2. [Map words to documents][mapping-job]. Spark joins each file's tokens to the dictionary.
   The filename becomes `doc_id`. The Parquet index in `tmp/index/` has `doc_id` and
   `word_id`, both strings.

Both jobs lowercase the input, remove characters outside `a–z` and ASCII spaces, trim the
lines and split them on a literal space. When the vocabulary changes, the sorted IDs can
shift. Keep the dictionary and index from the same run.

![Word IDs move from Spark to the Python driver and back before the Parquet write][execution]

The mapping job loops over local filenames on the Python driver. For each file, Spark
joins to the dictionary, then `collect()` sends the IDs to the driver. The driver attaches
the filename and creates a new RDD. The job writes pairs after combining them with the
existing index. See the [mapping code][mapping-job] for the join, union and write, and
the [Spark documentation][collect] for the behavior of `collect()`.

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
directory. The example creates a fresh workspace so the mapping job starts with no
existing index. Both jobs log to `tmp/log_reverse_index.log`.

![Two sample documents yield three dictionary IDs and four correct word-to-document pairs][example]

For these files, a correct index has four distinct pairs. The word `spark` maps to documents
`7` and `9`, `sql` maps to `7`, and `text` maps to `9`. Compare those pairs with the
mapping job's raw output using the commands below.

## Inspect the Parquet files

From the example workspace, start the Spark shell with `pyspark --master 'local[2]'`.
The shell provides the `spark` session.

```python
dictionary = spark.read.parquet("tmp/dict/")
index = spark.read.parquet("tmp/index/")
dictionary.orderBy("key").show()

index.groupBy("doc_id", "word_id").count().orderBy("doc_id", "word_id").show()
```

The grouped counts expose duplicates in the raw output. The example has no document
`0`, so a row with `doc_id = '0'` comes from the seed. The right join produces a pair
for `text` in document `7`, which contains only `spark` and `sql`.

## Known limitations

- The mapping job's right outer join keeps every dictionary term, including terms
  absent from the current document.
- The job seeds the Parquet index with `('0', '0')`, which can be indistinguishable from
  a real pair in the full corpus. It then unions previous rows with each document's
  pairs and appends the union to the same index, duplicating earlier rows. Repeated
  runs in the same workspace also append to the existing output.
- The driver opens one document at a time and materializes IDs using `collect()`.
  Repeated scans and writes of the growing index make even a modest corpus expensive.
  Use the two-file example to inspect the current implementation.
- Characters outside the ASCII allowlist are deleted, which can join words separated by
  punctuation. Splitting on a single space can produce empty tokens.

## Project layout

| Path | Purpose |
| --- | --- |
| [`dataset/`][dataset] | Numbered files containing the sample books. |
| [`jobs/`][jobs] | PySpark entry points for dictionary generation and mapping. |
| [`configs/etl_config.ini`][config] | Corpus, Parquet and log paths. |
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
[author]: https://github.com/brunocampos01
[documentation-license]: https://creativecommons.org/licenses/by-sa/4.0/
[install]: https://archive.apache.org/dist/spark/docs/3.2.0/api/python/getting_started/install.html
[submit]: https://archive.apache.org/dist/spark/docs/3.2.0/submitting-applications.html
[collect]: https://archive.apache.org/dist/spark/docs/3.2.0/api/python/reference/api/pyspark.sql.DataFrame.collect.html
