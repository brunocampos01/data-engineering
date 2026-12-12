import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession


PROJECT = Path(__file__).resolve().parents[1]


class ReverseIndexTest(unittest.TestCase):
    def test_jobs_replace_old_index_with_exact_postings(self):
        with tempfile.TemporaryDirectory(prefix="reverse index ") as folder:
            workspace = Path(folder)
            shutil.copytree(PROJECT / "jobs", workspace / "jobs")
            shutil.copytree(PROJECT / "configs", workspace / "configs")
            dataset = workspace / "dataset"
            dataset.mkdir()
            output = workspace / "tmp"
            output.mkdir()

            second_doc = "9 report +%.txt"
            (dataset / "7").write_text("Spark spark  SQL\nSQL\n", encoding="utf-8")
            (dataset / second_doc).write_text("Spark Text\n", encoding="utf-8")
            (dataset / "10").write_text("!!!\n", encoding="utf-8")

            self.submit(workspace, "job_generate_dict.py")
            spark = (
                SparkSession.builder.master("local[2]")
                .appName("Verify reverse index")
                .config("spark.ui.enabled", "false")
                .getOrCreate()
            )
            try:
                dictionary = spark.read.parquet(str(output / "dict"))
                self.assertEqual(dict(dictionary.dtypes), {"value": "string", "key": "bigint"})
                self.assertCountEqual(
                    [(row.value, row.key) for row in dictionary.collect()],
                    [("spark", 0), ("sql", 1), ("text", 2)],
                )

                index_path = str(output / "index")
                stale_rows = [("0", "0"), ("0", "0"), ("7", "2"), ("deleted", "42")]
                spark.createDataFrame(stale_rows, "doc_id string, word_id string").write.parquet(
                    index_path
                )

                expected = [("7", "0"), ("7", "1"), (second_doc, "0"), (second_doc, "2")]
                for run in (1, 2):
                    with self.subTest(run=run):
                        self.submit(workspace, "job_map_wordid_docid.py")
                        index = spark.read.parquet(index_path)
                        self.assertEqual(
                            dict(index.dtypes), {"doc_id": "string", "word_id": "string"}
                        )
                        self.assertCountEqual(
                            [(row.doc_id, row.word_id) for row in index.collect()], expected
                        )
            finally:
                spark.stop()

    def submit(self, workspace, script):
        result = subprocess.run(
            [
                "spark-submit",
                "--master", "local[2]",
                "--conf", "spark.sql.shuffle.partitions=4",
                "--conf", "spark.ui.enabled=false",
                str(Path("jobs") / script),
            ],
            cwd=workspace,
            env={**os.environ, "PYSPARK_PYTHON": sys.executable},
            capture_output=True,
            text=True,
            timeout=180,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
