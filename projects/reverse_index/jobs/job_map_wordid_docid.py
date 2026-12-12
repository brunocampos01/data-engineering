import logging
from urllib.parse import unquote

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, input_file_name, regexp_extract, udf

if __package__:
    from .common import configure_job, tokenize
else:
    from common import configure_job, tokenize


def main() -> None:
    docs = configure_job()["DOC"]

    spark = SparkSession.builder.appName("Reverse index document mapping").getOrCreate()
    try:
        file_name = regexp_extract(input_file_name(), r"[^/]+$", 0)
        lines = spark.read.text(docs["PATH_DOCS"]).withColumn("file_name", file_name)
        terms = tokenize(lines).select("file_name", "token")
        dictionary = spark.read.parquet(docs["PATH_DICT"]).select(
            col("value").alias("token"), col("key").cast("string").alias("word_id")
        )
        matches = terms.join(dictionary, on="token", how="inner")
        # Spark reports file URIs. Decode the basename to keep the original document ID.
        decode_file_name = udf(unquote, "string")
        index = matches.select(
            decode_file_name(col("file_name")).alias("doc_id"), "word_id"
        ).distinct()
        index.write.mode("overwrite").parquet(docs["PATH_INDEX"])
        logging.info("Wrote reverse index to %s", docs["PATH_INDEX"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
