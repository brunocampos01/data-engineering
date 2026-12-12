import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

if __package__:
    from .common import configure_job, tokenize
else:
    from common import configure_job, tokenize


def main() -> None:
    docs = configure_job()["DOC"]

    spark = SparkSession.builder.appName("Reverse index dictionary").getOrCreate()
    try:
        lines = spark.read.text(docs["PATH_DOCS"])
        terms = tokenize(lines).select(col("token").alias("value")).distinct().orderBy("value")
        entries = terms.rdd.map(lambda row: row.value).zipWithIndex()
        dictionary = spark.createDataFrame(entries, "value string, key long")
        dictionary.write.mode("overwrite").parquet(docs["PATH_DICT"])
        logging.info("Wrote dictionary to %s", docs["PATH_DICT"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
