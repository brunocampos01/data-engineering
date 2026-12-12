import logging
from configparser import ConfigParser
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, explode, lower, regexp_replace, split, trim


def configure_job() -> ConfigParser:
    config = ConfigParser()
    config.read(Path(__file__).resolve().parents[1] / "configs" / "etl_config.ini")
    log = config["LOG"]
    logging.basicConfig(
        filename=log["LOG_FILE"],
        filemode=log["FILEMODE"],
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s: %(message)s",
    )
    return config


def tokenize(lines: DataFrame) -> DataFrame:
    text = trim(regexp_replace(lower(col("value")), r"[^a-z ]", ""))
    return lines.withColumn("token", explode(split(text, " +"))).where(col("token") != "")
