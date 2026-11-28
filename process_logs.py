import logging
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")


def main():
    start_time = time.time()

    spark = (
        SparkSession.builder
        .appName("LogBatchProcessingLab")
        .getOrCreate()
    )

    input_path = os.getenv("INPUT_PATH", "data/raw_logs.json")
    clean_output = os.getenv("CLEAN_OUTPUT", "s3a://my-log-lab/clean_logs/")
    bad_output = os.getenv("BAD_OUTPUT", "s3a://my-log-lab/bad_records/")

    # 1. Read raw JSON logs
    logging.info("Reading raw logs from %s...", input_path)
    raw_df = spark.read.json(input_path)
    total_rows = raw_df.count()
    logging.info("Total records read: %s", f"{total_rows:,}")

    # 2. Clean fields and extract date for partitioning
    df = (
        raw_df
        .withColumn("endpoint", F.lower(F.trim(F.col("endpoint"))))
        .withColumn("log_date", F.to_date(F.col("timestamp")))
    )

    # 3. Validate records and separate bad rows
    is_valid = (
        F.col("event_id").isNotNull()
        & F.col("endpoint").isNotNull()
        & F.col("log_date").isNotNull()
        & F.col("status_code").between(100, 599)
        & ((F.col("type") != "payment") | (F.col("amount") > 0))
    )

    clean_df = df.filter(is_valid)
    bad_df = df.filter(~is_valid)

    valid_count = clean_df.count()
    bad_count = bad_df.count()

    logging.info("Valid records kept: %s", f"{valid_count:,}")
    if bad_count > 0:
        logging.warning("Malformed records flagged: %s", f"{bad_count:,}")
        bad_df.write.mode("overwrite").json(bad_output)

    # 4. Save clean records as partitioned Parquet in S3
    (
        clean_df.write
        .mode("overwrite")
        .partitionBy("log_date")
        .parquet(clean_output)
    )

    elapsed = round(time.time() - start_time, 2)
    logging.info("Saved partitioned Parquet files to %s", clean_output)
    logging.info("Job finished in %.2f seconds.", elapsed)
    spark.stop()


if __name__ == "__main__":
    main()
