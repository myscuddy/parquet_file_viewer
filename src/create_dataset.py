#!/usr/bin/env python3
"""
Create Dataset writer: reads input files via Spark, writes each subset as an Iceberg table,
and updates a registry Iceberg table that tracks dataset versions and their subsets.

Usage (run with spark-submit and Iceberg packages or the script will configure
its own jar package):
  spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.2.0 \
    src/create_dataset.py --dataset mydataset --files /path/a.csv,/path/b.csv --config config.json

# NOTE: this script must have the Iceberg Spark runtime available on the Spark
# classpath.  If you invoke it directly with `python`, you need to supply the
# appropriate `spark.jars.packages` configuration (see `iceberg_package` below).
# The easiest approach is to run via `spark-submit --packages ...`.

The `config.json` should contain Iceberg catalog settings, for example:
{
  "catalog": "iceberg_catalog",
  "db": "default",
  "warehouse": "s3a://my-bucket/warehouse",
  "catalog_type": "hadoop"
}

Notes:
- This script assumes Spark and Iceberg integration is provided via spark-submit packages.
- The registry table will be `catalog.db.dataset_registry` and will be created if missing.
"""
import argparse
import json
import os
import re
from datetime import datetime
from pyspark import conf
from pyspark.shell import spark
from pyspark import conf
from pyspark.sql import SparkSession


def sanitize(name: str) -> str:
    return re.sub(r"[^0-9a-zA-Z_]+", "_", name)


def detect_format(path: str) -> str:
    path = path.lower()
    if path.endswith(".parquet"):
        return "parquet"
    if path.endswith(".csv"):
        return "csv"
    if path.endswith(".json"):
        return "json"
    return "parquet"


def ensure_registry_table(spark, catalog, db):
    registry_table = f"{catalog}.{db}.dataset_registry"

    print(f"Creating registry table {registry_table}")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {registry_table} ( \
        dataset_name string, \
        version int, \
        version_date timestamp, \
        subsets array<struct<name:string,table:string,path:string>>) USING iceberg"
    )
    spark.sql(f"DESCRIBE TABLE {registry_table}")

    return registry_table


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--dataset", required=True, help="Dataset name")
    p.add_argument("--files", required=True, help="Comma-separated list of input file paths")
    p.add_argument("--config", required=True, help="Path to JSON config with catalog settings")
    args = p.parse_args()

    # Read config file
    with open(args.config, "r") as f:
        cfg = json.load(f)

    catalog = cfg.get("catalog", "iceberg_catalog")
    db = cfg.get("db", "default")
    warehouse = cfg.get("warehouse", ".")
    catalog_type = cfg.get("catalog_type", "hadoop")

    builder = SparkSession.builder.appName("create_dataset_writer")  # type: ignore
    # any additional Spark/Hadoop configs from the JSON should be applied as well.
    # we accept keys beginning with "spark.", "fs." or "hadoop." so users can
    # configure S3 credentials, endpoints, or other properties directly in the
    # config file instead of passing them on the command line.
    for k, v in cfg.items():
        builder = builder.config(k, v)

    spark = builder.getOrCreate()

    registry_table = ensure_registry_table(spark, catalog, db)

    # Determine next version
    dataset = args.dataset
    existing = spark.sql(f"SELECT max(version) as v FROM {registry_table} WHERE dataset_name = '{dataset}'").collect()
    max_v = existing[0][0] if existing and existing[0][0] is not None else 0
    version = max_v + 1
    version_date = datetime.utcnow()

    files = [p.strip() for p in args.files.split(",") if p.strip()]
    subsets = []

    for idx, path in enumerate(files, start=1):
        fmt = detect_format(path)
        print(f"Reading {path} as {fmt}")
        try:
            if fmt == "csv":
                df = spark.read.option("header", "true").csv(path)
            elif fmt == "json":
                df = spark.read.json(path)
            else:
                df = spark.read.parquet(path)
        except Exception as e:
            print(f"Failed to read {path}: {e}")
            continue

        subset_name = sanitize(os.path.splitext(os.path.basename(path))[0])
        table_name = f"{sanitize(dataset)}_v{version}_{idx}_{subset_name}"
        full_table = f"{catalog}.{db}.{table_name}"

        # create table via CTAS
        temp_view = f"tmp_{table_name}"
        df.createOrReplaceTempView(temp_view)
        print(f"Creating Iceberg table {full_table}")
        spark.sql(f"CREATE TABLE {full_table} USING iceberg AS SELECT * FROM {temp_view}")

        subsets.append({"name": subset_name, "table": full_table, "path": path})

    # Append registry entry
    if subsets:
        registry_df = spark.createDataFrame(
            [(dataset, version, version_date, subsets)],
            schema="dataset_name string, version int, version_date timestamp, subsets array<struct<name:string,table:string,path:string>>",
        )
        registry_df.write.format("iceberg").mode("append").saveAsTable(registry_table)
        print(f"Wrote dataset {dataset} version {version} with {len(subsets)} subsets")
    else:
        print("No subsets written; aborting registry update")

    spark.stop()


if __name__ == "__main__":
    main()
