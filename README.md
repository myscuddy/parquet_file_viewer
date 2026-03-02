# Parquet File Viewer (Iceberg-backed)

Overview
--------
This project provides two main scripts:

- `src/create_dataset.py`: reads input files using PySpark, writes each subset as an Iceberg table, and records a registry entry tracking dataset versions and subsets.
- `src/viewer.py`: a tkinter GUI that allows a user to enter a Dataset name, pick a version, pick a subset, and view the subset data in a tabular UI.

Design
------
- Each run of `create_dataset.py` creates a new version for the given dataset.
- Each input file becomes a separate Iceberg table named `{dataset}_v{version}_{idx}_{subset}` in the configured catalog and database.
- A registry table `catalog.db.dataset_registry` stores metadata: `dataset_name`, `version`, `version_date`, and an array of `subsets` (name, table, path).

Requirements
------------
- Python packages: see `requirements.txt` (install with `pip install -r requirements.txt`).
- Spark with Iceberg jars. Iceberg is a JVM library and must be provided to Spark via `--packages` or added to the Spark classpath.

Example config.json
-------------------
{
  "catalog": "iceberg_catalog",
  "db": "default",
  "warehouse": "s3a://my-bucket/warehouse",
  "catalog_type": "hadoop"
}

Running the writer
------------------
Use `spark-submit` so that Iceberg runtime jars are available. Example:

```bash
spark-submit \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.2.0 \
  src/create_dataset.py \
  --dataset mydataset \
  --files /path/to/a.csv,/path/to/b.parquet \
  --config config.json
```

Notes:
- The `--files` argument is a comma-separated list of local paths or S3 URIs (e.g., `s3a://...`).
- The script will detect CSV, JSON, and Parquet by file extension.

Running the viewer
------------------
Also run via `spark-submit` so Spark + Iceberg integration is present:

```bash
spark-submit \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.2.0 \
  src/viewer.py --config config.json
```

The viewer will prompt for a Dataset name and walk you through selecting a version and subset.

Limitations and next steps
--------------------------
- The scripts assume the runtime environment (Spark + Iceberg jars) is provided externally (via `spark-submit`).
- Authentication for S3 (if used) should be provided via standard Hadoop/Spark configs or environment variables.
- This is a minimal implementation: in production, add logging, input validation, schema handling, and pagination for very large tables.

License
-------
Provided as-is for integration and extension.
