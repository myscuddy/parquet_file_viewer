import os
import sys
from shutil import which

# Runtime check: ensure JAVA_HOME (or at least `java`) is available before starting PySpark
if not os.environ.get("JAVA_HOME"):
    java_path = which("java")
    if java_path is None:
        print(
            "ERROR: JAVA_HOME is not set and 'java' is not found on PATH.\n"
            "Install a JDK (e.g. OpenJDK 11) and set the JAVA_HOME environment variable.\n"
            "Example: export JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64",
            file=sys.stderr,
        )
    else:
        print(
            f"ERROR: JAVA_HOME is not set. 'java' found at {java_path}.\n"
            "Set JAVA_HOME to your JDK root (e.g. /usr/lib/jvm/java-11-openjdk-amd64).",
            file=sys.stderr,
        )
    sys.exit(1)

from pyspark.sql import SparkSession

# 1. Initialize Spark with the S3A (Hadoop AWS) package
# Note: Ensure the version matches your Spark installation (e.g., 3.x)
spark = SparkSession.builder.appName("MinIO_Example")  # type: ignore
spark = spark.config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4").getOrCreate()

# 2. Configure S3A to point to Local MinIO
hadoop_conf = spark._jsc.hadoopConfiguration()
hadoop_conf.set("fs.s3a.endpoint", "http://127.0.0.1:9000")
hadoop_conf.set("fs.s3a.access.key", "minioadmin")
hadoop_conf.set("fs.s3a.secret.key", "minioadmin")
hadoop_conf.set("fs.s3a.path.style.access", "true")
hadoop_conf.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
hadoop_conf.set("fs.s3a.connection.ssl.enabled", "false")

# 3. Create sample data and write to MinIO
data = [("Alice", 34), ("Bob", 45), ("Charlie", 29)]
df = spark.createDataFrame(data, ["Name", "Age"])

# Write to your local bucket
s3_path = "s3a://test-bucket/people.parquet"
# df.write.mode("overwrite").parquet(s3_path)
df.write.mode("append").parquet(s3_path)

# 4. Read it back
df_read = spark.read.parquet(s3_path)
df_read.show()
