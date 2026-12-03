"""AWS Glue (PySpark) version of pipeline/transform.py.

Reads one day of raw Open-Meteo JSON from S3, explodes the parallel hourly
arrays into rows, de-duplicates, and writes Parquet with exactly the same
column names, order and types as the pandas transform so the Redshift COPY and
Postgres load work with either.

Job arguments: --S3_BUCKET --RAW_PREFIX --PROCESSED_PREFIX --PARTITION_DATE
"""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import Window
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "S3_BUCKET", "RAW_PREFIX", "PROCESSED_PREFIX", "PARTITION_DATE"])

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
# Redshift COPY reads TIMESTAMP_MICROS, not Spark's default INT96.
spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
spark.conf.set("spark.sql.session.timeZone", "UTC")
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

ds = args["PARTITION_DATE"]
raw_path = f"s3://{args['S3_BUCKET']}/{args['RAW_PREFIX']}/dt={ds}/"
out_path = f"s3://{args['S3_BUCKET']}/{args['PROCESSED_PREFIX']}/dt={ds}/"

COLUMN_MAP = {
    "temperature_2m": "temperature_c",
    "relative_humidity_2m": "relative_humidity_pct",
    "precipitation": "precipitation_mm",
    "wind_speed_10m": "wind_speed_kmh",
    "cloud_cover": "cloud_cover_pct",
}

raw = spark.read.option("multiLine", "true").json(raw_path)

zipped = raw.select(
    F.col("metadata.city").alias("city"),
    F.col("metadata.country").alias("country"),
    F.col("metadata.latitude").cast("double").alias("latitude"),
    F.col("metadata.longitude").cast("double").alias("longitude"),
    F.to_timestamp(F.col("metadata.ingested_at")).alias("ingested_at"),
    F.explode(
        F.arrays_zip(
            F.col("payload.hourly.time").alias("time"),
            *[F.col(f"payload.hourly.{src}").alias(src) for src in COLUMN_MAP],
        )
    ).alias("h"),
)

hourly = zipped.select(
    "city",
    "country",
    "latitude",
    "longitude",
    # Open-Meteo returns naive "YYYY-MM-DDTHH:MM" strings; we request timezone=UTC
    # and the session time zone is UTC, so they parse as UTC instants.
    F.to_timestamp(F.col("h.time"), "yyyy-MM-dd'T'HH:mm").alias("observed_at"),
    *[F.col(f"h.{src}").cast("double").alias(dst) for src, dst in COLUMN_MAP.items()],
    "ingested_at",
)

# If a day was re-extracted, keep the most recently ingested reading.
latest_first = Window.partitionBy("city", "observed_at").orderBy(F.col("ingested_at").desc())
result = (
    hourly.withColumn("_rn", F.row_number().over(latest_first))
    .filter("_rn = 1")
    .drop("_rn")
    .withColumn("observation_date", F.to_date("observed_at"))
    .withColumn("observation_hour", F.hour("observed_at").cast("short"))
    .select(
        "city",
        "country",
        "latitude",
        "longitude",
        "observed_at",
        "observation_date",
        "observation_hour",
        *COLUMN_MAP.values(),
        "ingested_at",
    )
)

result.coalesce(1).write.mode("overwrite").parquet(out_path)
job.commit()
