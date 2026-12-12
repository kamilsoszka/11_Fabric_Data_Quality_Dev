# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "e3c81730-469e-4ca0-a08f-bf941ac02c6f",
# META       "default_lakehouse_name": "lh_data_quality",
# META       "default_lakehouse_workspace_id": "4059fec2-4e4c-4b6d-b7f8-273305c44bed",
# META       "known_lakehouses": [
# META         {
# META           "id": "e3c81730-469e-4ca0-a08f-bf941ac02c6f"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

import json
import os
import shutil
from datetime import datetime, timezone

import pyarrow.parquet as pq
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from pyspark.sql import functions as F
from pyspark.sql import types as T

# --- POPRAWKA: Parametryzacja (zostanie nadpisane przez Fabric Pipeline) ---
source_period = "2026-01"
source_file_name = f"yellow_tripdata_{source_period}.parquet"
source_url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/{source_file_name}"

local_temporary_file = f"/tmp/yellow_tripdata_{source_period}.download.parquet"
onelake_directory = "/lakehouse/default/Files/01_raw"
onelake_target_file = f"{onelake_directory}/{source_file_name}"
onelake_staging_file = f"{onelake_directory}/yellow_tripdata_{source_period}.staging.parquet"
spark_source_path = f"Files/01_raw/{source_file_name}"

bronze_table = "`01_bronze`.yellow_taxi_trips"
bronze_table_display_name = "01_bronze.yellow_taxi_trips"

expected_source_record_count = 3_724_889
expected_source_column_count = 20
expected_bronze_column_count = 23

download_timeout_seconds = 300
download_chunk_size_bytes = 8 * 1024 * 1024
minimum_file_size_bytes = 1 * 1024 * 1024

required_source_columns = [
    "VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
    "passenger_count", "trip_distance", "RatecodeID", "store_and_fwd_flag",
    "PULocationID", "DOLocationID", "payment_type", "fare_amount", "extra",
    "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge",
    "total_amount", "congestion_surcharge", "Airport_fee",
]

technical_columns = ["_ingested_at", "_source_file", "_source_period"]
datetime_columns = ["tpep_pickup_datetime", "tpep_dropoff_datetime"]

def remove_file_if_present(file_path):
    if os.path.exists(file_path):
        os.remove(file_path)

def create_http_session():
    retry_strategy = Retry(
        total=4, connect=4, read=4, status=4, backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=frozenset(["GET"]), raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session

def validate_required_columns(actual_columns, required_columns, dataset_name):
    missing_columns = sorted(set(required_columns) - set(actual_columns))
    if missing_columns:
        raise RuntimeError(f"{dataset_name} is missing required columns: {missing_columns}")

def download_to_local_file():
    remove_file_if_present(local_temporary_file)
    downloaded_bytes = 0
    expected_content_length = None
    session = create_http_session()

    try:
        with session.get(
            source_url, stream=True, timeout=download_timeout_seconds,
        ) as response:
            response.raise_for_status()
            content_length_header = response.headers.get("Content-Length")
            if content_length_header is not None:
                expected_content_length = int(content_length_header)

            with open(local_temporary_file, "wb") as output_file:
                try:
                    for chunk in response.iter_content(chunk_size=download_chunk_size_bytes):
                        if not chunk:
                            continue
                        output_file.write(chunk)
                        downloaded_bytes += len(chunk)
                    output_file.flush()
                    os.fsync(output_file.fileno())
                except Exception as stream_error:
                    remove_file_if_present(local_temporary_file)
                    raise RuntimeError(
                        f"Download interrupted. Received {downloaded_bytes} bytes."
                    ) from stream_error
    finally:
        session.close()

    if not os.path.exists(local_temporary_file):
        raise RuntimeError("The local temporary file was not created.")

    actual_file_size = os.path.getsize(local_temporary_file)
    if actual_file_size != downloaded_bytes:
        raise RuntimeError(f"Downloaded bytes ({downloaded_bytes}) != File size ({actual_file_size}).")
    if actual_file_size < minimum_file_size_bytes:
        raise RuntimeError("Downloaded file is unexpectedly small.")
    if expected_content_length is not None and actual_file_size != expected_content_length:
        raise RuntimeError(f"File size ({actual_file_size}) != Content-Length ({expected_content_length}).")

    return {"downloaded_bytes": downloaded_bytes, "content_length": expected_content_length, "file_size": actual_file_size}

def validate_local_parquet():
    try:
        parquet_file = pq.ParquetFile(local_temporary_file)
    except Exception as error:
        raise RuntimeError("The downloaded local file is not a valid Parquet file.") from error

    source_columns = parquet_file.schema_arrow.names
    source_column_count = len(source_columns)
    source_record_count = parquet_file.metadata.num_rows

    if source_column_count != expected_source_column_count:
        raise RuntimeError("Source column count mismatch.")
    if len(set(source_columns)) != source_column_count:
        raise RuntimeError("Source Parquet contains duplicate column names.")

    validate_required_columns(source_columns, required_source_columns, "Source Parquet")

    reserved_columns = sorted(set(source_columns) & set(technical_columns))
    if reserved_columns:
        raise RuntimeError(f"Reserved columns found: {reserved_columns}")

    if source_record_count != expected_source_record_count:
        raise RuntimeError("Source record count mismatch.")

    return {"source_columns": source_columns, "source_column_count": source_column_count, "source_record_count": source_record_count, "row_group_count": parquet_file.metadata.num_row_groups}

def publish_file_to_onelake():
    os.makedirs(onelake_directory, exist_ok=True)
    remove_file_if_present(onelake_staging_file)
    shutil.copyfile(local_temporary_file, onelake_staging_file)

    local_size = os.path.getsize(local_temporary_file)
    staging_size = os.path.getsize(onelake_staging_file)

    if staging_size != local_size:
        raise RuntimeError("OneLake staging file size differs.")

    os.replace(onelake_staging_file, onelake_target_file)

    if not os.path.exists(onelake_target_file):
        raise RuntimeError("The OneLake target file does not exist.")
    return os.path.getsize(onelake_target_file)

def read_source_with_spark(expected_columns, expected_record_count):
    try:
        source_dataframe = spark.read.format("parquet").load(spark_source_path)
    except Exception as error:
        raise RuntimeError(f"Cannot read {spark_source_path}") from error

    if source_dataframe.columns != expected_columns:
        raise RuntimeError("Spark column order mismatch.")
    if source_dataframe.count() != expected_record_count:
        raise RuntimeError("Spark record count mismatch.")
    return source_dataframe

def create_bronze_dataframe(source_dataframe, ingestion_timestamp):
    return (
        source_dataframe
        .withColumn("tpep_pickup_datetime", F.col("tpep_pickup_datetime").cast(T.TimestampType()))
        .withColumn("tpep_dropoff_datetime", F.col("tpep_dropoff_datetime").cast(T.TimestampType()))
        .withColumn("_ingested_at", F.lit(ingestion_timestamp).cast(T.TimestampType()))
        .withColumn("_source_file", F.lit(source_file_name))
        .withColumn("_source_period", F.lit(source_period))
    )

def validate_bronze_before_write(bronze_dataframe, source_columns, expected_record_count):
    expected_columns = source_columns + technical_columns
    if bronze_dataframe.columns != expected_columns:
        raise RuntimeError("Bronze column order mismatch.")
    if len(bronze_dataframe.columns) != expected_bronze_column_count:
        raise RuntimeError("Bronze column count mismatch.")
    for column_name in datetime_columns + ["_ingested_at"]:
        if not isinstance(bronze_dataframe.schema[column_name].dataType, T.TimestampType):
            raise RuntimeError(f"{column_name} must be TimestampType.")
    if bronze_dataframe.count() != expected_record_count:
        raise RuntimeError("Bronze pre-write count mismatch.")
    return expected_columns

def write_and_validate_bronze(bronze_dataframe, expected_columns, expected_record_count, ingestion_timestamp):
    bronze_dataframe.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(bronze_table)
    persisted_bronze = spark.table(bronze_table)
    
    if persisted_bronze.columns != expected_columns:
        raise RuntimeError("Persisted Bronze columns differ.")
    if persisted_bronze.count() != expected_record_count:
        raise RuntimeError("Persisted Bronze count differs.")
    return persisted_bronze.count(), persisted_bronze.schema.jsonValue()

ingestion_started_at = datetime.now(timezone.utc).replace(tzinfo=None)
try:
    download_result = download_to_local_file()
    parquet_validation = validate_local_parquet()
    target_file_size = publish_file_to_onelake()
    source_dataframe = read_source_with_spark(
        expected_columns=parquet_validation["source_columns"],
        expected_record_count=parquet_validation["source_record_count"],
    )
    bronze_dataframe = create_bronze_dataframe(source_dataframe, ingestion_started_at)
    expected_bronze_columns = validate_bronze_before_write(
        bronze_dataframe, parquet_validation["source_columns"], parquet_validation["source_record_count"]
    )
    persisted_record_count, persisted_schema = write_and_validate_bronze(
        bronze_dataframe, expected_bronze_columns, parquet_validation["source_record_count"], ingestion_started_at
    )
    
    ingestion_completed_at = datetime.now(timezone.utc).replace(tzinfo=None)
    execution_duration_seconds = (ingestion_completed_at - ingestion_started_at).total_seconds()
    
    result_payload = {
        "status": "PASSED",
        "source_url": source_url,
        "source_file": source_file_name,
        "source_period": source_period,
        "spark_source_path": spark_source_path,
        "bronze_table": bronze_table_display_name,
        "source_record_count": parquet_validation["source_record_count"],
        "bronze_record_count": persisted_record_count,
        "source_column_count": parquet_validation["source_column_count"],
        "bronze_column_count": len(expected_bronze_columns),
        "bronze_datetime_types": {
            column_name: spark.table(bronze_table).schema[column_name].dataType.simpleString()
            for column_name in datetime_columns
        },
        "row_group_count": parquet_validation["row_group_count"],
        "downloaded_bytes": download_result["downloaded_bytes"],
        "content_length": download_result["content_length"],
        "target_file_size": target_file_size,
        "ingested_at": ingestion_started_at.isoformat(),
        "completed_at": ingestion_completed_at.isoformat(),
        "execution_duration_seconds": execution_duration_seconds,
    }

except Exception as error:
    remove_file_if_present(local_temporary_file)
    remove_file_if_present(onelake_staging_file)

    failure_payload = {
        "status": "FAILED",
        "source_url": source_url,
        "source_file": source_file_name,
        "source_period": source_period,
        "spark_source_path": spark_source_path,
        "bronze_table": bronze_table_display_name,
        "error_type": type(error).__name__,
        "error_message": str(error),
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }

    print(json.dumps(failure_payload, indent=2))
    raise

remove_file_if_present(local_temporary_file)
remove_file_if_present(onelake_staging_file)

print("Bronze ingestion validation PASSED.")
print(json.dumps(result_payload, indent=2))

notebookutils.notebook.exit(json.dumps(result_payload))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

source_file = "Files/01_raw/yellow_tripdata_2026-01.parquet"

df_source = spark.read.parquet(source_file)

print(f"Number of records: {df_source.count():,}")
print(f"Number of columns: {len(df_source.columns)}")

display(df_source.limit(10))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

bronze_table = "`01_bronze`.yellow_taxi_trips"

df_bronze = (
    df_source
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn(
        "_source_file",
        F.lit("yellow_tripdata_2026-01.parquet")
    )
    .withColumn(
        "_source_period",
        F.lit("2026-01")
    )
)

(
    df_bronze.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(bronze_table)
)

print(f"Bronze table created: {bronze_table}")
print(f"Number of records written: {spark.table(bronze_table).count():,}")
print(f"Number of columns written: {len(spark.table(bronze_table).columns)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
