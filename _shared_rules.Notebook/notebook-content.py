# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# CELL ********************

from pyspark.sql import Column, functions as F

RULE_NAMES = [
    "VENDOR_ID_NULL",
    "PICKUP_DATETIME_NULL",
    "DROPOFF_DATETIME_NULL",
    "DROPOFF_BEFORE_PICKUP",
    "NEGATIVE_TRIP_DISTANCE",
    "PICKUP_LOCATION_NULL",
    "DROPOFF_LOCATION_NULL",
    "FARE_AMOUNT_NULL",
    "TOTAL_AMOUNT_NULL",
]

def failed_rules_array() -> Column:
    return F.array(
        F.when(F.col("VendorID").isNull(), F.lit("VENDOR_ID_NULL")),
        F.when(F.col("tpep_pickup_datetime").isNull(), F.lit("PICKUP_DATETIME_NULL")),
        F.when(F.col("tpep_dropoff_datetime").isNull(), F.lit("DROPOFF_DATETIME_NULL")),
        F.when(F.col("tpep_dropoff_datetime") < F.col("tpep_pickup_datetime"), F.lit("DROPOFF_BEFORE_PICKUP")),
        F.when(F.col("trip_distance") < 0, F.lit("NEGATIVE_TRIP_DISTANCE")),
        F.when(F.col("PULocationID").isNull(), F.lit("PICKUP_LOCATION_NULL")),
        F.when(F.col("DOLocationID").isNull(), F.lit("DROPOFF_LOCATION_NULL")),
        F.when(F.col("fare_amount").isNull(), F.lit("FARE_AMOUNT_NULL")),
        F.when(F.col("total_amount").isNull(), F.lit("TOTAL_AMOUNT_NULL")),
    )

def add_quality_columns(df, run_id, checked_at):
    return (
        df
        .withColumn("_failed_rules", F.filter(failed_rules_array(), lambda r: r.isNotNull()))
        .withColumn(
            "_quality_status",
            F.when(F.size("_failed_rules") == 0, F.lit("PASSED")).otherwise(F.lit("QUARANTINED")),
        )
        .withColumn("_quality_run_id", F.lit(run_id))
        .withColumn("_quality_checked_at", F.lit(checked_at).cast("timestamp"))
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
