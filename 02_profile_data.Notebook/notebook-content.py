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

bronze_table = "`01_bronze`.yellow_taxi_trips"

df_bronze = spark.table(bronze_table)

df_bronze.printSchema()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

null_profile = df_bronze.select([
    F.sum(F.col(column).isNull().cast("long")).alias(column)
    for column in df_bronze.columns
])

display(null_profile)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

total_rows = df_bronze.count()

null_profile_vertical = (
    df_bronze
    .select([
        F.sum(F.col(column).isNull().cast("long")).alias(column)
        for column in df_bronze.columns
    ])
    .select(
        F.explode(
            F.array(*[
                F.struct(
                    F.lit(column).alias("column_name"),
                    F.col(column).alias("null_count")
                )
                for column in df_bronze.columns
            ])
        ).alias("profile")
    )
    .select(
        F.col("profile.column_name"),
        F.col("profile.null_count"),
        F.round(
            F.col("profile.null_count") / F.lit(total_rows) * 100,
            2
        ).alias("null_percentage")
    )
    .orderBy(
        F.desc("null_count"),
        F.asc("column_name")
    )
)

display(null_profile_vertical)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

columns_with_nulls = [
    "passenger_count",
    "RatecodeID",
    "store_and_fwd_flag",
    "congestion_surcharge",
    "Airport_fee"
]

null_pattern = (
    df_bronze
    .groupBy(*[
        F.col(column).isNull().alias(f"{column}_is_null")
        for column in columns_with_nulls
    ])
    .count()
    .orderBy(F.desc("count"))
)

display(null_pattern)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

vendor_null_profile = (
    df_bronze
    .withColumn(
        "five_fields_missing",
        F.col("passenger_count").isNull()
        & F.col("RatecodeID").isNull()
        & F.col("store_and_fwd_flag").isNull()
        & F.col("congestion_surcharge").isNull()
        & F.col("Airport_fee").isNull()
    )
    .groupBy("VendorID", "five_fields_missing")
    .count()
    .orderBy("VendorID", "five_fields_missing")
)

display(vendor_null_profile)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

daily_null_profile = (
    df_bronze
    .withColumn(
        "pickup_date",
        F.to_date("tpep_pickup_datetime")
    )
    .withColumn(
        "five_fields_missing",
        F.col("passenger_count").isNull()
        & F.col("RatecodeID").isNull()
        & F.col("store_and_fwd_flag").isNull()
        & F.col("congestion_surcharge").isNull()
        & F.col("Airport_fee").isNull()
    )
    .groupBy("pickup_date")
    .agg(
        F.count("*").alias("total_records"),
        F.sum(
            F.col("five_fields_missing").cast("long")
        ).alias("missing_records")
    )
    .withColumn(
        "missing_percentage",
        F.round(
            F.col("missing_records") / F.col("total_records") * 100,
            2
        )
    )
    .orderBy("pickup_date")
)

display(daily_null_profile)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
