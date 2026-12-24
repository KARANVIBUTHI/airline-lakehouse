# Databricks notebook source
dbutils.widgets.text("period", "2024-01")
period = dbutils.widgets.get("period")

# COMMAND ----------

from pyspark.sql import functions as F

path = f"/Volumes/workspace/airline_bronze/landing/flights/flights_{period}.csv"
table = "workspace.airline_bronze.flights"

columns = [
    "FlightDate", "Reporting_Airline", "Flight_Number_Reporting_Airline", "Tail_Number",
    "Origin", "Dest", "CRSDepTime", "DepDelay", "ArrDelay", "Cancelled", "CancellationCode",
    "Diverted", "Distance", "CarrierDelay", "WeatherDelay", "NASDelay", "SecurityDelay",
    "LateAircraftDelay",
]

raw = spark.read.option("header", True).csv(path)

bronze = raw.select(
    *columns,
    F.lit(period).alias("period"),
    F.lit(f"flights_{period}.csv").alias("source_file"),
    F.current_timestamp().alias("loaded_at"),
)

writer = bronze.write.mode("overwrite")
if spark.catalog.tableExists(table):
    writer = writer.option("replaceWhere", f"period = '{period}'")
writer.saveAsTable(table)

print("bronze done")