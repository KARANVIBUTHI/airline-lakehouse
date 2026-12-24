# Databricks notebook source
dbutils.widgets.text("period", "2024-01")
period = dbutils.widgets.get("period")

# COMMAND ----------

from pyspark.sql import functions as F

bronze = spark.table("workspace.airline_bronze.flights").where(F.col("period") == period)

typed = bronze.selectExpr(
    "try_cast(FlightDate AS DATE) AS flight_date",
    "upper(trim(Reporting_Airline)) AS carrier_code",
    "trim(Flight_Number_Reporting_Airline) AS flight_number",
    "nullif(trim(Tail_Number), '') AS tail_number",
    "upper(trim(Origin)) AS origin_code",
    "upper(trim(Dest)) AS dest_code",
    "lpad(trim(CRSDepTime), 4, '0') AS sched_dep_time",
    "try_cast(DepDelay AS DOUBLE) AS dep_delay_min",
    "try_cast(ArrDelay AS DOUBLE) AS arr_delay_min",
    "coalesce(try_cast(Cancelled AS DOUBLE), 0) = 1 AS is_cancelled",
    "nullif(trim(CancellationCode), '') AS cancellation_code",
    "coalesce(try_cast(Diverted AS DOUBLE), 0) = 1 AS is_diverted",
    "try_cast(Distance AS DOUBLE) AS distance_miles",
    "try_cast(CarrierDelay AS DOUBLE) AS carrier_delay_min",
    "try_cast(WeatherDelay AS DOUBLE) AS weather_delay_min",
    "try_cast(NASDelay AS DOUBLE) AS nas_delay_min",
    "try_cast(SecurityDelay AS DOUBLE) AS security_delay_min",
    "try_cast(LateAircraftDelay AS DOUBLE) AS late_aircraft_delay_min",
    "period",
)

rules = {
    "flight_date_in_period": "date_format(flight_date, 'yyyy-MM') = period",
    "carrier_present": "length(carrier_code) > 0",
    "airports_present": "length(origin_code) = 3 AND length(dest_code) = 3",
    "distance_positive": "distance_miles > 0",
    "flown_has_departure_delay": "is_cancelled OR dep_delay_min IS NOT NULL",
}
broken = [
    F.when(~F.coalesce(F.expr(rule), F.lit(False)), F.lit(name))
    for name, rule in rules.items()
]
marked = typed.withColumn("broken_rules", F.array_compact(F.array(*broken)))
good = marked.where(F.size("broken_rules") == 0).drop("broken_rules")
bad = marked.where(F.size("broken_rules") > 0)

key = ["flight_date", "carrier_code", "flight_number", "origin_code", "dest_code", "sched_dep_time"]
clean = good.dropDuplicates(key)

rows_in, rows_bad, rows_good, rows_out = typed.count(), bad.count(), good.count(), clean.count()
print(f"in: {rows_in}  quarantined: {rows_bad}  duplicates: {rows_good - rows_out}  out: {rows_out}")


def save_month(df, table):
    writer = df.write.mode("overwrite")
    if spark.catalog.tableExists(table):
        writer = writer.option("replaceWhere", f"period = '{period}'")
    writer.saveAsTable(table)


save_month(bad, "workspace.airline_silver.flights_quarantine")

if rows_bad > rows_in * 0.01:
    raise ValueError(f"Too many bad rows: {rows_bad} of {rows_in}")

save_month(clean, "workspace.airline_silver.flights")
print("silver done")