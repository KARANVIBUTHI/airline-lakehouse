# Databricks notebook source
checks = {
    "every flight has a unique id": """
        SELECT flight_id FROM workspace.airline_gold.fact_flights
        GROUP BY flight_id HAVING count(*) > 1""",
    "every flight matches a carrier and a date": """
        SELECT f.flight_id
        FROM workspace.airline_gold.fact_flights AS f
        LEFT JOIN workspace.airline_gold.dim_carrier AS c ON c.carrier_code = f.carrier_code
        LEFT JOIN workspace.airline_gold.dim_date AS d ON d.date_key = f.date_key
        WHERE c.carrier_code IS NULL OR d.date_key IS NULL""",
    "no rows lost between silver and gold": """
        SELECT * FROM (
            SELECT (SELECT count(*) FROM workspace.airline_silver.flights) AS silver_rows,
                   (SELECT count(*) FROM workspace.airline_gold.fact_flights) AS gold_rows
        ) WHERE silver_rows <> gold_rows OR gold_rows = 0""",
    "summary adds up to the fact table": """
        SELECT * FROM (
            SELECT (SELECT sum(flights) FROM workspace.airline_gold.mart_carrier_monthly) AS mart_flights,
                   (SELECT count(*) FROM workspace.airline_gold.fact_flights) AS fact_flights
        ) WHERE NOT (mart_flights <=> fact_flights)""",
    "every carrier has a name": """
        SELECT carrier_code FROM workspace.airline_gold.dim_carrier
        WHERE carrier_name = 'Unknown'""",
}

failed = []
for name, sql in checks.items():
    bad_rows = spark.sql(sql).limit(5).collect()
    print("FAIL" if bad_rows else "PASS", "-", name)
    if bad_rows:
        failed.append(name)

if failed:
    raise ValueError(f"Checks failed: {failed}")
print("all checks passed")