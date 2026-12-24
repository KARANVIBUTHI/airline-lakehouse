# Airline On-Time Pipeline

Loads US flight data every month into a Databricks lakehouse and ranks airlines by on-time arrivals. Airflow runs the steps in order.

`pick_period -> download -> upload -> bronze -> silver -> gold -> checks`

## Tools

Python, Airflow, Databricks (PySpark, Delta Lake, Unity Catalog), SQL

## How it works

| Step | What it does |
|---|---|
| download | Gets one month from the US Bureau of Transportation Statistics and checks columns and row count |
| bronze | Stores the raw values as text, with the file name and load time |
| silver | Converts types, moves bad rows to a quarantine table, removes duplicates |
| gold | Builds a fact table, two dimensions and a monthly airline scorecard |
| checks | Fails the run if ids repeat, joins break or totals do not match |

## Design choices

- Each run replaces one month in bronze and silver, so retries never create duplicates.
- A run stops if more than 1% of rows are bad.
- Credentials live in an Airflow connection, not in the code.

## Data

US DOT, Bureau of Transportation Statistics, Reporting Carrier On-Time Performance. January 2024 has 547,271 flights.
