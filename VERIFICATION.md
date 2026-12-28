# Verification notes

The following checks were performed locally on Windows during development.

| Check | Observed result |
|---|---|
| Python | 51 unit and integration tests passed. The offline suite includes quote validation, offset handling, market calendars, SQL transformations and publication guards. |
| Airflow | The scheduled runner completed five tasks in check mode without a live API request. The manual Airflow path also completed. |
| dbt | Four models and fourteen data tests passed on DuckDB. |
| Reconciliation | The consumer offset matched the Kafka high watermark. All six original messages matched MinIO and RAW. Each Gold table had four rows after deduplication. |
| Failure handling | An empty publication was rejected. The previous publication ID and row counts were preserved. |
| Power BI | The active DirectQuery page showed the new publication timestamp on all four rows within one minute, without a manual refresh. |

## Reproduce the checks

1. Run the [sample setup](README.md) on an empty topic. Its eight synthetic messages produce four latest rows and four daily rows. This fixture differs from the original development dataset.
2. Run `.\.venv\Scripts\python.exe -B -m unittest discover` to exercise the offline suite.
3. Run `.\run.ps1 -Airflow` and confirm the dbt summary and reconciliation results. Repeating the run should leave the raw count unchanged.
4. After configuring LocalDB, leave the latest-prices page open and run `.\.venv\Scripts\python.exe -B hourly.py --check`. Compare the new `Published UTC` value with `runtime/hourly-details.log`. The source quote time should remain unchanged.

The check run verifies the processing and publication path using existing data. It does not establish long-term scheduler uptime or test the optional Snowflake target.
