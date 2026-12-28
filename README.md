# Stock Market Data Engineering

An hourly pipeline for **AAPL, MSFT, NVDA and TSLA** that runs on a Windows laptop. It collects price snapshots from Finnhub, preserves the raw messages, and publishes two verified tables to Power BI Desktop. You can run the sample without an API key or a cloud account.

[دليل التشغيل بالعربية](RUNBOOK_AR.md) · [دروس المشروع](LESSONS_AR.md) · [Verification notes](VERIFICATION.md) · [Power BI project](powerbi/Live/Stocks%20Live.pbip)

## What happens when a quote arrives?

```mermaid
flowchart TD
    A["Windows Task Scheduler"] --> B{"US market session?"}
    B -->|Yes| C["Airflow · one Docker run"]
    B -->|No| X["Exit before starting Docker"]
    C --> D["Finnhub API → Python producer"]
    D --> E["Kafka · stock-quotes"]
    E --> F["Python consumer → MinIO"]
    F --> G["DuckDB · raw stock quotes"]
    G --> H["dbt · clean, aggregate and test"]
    H --> I["Gold CSV files + HTML report"]
    I --> J["Reconcile Kafka, MinIO, DuckDB and CSV"]
    J -->|Verified| K["SQL Server Express LocalDB"]
    K --> L["Power BI · DirectQuery"]
```

The scheduled path uses an [Airflow DAG](orchestration/dags/stocks.py) with five sequential tasks. A Windows task starts a short-lived container using `airflow dags test`. The host verifies the output and publishes it to LocalDB after the container exits. The manual runner also supports a smaller path without Airflow or Power BI.

### Three design decisions

- **Keep replay safe.** The [consumer](sink.py) commits the Kafka offset only after reading back the MinIO object. The [loader](pipeline/batch.py) identifies each message by topic, partition and offset. A retry can reuse the same object, and conflicting content stops the run.
- **Keep the previous dashboard available.** The [publisher](powerbi/publish.sql) replaces both reporting tables in one transaction. A failed check rolls the update back. The report shows the quote time separately from the publication time, so a refresh can be verified even when a price stays flat.
- **Work within laptop limits.** Kafka and MinIO have memory limits of 768 MiB and 512 MiB. Airflow is capped at 1,400 MiB. dbt uses one thread. The scheduled runner stops the services it started.

## Try it locally

Use Windows, Python 3.11, PowerShell and Docker Desktop configured for Linux containers. Start in a fresh clone with ports 9092, 19000 and 19001 free. The sample requires an empty lab topic. Keep samples and live observations in separate lab environments.

```powershell
.\run.ps1 -Setup -Sample
Start-Process .\runtime\dashboard.html
.\.venv\Scripts\python.exe -B -m unittest discover
```

The [synthetic data](examples/captured.json) contains two observations for each symbol. The first run should produce these results.

| Symbol | Previous | Latest | Change |
| --- | ---: | ---: | ---: |
| AAPL | $182.50 | $184.25 | +0.96% |
| MSFT | $410.50 | $409.75 | −0.18% |
| NVDA | $119.75 | $122.00 | +1.88% |
| TSLA | $249.50 | $251.00 | +0.60% |

Rebuild the existing data through Airflow and verify the results.

```powershell
.\run.ps1 -Airflow
.\.venv\Scripts\python.exe -B verify.py
docker compose stop kafka minio
```

### Live collection and scheduling

For a fresh live environment, run the following instead of seeding the sample. The first command installs dependencies and builds the Python environment.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -B stock_key.py setup
.\run.ps1 -Symbols 'AAPL,MSFT,NVDA,TSLA' -Airflow
.\.venv\Scripts\python.exe -B hourly.py --check
.\install_schedule.ps1
```

Enter your Finnhub key only in the hidden setup prompt. It is stored in Windows Credential Manager. The schedule uses New York time, including daylight saving transitions, known market holidays and early closes. The laptop must be awake and the user signed in. A normal trading day has seven collections, from 09:30 to 15:30 ET. The calendar cannot predict emergency closures.

### Power BI Desktop

After an Airflow run, install SQL Server 2022 Express LocalDB and Power BI Desktop. Run the following in the same Windows account.

```powershell
powershell.exe -NoProfile -File .\powerbi\setup_localdb.ps1
.\.venv\Scripts\python.exe -B hourly.py --check
Start-Process '.\powerbi\Live\Stocks Live.pbip'
```

Connect to `(localdb)\StockLabBI` and `StockLabGold` with your Windows account. The active latest-prices page checks LocalDB every minute. This interval does not trigger Finnhub requests. For CSV import only, run `python powerbi\rebind.py` after the first export and open [Stocks.pbip](powerbi/Stocks.pbip).

## Scope and attribution

This is a single-broker learning project. Daily values summarize recorded snapshots and may differ from official exchange candles. The full MinIO scan suits a small dataset. The [optional Snowflake configuration](snowflake/README.md) has been checked offline. All end-to-end runs used DuckDB.

Architecture inspired by [Jay61616/real-time-stocks-mds](https://github.com/Jay61616/real-time-stocks-mds). This implementation uses Kafka KRaft, local DuckDB, on-demand Airflow runs and a Power BI DirectQuery report.
