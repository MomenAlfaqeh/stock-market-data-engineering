"""One batch. The local target is always the default; cloud requires explicit configuration."""
from datetime import timezone
from pathlib import Path
import argparse
import csv
import json
import os
import subprocess
import sys

from pipeline.storage import ROOT, rows, storage

RUN = ROOT / "runtime"
DB = RUN / "stocks.duckdb"
PROJECT = ROOT / "warehouse"
COLUMNS = "event_id, symbol, price, quote_time_utc, partition_id, record_offset"
DDL = """create table if not exists raw.stock_quotes (
    event_id varchar not null, symbol varchar not null, price decimal(24,8) not null,
    quote_time_utc varchar not null, partition_id integer not null, record_offset bigint not null
)"""
MERGE = f"""merge into raw.stock_quotes as dest using incoming as src
on dest.event_id = src.event_id
when not matched then insert ({COLUMNS})
values (src.event_id,src.symbol,src.price,src.quote_time_utc,src.partition_id,src.record_offset)"""


def cloud_settings():
    keys = ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PRIVATE_KEY_PATH")
    if not all(os.getenv(k) for k in keys) or not Path(os.environ[keys[2]]).is_file():
        raise RuntimeError("Snowflake disabled: supply account, user and private key path explicitly")
    return dict(account=os.environ[keys[0]], user=os.environ[keys[1]],
                private_key_file=os.environ[keys[2]], role=os.getenv("SNOWFLAKE_ROLE","STOCK_LAB_ROLE"),
                warehouse=os.getenv("SNOWFLAKE_WAREHOUSE","STOCK_LAB_WH"),
                database="STOCK_LAB", schema="RAW", session_parameters={"TIMEZONE":"UTC"})


def connect(target):
    if target == "snowflake":
        import snowflake.connector
        return snowflake.connector.connect(**cloud_settings())
    import duckdb
    return duckdb.connect(str(DB), config={"threads": 1, "memory_limit":"256MB"})


def load(connection, records, target="local"):
    cur = connection.cursor()
    try:
        if target == "local":
            cur.execute("create schema if not exists raw")
        cur.execute(DDL)
        cur.execute("create temporary table incoming as select * from raw.stock_quotes where 1=0")
        mark = "%s" if target == "snowflake" else "?"
        insert = "insert into incoming values (" + ",".join([mark]*6) + ")"
        batch = []
        total = 0
        for row in records:
            identity = f"{row['topic']}:{row['partition']}:{row['offset']}"
            batch.append((identity, row["symbol"], row["price"], row["quote_time_utc"],
                          row["partition"], row["offset"]))
            total += 1
            if len(batch) == 250:
                cur.executemany(insert, batch)
                batch.clear()
        if batch:
            cur.executemany(insert, batch)
        if total == 0:
            raise ValueError("Empty bucket. Run sink.py before loading.")
        if cur.execute("select event_id from incoming group by event_id having count(*)>1").fetchone():
            raise ValueError("Duplicate Kafka coordinates in MinIO")
        if cur.execute("""select 1 from incoming i join raw.stock_quotes r on i.event_id=r.event_id
            where i.price<>r.price or i.symbol<>r.symbol or i.quote_time_utc<>r.quote_time_utc""").fetchone():
            raise ValueError("Conflict with existing Kafka coordinates")
        cur.execute(MERGE)
        count = cur.execute("select count(*) from raw.stock_quotes").fetchone()[0]
        print(f"MinIO objects={total}, raw rows={count}")
        return count
    finally:
        cur.close()


def run_dbt(target, command="build"):
    exe = Path(sys.executable).with_name("dbt.exe" if os.name=="nt" else "dbt")
    env = dict(os.environ, LAB_DB_PATH=str(DB), DBT_SEND_ANONYMOUS_USAGE_STATS="false",
               DBT_TARGET_PATH=str(RUN/"target"), DBT_LOG_PATH=str(RUN/"logs"),
               OPENBLAS_NUM_THREADS="1", RAYON_NUM_THREADS="1", DBT_USE_COLORS="false")
    subprocess.run([str(exe), command, "--profiles-dir", ".", "--target", target,
                    "--threads", "1"], cwd=PROJECT, env=env, check=True)


def export(connection, target):
    cur = connection.cursor()
    try:
        for view, order in (("gold_latest","symbol"), ("gold_daily","quote_day, symbol")):
            cur.execute(f"select * from analytics.{view} order by {order}")
            cols = [d[0].lower() for d in cur.description]
            path = RUN / f"{view}.csv"
            with path.with_suffix(".tmp").open("w", newline="", encoding="utf-8") as out:
                writer = csv.writer(out)
                writer.writerow(cols)
                count = 0
                while True:
                    result = cur.fetchmany(250)
                    if not result:
                        break
                    for record in result:
                        writer.writerow([x.astimezone(timezone.utc).isoformat() if hasattr(x, "astimezone")
                                         else x for x in record])
                        count += 1
            if not count:
                raise ValueError(f"{view} empty")
            path.with_suffix(".tmp").replace(path)
            print(view, count)
    finally:
        cur.close()
    from pipeline.report import render
    render(RUN, target)


def run(step, target):
    RUN.mkdir(exist_ok=True)
    if target == "snowflake" and step != "parse":
        cloud_settings()
    if step in ("build", "parse"):
        return run_dbt(target, step)
    conn = connect(target)
    try:
        if step == "load":
            load(conn, rows(storage()), target)
        else:
            export(conn, target)
    finally:
        conn.close()


if __name__ == "__main__":
    cli = argparse.ArgumentParser()
    cli.add_argument("step", choices=["load","build","export","all","parse"])
    cli.add_argument("--target", choices=["local","snowflake"], default="local")
    args = cli.parse_args()
    for step in (["load", "build", "export"] if args.step == "all" else [args.step]):
        run(step, args.target)
