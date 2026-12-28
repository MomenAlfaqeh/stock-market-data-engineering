"""Read-only health and reconciliation checks for the local project."""
import csv
import json
from decimal import Decimal
from datetime import datetime, timezone

import duckdb
from confluent_kafka import Consumer, TopicPartition
from consumer import CONFIG, TOPIC
from pipeline.storage import rows, storage
from pipeline.batch import DB, RUN
from sink import GROUP


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def main():
    c = Consumer({**CONFIG,"group.id":GROUP})
    try:
        tp = TopicPartition(TOPIC,0)
        low, end = c.get_watermark_offsets(tp, timeout=8)
        committed = c.committed([tp], timeout=8)[0].offset
        print(f"Kafka {TOPIC} p0 start={low} committed={committed} end={end}")
        check(committed == end, "Sink not caught up. Run the local pipeline.")
    finally:
        c.close()
    with duckdb.connect(str(DB), read_only=True, config={"threads":1}) as con:
        con.execute("create temp table objects (event_id varchar, symbol varchar, price decimal(24,8), stamp varchar)")
        for row in rows(storage()):
            key = f"{row['topic']}:{row['partition']}:{row['offset']}"
            con.execute("insert into objects values (?,?,?,?)", [key,row["symbol"],row["price"],row["quote_time_utc"]])
        lake, raw = con.execute("select (select count(*) from objects), (select count(*) from raw.stock_quotes)").fetchone()
        check(lake == raw and raw > 0, "Object and RAW counts differ or are empty")
        bad = con.execute("""select count(*) from objects o full join raw.stock_quotes r using(event_id)
                           where o.symbol is distinct from r.symbol or o.price is distinct from r.price
                              or o.stamp is distinct from r.quote_time_utc""").fetchone()[0]
        check(bad == 0, "Contents differ between MinIO and RAW")
        print(f"MinIO = RAW: {raw} rows, all payloads matched")
        for table in ("gold_latest","gold_daily"):
            query = "select * from analytics." + table
            data = con.execute(query)
            columns = [col[0] for col in data.description]
            expected = data.fetchall()
            with (RUN / (table+".csv")).open(encoding="utf-8") as f:
                reader = csv.DictReader(f)
                check(reader.fieldnames == columns, "CSV columns differ")
                exported = list(reader)
            check(len(exported) == len(expected) > 0, "CSV row count differs")
            for line, ref in zip(sorted(exported,key=lambda r:(r["symbol"],r.get("quote_day",""))),
                                 sorted(expected,key=lambda r:(r[0],r[1]))):
                for k,v in zip(columns,ref):
                    if isinstance(v, datetime):
                        match = datetime.fromisoformat(line[k]) == v.astimezone(timezone.utc)
                    elif isinstance(v, Decimal) or isinstance(v, float):
                        match = Decimal(line[k]) == Decimal(str(v))
                    else:
                        match = line[k] == (v.isoformat() if hasattr(v,"isoformat") else "" if v is None else str(v))
                    check(match, f"Mismatched export field {k}")
            print(f"{table}: {len(exported)} verified rows")
    result = json.loads((RUN/"target/run_results.json").read_text(encoding="utf8"))
    checks = result["results"]
    check(checks and all(x["status"] in {"pass","success"} for x in checks), "Failed dbt checks")
    print("dbt: verified", len(checks), "results")


if __name__=="__main__":
    main()
