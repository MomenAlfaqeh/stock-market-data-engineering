import io
import json
import math
import os
from pathlib import Path
from datetime import datetime, timedelta
from minio import Minio
from minio.error import S3Error
from urllib3 import PoolManager, Timeout, Retry

ROOT = Path(__file__).resolve().parents[1]
BUCKET = "stock-lab-raw"
PREFIX = "quotes/v1/"


def storage():
    password = Path(os.getenv("MINIO_SECRET_FILE", ROOT / ".local/minio_password")).read_text().strip()
    http = PoolManager(timeout=Timeout(connect=4, read=12), retries=Retry(total=2, backoff_factor=0.5))
    return Minio(os.getenv("LAB_MINIO_ENDPOINT", "127.0.0.1:19000"),
                 access_key="stocklab", secret_key=password, secure=False, region="us-east-1",
                 http_client=http)


def object_name(row):
    return (f"{PREFIX}date={row['quote_time_utc'][:10]}/"
            f"partition={row['partition']}/{row['offset']:020d}.json")


def validate(row):
    if row["topic"] != "stock-quotes" or not isinstance(row["symbol"], str) or not row["symbol"].strip():
        raise ValueError("Invalid topic or symbol")
    if any(type(row[k]) is not int or row[k] < 0 for k in ("partition", "offset")):
        raise ValueError("Invalid coordinates")
    price = row["price"]
    if type(price) not in (float, int) or price <= 0 or not math.isfinite(price):
        raise ValueError("Invalid price")
    if datetime.fromisoformat(row["quote_time_utc"]).utcoffset() != timedelta(0):
        raise ValueError("Invalid source timestamp")


def read_object(client, path):
    response = client.get_object(BUCKET, path)
    try:
        return response.read()
    finally:
        response.close()
        response.release_conn()


def save(client, row):
    validate(row)
    path = object_name(row)
    data = json.dumps(row, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()
    try:
        existing = read_object(client, path)
    except S3Error as exc:
        if exc.code != "NoSuchKey":
            raise
        client.put_object(BUCKET, path, io.BytesIO(data), len(data), content_type="application/json")
        if read_object(client, path) != data:
            raise IOError("Read-back failed: " + path)
        return "written"
    if existing != data:
        raise ValueError("Object conflict at " + path)
    return "verified"


def rows(client):
    for obj in client.list_objects(BUCKET, prefix=PREFIX, recursive=True):
        if not obj.object_name.endswith(".json"):
            continue
        row = json.loads(read_object(client, obj.object_name))
        validate(row)
        if object_name(row) != obj.object_name:
            raise ValueError("Object path does not match payload")
        yield row
